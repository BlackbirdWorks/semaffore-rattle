//! One S3 operation: the address, the signature and the attempts, as the AWS SDK for Rust does them.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sr_awscreds::{Context, Provide};
use sr_config::S3Connection;
use sr_httpclient::{Cause, Config, HttpError, HttpRequest, HttpResponse, Method, Url};
use sr_rt::sleep;
use sr_sigv4::{sign, Payload, Request, Scope};
use sr_xml::Element;

/// Default connect timeout (semaphore `DefaultConnectTimeout`).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default time of one attempt (semaphore `DefaultRequestTimeout`).
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Default longest backoff (semaphore: 20 s).
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(20);

/// The first wait of the SDK's retry spec 2.1, for a failure that is no throttle, and for one.
const BACKOFF: Duration = Duration::from_millis(50);
const THROTTLED_BACKOFF: Duration = Duration::from_secs(1);
/// The retry quota of the SDK: its size and the price of a retry.
const QUOTA: u32 = 500;
const COST: u32 = 14;
const THROTTLED_COST: u32 = 5;

const THROTTLING_CODES: [&str; 14] = [
    "Throttling",
    "ThrottlingException",
    "ThrottledException",
    "RequestThrottledException",
    "TooManyRequestsException",
    "ProvisionedThroughputExceededException",
    "TransactionInProgressException",
    "RequestLimitExceeded",
    "BandwidthLimitExceeded",
    "LimitExceededException",
    "RequestThrottled",
    "SlowDown",
    "PriorRequestNotComplete",
    "EC2ThrottledException",
];
const TRANSIENT_CODES: [&str; 2] = ["RequestTimeout", "RequestTimeoutException"];

/// The settings of the HTTP client that serves `connection`.
#[must_use]
pub fn client_config(connection: &S3Connection) -> Config {
    Config {
        connect_timeout: connection
            .timeouts
            .and_then(|timeouts| timeouts.connect)
            .map_or(CONNECT_TIMEOUT, sr_config::Duration::get),
        ..Config::default()
    }
}

/// Where the objects of a bucket are: a base URL without a trailing slash, and what comes before a key in the path.
pub(crate) struct Address {
    base: String,
    prefix: String,
}

impl Address {
    /// The SDK's endpoint rules: the bucket goes into the host where it can be a label of it, unless the connection asks
    /// for the path or the host is an address.
    pub(crate) fn new(
        endpoint: Option<&str>,
        region: &str,
        bucket: &str,
        path_style: bool,
    ) -> Option<Self> {
        let custom = endpoint.filter(|endpoint| !endpoint.is_empty());
        let text = custom.map_or_else(
            || {
                let suffix = if region.starts_with("cn-") {
                    "amazonaws.com.cn"
                } else {
                    "amazonaws.com"
                };
                format!("https://s3.{region}.{suffix}")
            },
            str::to_owned,
        );
        let url = Url::parse(&text).ok()?;
        let scheme = if url.is_https() { "https" } else { "http" };
        let path = url.target().split('?').next()?.trim_end_matches('/');
        let is_ip = url.host().parse::<std::net::IpAddr>().is_ok();
        let in_host = !path_style && !is_ip && hostable(bucket, !url.is_https());
        Some(if in_host {
            Self {
                base: format!("{scheme}://{bucket}.{}", url.authority()),
                prefix: path.to_owned(),
            }
        } else {
            Self {
                base: format!("{scheme}://{}", url.authority()),
                prefix: format!("{path}/{bucket}"),
            }
        })
    }
}

/// Whether the bucket can be a part of a host name. Dots would break the certificate of an `https` host.
fn hostable(bucket: &str, dots: bool) -> bool {
    let ends = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    (3..=63).contains(&bucket.len())
        && bucket
            .bytes()
            .all(|byte| ends(byte) || byte == b'-' || (dots && byte == b'.'))
        && bucket.bytes().next().is_some_and(ends)
        && bucket.bytes().last().is_some_and(ends)
        && bucket.parse::<std::net::Ipv4Addr>().is_err()
}

/// Why an operation has no answer of success.
pub(crate) enum Failure {
    /// The service answered with this status and error code.
    Answer(u16, Option<String>),
    /// Semaffore's word for the kind of the failure.
    Kind(&'static str),
}

/// What an attempt that failed is worth.
enum Retry {
    No,
    Transient,
    Throttled,
}

pub(crate) struct Client {
    pub(crate) context: Context,
    pub(crate) credentials: Arc<dyn Provide>,
    pub(crate) address: Address,
    pub(crate) attempts: u32,
    pub(crate) max_backoff: Duration,
    pub(crate) request_timeout: Duration,
    pub(crate) quota: Mutex<u32>,
    pub(crate) requests: AtomicU64,
}

impl Client {
    /// `GET` of `key` (empty: the bucket itself), with the attempts of the standard retry mode. An answer of success
    /// comes back with `check` passed.
    pub(crate) async fn get(
        &self,
        key: &str,
        query: &[(&str, &str)],
        checksum_mode: bool,
        max_body: u64,
    ) -> Result<HttpResponse, Failure> {
        let mut attempt = 1_u32;
        let mut spent = 0_u32;
        loop {
            let sent = self.attempt(key, query, checksum_mode, max_body).await?;
            let (failure, retry, retry_after) = match sent {
                Ok(answer) if (200..300).contains(&answer.status) => {
                    // what the retries of this operation took is given back; a first success earns one
                    self.refund(spent.max(u32::from(attempt == 1)));
                    return Ok(answer);
                }
                Ok(answer) => judge_answer(&answer),
                Err(error) => judge_error(&error, key.is_empty()),
            };
            let (cost, first) = match retry {
                Retry::No => return Err(failure),
                Retry::Transient => (COST, BACKOFF),
                Retry::Throttled => (THROTTLED_COST, THROTTLED_BACKOFF),
            };
            if attempt >= self.attempts || !self.spend(cost) {
                return Err(failure);
            }
            spent = spent.saturating_add(cost);
            let wait = self.backoff(first, attempt, retry_after);
            sleep(&*self.context.timer, wait).await;
            attempt = attempt.saturating_add(1);
        }
    }

    /// `first` doubled for every attempt made, up to the longest wait, times a random share. A wait the service names
    /// is kept within that and five seconds more.
    fn backoff(&self, first: Duration, attempt: u32, retry_after: Option<Duration>) -> Duration {
        let doubled = 2_u32.saturating_pow(attempt.saturating_sub(1));
        let share = (self.context.jitter)().clamp(0.0, 1.0);
        let own = first
            .saturating_mul(doubled)
            .min(self.max_backoff)
            .mul_f64(share);
        retry_after.map_or(own, |asked| {
            asked.clamp(own, own.saturating_add(Duration::from_secs(5)))
        })
    }

    fn left(&self) -> MutexGuard<'_, u32> {
        self.quota.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn spend(&self, cost: u32) -> bool {
        let mut left = self.left();
        let after = left.checked_sub(cost);
        *left = after.unwrap_or(*left);
        after.is_some()
    }

    fn refund(&self, amount: u32) {
        let mut left = self.left();
        *left = left.saturating_add(amount).min(QUOTA);
    }

    pub(crate) const fn full_quota() -> Mutex<u32> {
        Mutex::new(QUOTA)
    }

    /// The outer error ends the operation at once; the inner result is that of the exchange.
    async fn attempt(
        &self,
        key: &str,
        query: &[(&str, &str)],
        checksum_mode: bool,
        max_body: u64,
    ) -> Result<Result<HttpResponse, HttpError>, Failure> {
        // as the SDK: credentials that cannot be had are a failed dispatch
        let credentials = self
            .credentials
            .load()
            .await
            .map_err(|_| Failure::Kind("connect"))?;
        let request = self
            .request(&credentials.keys, key, query, checksum_mode, max_body)
            .ok_or(Failure::Kind("request"))?;
        self.requests.fetch_add(1, Ordering::AcqRel);
        let now = self.context.timer.now();
        let deadline = now.checked_add(self.request_timeout).unwrap_or(now);
        Ok(self.context.http.send(request, deadline).await)
    }

    fn request(
        &self,
        keys: &sr_sigv4::Credentials,
        key: &str,
        query: &[(&str, &str)],
        checksum_mode: bool,
        max_body: u64,
    ) -> Option<HttpRequest> {
        let prefix = &self.address.prefix;
        let path = format!("{prefix}/{key}");
        let base = Url::parse(&self.address.base).ok()?;
        let host = base.authority();
        let mut headers = vec![("host", host.as_str())];
        if checksum_mode {
            headers.push(("x-amz-checksum-mode", "ENABLED"));
        }
        let signed = sign(
            keys,
            &Scope {
                region: &self.context.region,
                service: "s3",
            },
            self.context.clock.now(),
            &Request {
                method: "GET",
                path: &path,
                query,
                headers: &headers,
                payload: Payload::Bytes(b""),
            },
        )
        .ok()?;
        let mut text = format!("{}{}", self.address.base, signed.path);
        if !signed.query.is_empty() {
            text.push('?');
            text.push_str(&signed.query);
        }
        let mut request = HttpRequest::new(Method::Get, Url::parse(&text).ok()?, max_body);
        for (name, value) in &signed.headers {
            request.headers.append(name, value).ok()?;
        }
        for (name, value) in headers.iter().skip(1) {
            request.headers.append(name, value).ok()?;
        }
        request
            .headers
            .append("authorization", &signed.authorization)
            .ok()?;
        Some(request)
    }
}

fn judge_answer(answer: &HttpResponse) -> (Failure, Retry, Option<Duration>) {
    let code = Element::parse(&answer.body, answer.body.len())
        .ok()
        .and_then(|root| root.child_text("Code").map(str::to_owned));
    let named = |codes: &[&str]| code.as_deref().is_some_and(|code| codes.contains(&code));
    let retry = if named(&THROTTLING_CODES) {
        Retry::Throttled
    } else if named(&TRANSIENT_CODES) || matches!(answer.status, 500 | 502 | 503 | 504) {
        Retry::Transient
    } else {
        Retry::No
    };
    let retry_after = answer
        .headers
        .get("x-amz-retry-after")
        .and_then(|value| std::str::from_utf8(value).ok())
        .and_then(|value| value.parse().ok())
        .map(Duration::from_millis);
    (Failure::Answer(answer.status, code), retry, retry_after)
}

/// The kind of a failed exchange. The body of an object is read after the SDK's retries, that of a listing inside them.
fn judge_error(error: &HttpError, listing: bool) -> (Failure, Retry, Option<Duration>) {
    let (word, retry) = match (error.status(), error.cause()) {
        (_, Cause::Timeout | Cause::ConnectTimeout) => ("timeout", Retry::Transient),
        (Some(_), Cause::BodyTooLarge) if !listing => ("too large", Retry::No),
        (Some(_), _) if listing => ("response", Retry::Transient),
        (Some(_), _) => ("body", Retry::No),
        (None, Cause::Request(_) | Cause::NoTls) => ("request", Retry::No),
        (None, _) => ("connect", Retry::Transient),
    };
    (Failure::Kind(word), retry, None)
}
