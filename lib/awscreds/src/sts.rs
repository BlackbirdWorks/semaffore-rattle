//! The calls of STS as the SDK makes them: its retry classification, waits, quota and clock skew correction.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sr_httpclient::{HttpRequest, HttpResponse, Url};
use sr_rt::sleep;
use sr_sigv4::{canonical_query, sign, Payload, Request, Scope};
use sr_time::Timestamp;

use crate::error::CredsError;
use crate::partition::dns_suffix;
use crate::provider::{Context, Provide};
use crate::quota::RetryQuota;
use crate::remote::{error_code, header, url};

const TIMEOUT: Duration = Duration::from_secs(10);
const ATTEMPTS: u32 = 3;
const MAX_BACKOFF: Duration = Duration::from_secs(20);
const BACKOFF: Duration = Duration::from_millis(50);
const THROTTLED_BACKOFF: Duration = Duration::from_secs(1);
const RETRY_AFTER_SPREAD: Duration = Duration::from_secs(5);
/// A skew up to this is not worth a retry.
const SKEW_THRESHOLD_MILLIS: i64 = 4 * 60 * 1000;
/// An answer that took longer says nothing about the clock.
const SKEW_TRUSTED: Duration = Duration::from_secs(15 * 60);
const SKEW_CODES: [&str; 5] = [
    "InvalidSignatureException",
    "SignatureDoesNotMatch",
    "AuthFailure",
    "RequestTimeTooSkewed",
    "AccessDeniedException",
];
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
const TRANSIENT_CODES: [&str; 3] = [
    "RequestTimeout",
    "RequestTimeoutException",
    "IDPCommunicationError",
];
const EXPIRED: &str = "ExpiredToken";

/// The token service of the region, unless one is named.
pub(crate) fn endpoint(context: &Context, named: Option<&str>) -> Result<Url, CredsError> {
    match named.filter(|named| !named.is_empty()) {
        Some(named) => url(named),
        None if context.region == "aws-global" => url("https://sts.amazonaws.com/"),
        None => url(&format!(
            "https://sts.{}.{}/",
            context.region,
            dns_suffix(&context.region)
        )),
    }
}

enum Class {
    No,
    Transient,
    Throttled,
}

fn classify(status: u16, code: Option<&str>, skewed: bool) -> Class {
    let named = |codes: &[&str]| code.is_some_and(|code| codes.contains(&code));
    if named(&THROTTLING_CODES) {
        Class::Throttled
    } else if named(&TRANSIENT_CODES) || code == Some(EXPIRED) || (skewed && named(&SKEW_CODES)) {
        Class::Transient
    } else if status == 429 {
        Class::Throttled
    } else if matches!(status, 500 | 502 | 503 | 504) {
        Class::Transient
    } else {
        Class::No
    }
}

/// What one client of STS keeps between its calls.
#[derive(Debug)]
pub(crate) struct Sts {
    pub(crate) attempts: u32,
    pub(crate) max_backoff: Duration,
    /// Milliseconds the service's clock was ahead of ours at its last answer.
    skew: AtomicI64,
    quota: RetryQuota,
}

impl Default for Sts {
    fn default() -> Self {
        Self {
            attempts: ATTEMPTS,
            max_backoff: MAX_BACKOFF,
            skew: AtomicI64::new(0),
            quota: RetryQuota::default(),
        }
    }
}

impl Sts {
    fn signing_time(&self, context: &Context) -> Timestamp {
        let now = context.clock.now();
        let skew = self.skew.load(Ordering::Acquire);
        let span = Duration::from_millis(skew.unsigned_abs());
        if skew < 0 {
            now.checked_sub(span)
        } else {
            now.checked_add(span)
        }
        .unwrap_or(now)
    }

    /// Keeps the skew the `Date` of `answer` shows, and says whether it is large.
    fn measure(&self, context: &Context, answer: &HttpResponse, sent: Instant) -> bool {
        if answer.headers.get("age").is_some()
            || context.timer.now().saturating_duration_since(sent) > SKEW_TRUSTED
        {
            return false;
        }
        let Some(date) = answer
            .headers
            .get("date")
            .and_then(|date| std::str::from_utf8(date).ok())
            .and_then(|date| Timestamp::parse_http_date(date).ok())
        else {
            return false;
        };
        let nanos = date
            .unix_nanos()
            .saturating_sub(context.clock.now().unix_nanos());
        let Ok(millis) = i64::try_from(nanos / 1_000_000) else {
            return false;
        };
        self.skew.store(millis, Ordering::Release);
        millis.saturating_abs() > SKEW_THRESHOLD_MILLIS
    }

    fn signed(
        &self,
        context: &Context,
        mut request: HttpRequest,
        keys: &sr_sigv4::Credentials,
    ) -> Result<HttpRequest, CredsError> {
        let host = request.url.authority();
        let path = request.url.target().to_owned();
        let region = match context.region.as_str() {
            "aws-global" => "us-east-1",
            region => region,
        };
        let signed = sign(
            keys,
            &Scope {
                region,
                service: "sts",
            },
            self.signing_time(context),
            &Request {
                method: "POST",
                path: &path,
                query: &[],
                headers: &[
                    ("host", &host),
                    ("content-type", "application/x-www-form-urlencoded"),
                ],
                payload: Payload::Bytes(&request.body.0),
            },
        )
        .map_err(|_| CredsError::Request)?;
        for (name, value) in &signed.headers {
            header(&mut request.headers, name, value)?;
        }
        header(&mut request.headers, "authorization", &signed.authorization)?;
        Ok(request)
    }

    fn wait(&self, context: &Context, attempt: u32, first: Duration) -> Duration {
        let doubled = 1_u32
            .checked_shl(attempt.saturating_sub(1))
            .unwrap_or(u32::MAX);
        let longest = first.saturating_mul(doubled).min(self.max_backoff);
        longest.mul_f64((context.jitter)().clamp(0.0, 1.0))
    }

    /// Posts `fields`, signed with the keys of `base` if there is one, until answered with something that sending
    /// again would not change.
    ///
    /// Errors are those of the last attempt.
    pub(crate) async fn send(
        &self,
        context: &Context,
        mut request: HttpRequest,
        fields: &[(&str, &str)],
        base: Option<&Arc<dyn Provide>>,
    ) -> Result<HttpResponse, CredsError> {
        header(
            &mut request.headers,
            "content-type",
            "application/x-www-form-urlencoded",
        )?;
        request.body.0 = canonical_query(fields).into_bytes();
        let mut attempt = 1;
        loop {
            let keys = match base {
                Some(base) => Some(base.load().await?),
                None => None,
            };
            let sent = match &keys {
                Some(keys) => self.signed(context, request.clone(), &keys.keys)?,
                None => request.clone(),
            };
            let now = context.timer.now();
            let deadline = now.checked_add(TIMEOUT).unwrap_or(now);
            let (error, class, retry_after) = match context.http.send(sent, deadline).await {
                Ok(answer) if (200..300).contains(&answer.status) => {
                    self.measure(context, &answer, now);
                    self.quota.succeeded();
                    return Ok(answer);
                }
                Ok(answer) => {
                    let skewed = self.measure(context, &answer, now);
                    let code = error_code(&answer.body);
                    if let (Some(base), Some(keys), Some(EXPIRED)) = (base, &keys, code.as_deref())
                    {
                        base.invalidate(keys);
                    }
                    let class = classify(answer.status, code.as_deref(), skewed);
                    let retry_after = answer
                        .headers
                        .get("x-amz-retry-after")
                        .and_then(|value| std::str::from_utf8(value).ok())
                        .and_then(|value| value.parse().ok())
                        .map(Duration::from_millis);
                    (CredsError::Refused(answer.status, code), class, retry_after)
                }
                Err(error) => (
                    CredsError::Transport(error.cause().clone()),
                    Class::Transient,
                    None,
                ),
            };
            let (throttled, first) = match class {
                Class::No => return Err(error),
                Class::Transient => (false, BACKOFF),
                Class::Throttled => (true, THROTTLED_BACKOFF),
            };
            if attempt >= self.attempts || !self.quota.take(throttled) {
                return Err(error);
            }
            let mut wait = self.wait(context, attempt, first);
            if let Some(asked) = retry_after {
                wait = asked.clamp(wait, wait.saturating_add(RETRY_AFTER_SPREAD));
            }
            sleep(&*context.timer, wait).await;
            attempt = attempt.saturating_add(1);
        }
    }
}
