//! The environment, and the sources that ask a service: STS, the container endpoint and `IMDSv2`.

use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sr_http1::HeaderMap;
use sr_httpclient::{HttpRequest, HttpResponse, Method, Url};
use sr_json::Value;
use sr_log::Logger;
use sr_rt::sleep;
use sr_sigv4::{canonical_query, sign, Payload, Request, Scope};
use sr_time::Timestamp;
use sr_xml::Element;

use crate::cache::Chain;
use crate::error::CredsError;
use crate::profile::Profile;
use crate::provider::{Context, Credentials, Provide, ProvideFuture};

const MAX_ANSWER: u64 = 64 * 1024;
const STS_TIMEOUT: Duration = Duration::from_secs(10);
const CONTAINER_TIMEOUT: Duration = Duration::from_secs(5);
const IMDS_TIMEOUT: Duration = Duration::from_secs(1);
const ATTEMPTS: u32 = 3;
const IMDS_ATTEMPTS: u32 = 4;
const MAX_BACKOFF_SECONDS: u64 = 20;
const DEFAULT_SESSION: &str = "semaffore";

/// The AWS SDK's default order of the sources: environment, shared profile (refused when it gives credentials), web
/// identity, container, instance.
#[must_use]
pub fn default_chain(context: &Context) -> Chain {
    Chain::new(vec![
        Box::new(Env(context.clone())),
        Box::new(Profile(context.clone())),
        Box::new(WebIdentity::from_environment(context.clone())),
        Box::new(Container(context.clone())),
        Box::new(Imds::new(context.clone())),
    ])
}

/// `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`.
#[derive(Debug, Clone)]
pub struct Env(pub Context);

impl Provide for Env {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(async move {
            let env = &self.0.env;
            let (Some(key), Some(secret)) = (
                env.var("AWS_ACCESS_KEY_ID"),
                env.var("AWS_SECRET_ACCESS_KEY"),
            ) else {
                return Err(CredsError::NotConfigured);
            };
            let token = env.var("AWS_SESSION_TOKEN");
            Credentials::new(&key, &secret, token.as_deref(), None)
        })
    }
}

/// Sends a request until it is answered with something that sending again would not change.
async fn fetch(
    context: &Context,
    request: &HttpRequest,
    attempts: u32,
    limit: Duration,
) -> Result<HttpResponse, CredsError> {
    let mut attempt = 1;
    loop {
        let now = context.timer.now();
        let deadline = now.checked_add(limit).unwrap_or(now);
        let outcome = context.http.send(request.clone(), deadline).await;
        let error = match outcome {
            Ok(answer) if (200..300).contains(&answer.status) => return Ok(answer),
            Ok(answer) => {
                let code = error_code(&answer.body);
                let passes = matches!(answer.status, 429 | 500 | 502 | 503 | 504)
                    || code.as_deref() == Some("Throttling");
                let error = CredsError::Refused(answer.status, code);
                if !passes {
                    return Err(error);
                }
                error
            }
            Err(error) => CredsError::Transport(error.cause().clone()),
        };
        if attempt >= attempts {
            return Err(error);
        }
        let base = 1_u64
            .checked_shl(attempt.saturating_sub(1))
            .map_or(MAX_BACKOFF_SECONDS, |seconds| {
                seconds.min(MAX_BACKOFF_SECONDS)
            });
        let share = (context.jitter)().clamp(0.0, 1.0);
        sleep(&*context.timer, Duration::from_secs(base).mul_f64(share)).await;
        attempt = attempt.saturating_add(1);
    }
}

/// The code of an STS error answer, if it is a plain word.
fn error_code(body: &[u8]) -> Option<String> {
    let root = Element::parse(body, body.len()).ok()?;
    let code = root.child("Error")?.child_text("Code")?;
    let plain = code.len() <= 64 && code.bytes().all(|byte| byte.is_ascii_alphanumeric());
    plain.then(|| code.to_owned())
}

fn stable(mut credentials: Credentials) -> Credentials {
    credentials.stable = true;
    credentials
}

/// Only a refusal of STS can be final: an error code of a metadata service says nothing.
fn uncoded(error: CredsError) -> CredsError {
    match error {
        CredsError::Refused(status, _) => CredsError::Refused(status, None),
        other => other,
    }
}

fn url(text: &str) -> Result<Url, CredsError> {
    Url::parse(text).map_err(|_| CredsError::Endpoint)
}

fn expiry(text: &str) -> Result<Timestamp, CredsError> {
    Timestamp::parse_current_date_time(text).map_err(|_| CredsError::Answer)
}

fn header(headers: &mut HeaderMap, name: &str, value: &str) -> Result<(), CredsError> {
    headers.append(name, value).map_err(|_| CredsError::Request)
}

/// The token service of the region, unless one is named.
fn sts_url(context: &Context, endpoint: Option<&str>) -> Result<Url, CredsError> {
    match endpoint.filter(|endpoint| !endpoint.is_empty()) {
        Some(endpoint) => url(endpoint),
        None => {
            let suffix = if context.region.starts_with("cn-") {
                "amazonaws.com.cn"
            } else {
                "amazonaws.com"
            };
            url(&format!("https://sts.{}.{suffix}/", context.region))
        }
    }
}

fn sts_request(url: Url, fields: &[(&str, &str)]) -> Result<HttpRequest, CredsError> {
    let mut request = HttpRequest::new(Method::Post, url, MAX_ANSWER);
    header(
        &mut request.headers,
        "content-type",
        "application/x-www-form-urlencoded",
    )?;
    request.body.0 = canonical_query(fields).into_bytes();
    Ok(request)
}

/// The `Credentials` of the `<{action}Result>` of an STS answer.
fn sts_credentials(body: &[u8], action: &str) -> Result<Credentials, CredsError> {
    let root = Element::parse(body, body.len()).map_err(|_| CredsError::Answer)?;
    let found = root
        .child(&format!("{action}Result"))
        .and_then(|result| result.child("Credentials"))
        .ok_or(CredsError::Answer)?;
    let field = |name| found.child_text(name).ok_or(CredsError::Answer);
    Credentials::new(
        field("AccessKeyId")?,
        field("SecretAccessKey")?,
        Some(field("SessionToken")?),
        Some(expiry(field("Expiration")?)?),
    )
    .map(stable)
}

enum Identity {
    Environment,
    Given {
        role: String,
        token_file: String,
        session: String,
        endpoint: Option<String>,
    },
}

/// `AssumeRoleWithWebIdentity`, unsigned, with the token of a file.
pub struct WebIdentity {
    context: Context,
    identity: Identity,
}

impl WebIdentity {
    /// What `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN` and `AWS_ROLE_SESSION_NAME` name (IRSA sets them).
    #[must_use]
    pub const fn from_environment(context: Context) -> Self {
        Self {
            context,
            identity: Identity::Environment,
        }
    }

    /// A role and a token file of the configuration. The environment has no say in the endpoint.
    #[must_use]
    pub fn new(
        context: Context,
        role: String,
        token_file: String,
        session: Option<String>,
        endpoint: Option<String>,
    ) -> Self {
        Self {
            context,
            identity: Identity::Given {
                role,
                token_file,
                session: session.unwrap_or_else(|| DEFAULT_SESSION.to_owned()),
                endpoint,
            },
        }
    }

    async fn assume(&self) -> Result<Credentials, CredsError> {
        let context = &self.context;
        let env = &context.env;
        let (role, token_file, session, endpoint) = match &self.identity {
            Identity::Given {
                role,
                token_file,
                session,
                endpoint,
            } => (
                role.clone(),
                token_file.clone(),
                session.clone(),
                endpoint.clone(),
            ),
            Identity::Environment => {
                let (Some(token_file), Some(role)) = (
                    env.var("AWS_WEB_IDENTITY_TOKEN_FILE"),
                    env.var("AWS_ROLE_ARN"),
                ) else {
                    return Err(CredsError::NotConfigured);
                };
                let session = env.var("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| {
                    let millis = context.clock.now().unix_nanos() / 1_000_000;
                    format!("web-identity-token-{millis}")
                });
                let endpoint = env
                    .var("AWS_ENDPOINT_URL_STS")
                    .or_else(|| env.var("AWS_ENDPOINT_URL"));
                (role, token_file, session, endpoint)
            }
        };
        let token = context.files.read(token_file).await?;
        let request = sts_request(
            sts_url(context, endpoint.as_deref())?,
            &[
                ("Action", "AssumeRoleWithWebIdentity"),
                ("Version", "2011-06-15"),
                ("RoleArn", &role),
                ("RoleSessionName", &session),
                ("WebIdentityToken", &token),
            ],
        )?;
        let answer = fetch(context, &request, ATTEMPTS, STS_TIMEOUT).await?;
        sts_credentials(&answer.body, "AssumeRoleWithWebIdentity")
    }
}

impl Provide for WebIdentity {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(self.assume())
    }
}

/// `AssumeRole`, signed with the credentials of another source.
pub struct AssumeRole {
    context: Context,
    base: Arc<dyn Provide>,
    role: String,
    session: String,
    external_id: Option<String>,
    endpoint: Option<String>,
}

impl AssumeRole {
    /// `role`, asked for with the keys of `base`.
    #[must_use]
    pub fn new(context: Context, base: Arc<dyn Provide>, role: String) -> Self {
        Self {
            context,
            base,
            role,
            session: DEFAULT_SESSION.to_owned(),
            external_id: None,
            endpoint: None,
        }
    }

    /// The session name, the external id and the token service, each if the configuration gives one.
    #[must_use]
    pub fn with(
        mut self,
        session: Option<String>,
        external_id: Option<String>,
        endpoint: Option<String>,
    ) -> Self {
        if let Some(session) = session {
            self.session = session;
        }
        self.external_id = external_id;
        self.endpoint = endpoint;
        self
    }

    async fn assume(&self) -> Result<Credentials, CredsError> {
        let context = &self.context;
        let base = self.base.load().await?;
        let url = sts_url(context, self.endpoint.as_deref())?;
        let mut fields = vec![
            ("Action", "AssumeRole"),
            ("Version", "2011-06-15"),
            ("RoleArn", self.role.as_str()),
            ("RoleSessionName", self.session.as_str()),
        ];
        if let Some(id) = &self.external_id {
            fields.push(("ExternalId", id));
        }
        let mut request = sts_request(url, &fields)?;
        let host = request.url.authority();
        let path = request.url.target().to_owned();
        let signed = sign(
            &base.keys,
            &Scope {
                region: &context.region,
                service: "sts",
            },
            context.clock.now(),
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
        let answer = fetch(context, &request, ATTEMPTS, STS_TIMEOUT).await?;
        sts_credentials(&answer.body, "AssumeRole")
    }
}

impl Provide for AssumeRole {
    fn log_to(&self, log: &Logger) {
        self.base.log_to(log);
    }

    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(self.assume())
    }
}

impl fmt::Debug for AssumeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssumeRole").finish_non_exhaustive()
    }
}

impl fmt::Debug for WebIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebIdentity").finish_non_exhaustive()
    }
}

/// The JSON answer of the container endpoint and of the instance.
fn json_credentials(body: &[u8]) -> Result<Credentials, CredsError> {
    let Ok(Value::Object(object)) = sr_json::parse(body) else {
        return Err(CredsError::Answer);
    };
    let text = |wanted: &str| {
        object.iter().find_map(|(name, value)| match value {
            Value::String(text) if name.eq_ignore_ascii_case(wanted) => Some(text.as_str()),
            _ => None,
        })
    };
    if text("Code").is_some_and(|code| !code.eq_ignore_ascii_case("Success")) {
        return Err(CredsError::Answer);
    }
    Credentials::new(
        text("AccessKeyId").ok_or(CredsError::Answer)?,
        text("SecretAccessKey").ok_or(CredsError::Answer)?,
        Some(
            text("Token")
                .or_else(|| text("SessionToken"))
                .ok_or(CredsError::Answer)?,
        ),
        Some(expiry(
            text("Expiration")
                .or_else(|| text("ExpiresAt"))
                .ok_or(CredsError::Answer)?,
        )?),
    )
    .map(stable)
}

/// The container credentials of ECS and of EKS Pod Identity.
#[derive(Debug, Clone)]
pub struct Container(pub Context);

/// Plain HTTP may carry the token only to this machine or to the two container agents.
fn may_be_asked(url: &Url) -> bool {
    if url.is_https() || url.host() == "localhost" {
        return true;
    }
    url.host().parse::<IpAddr>().is_ok_and(|address| {
        address.is_loopback()
            || ["169.254.170.2", "169.254.170.23", "fd00:ec2::23"]
                .iter()
                .any(|agent| agent.parse() == Ok(address))
    })
}

impl Container {
    async fn ask(&self) -> Result<Credentials, CredsError> {
        let context = &self.0;
        let env = &context.env;
        let url = if let Some(path) = env.var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
            url(&format!("http://169.254.170.2{path}"))?
        } else if let Some(full) = env.var("AWS_CONTAINER_CREDENTIALS_FULL_URI") {
            url(&full)?
        } else {
            return Err(CredsError::NotConfigured);
        };
        if !may_be_asked(&url) {
            return Err(CredsError::Endpoint);
        }
        let token = match env.var("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
            Some(file) => Some(context.files.read(file).await?),
            None => env.var("AWS_CONTAINER_AUTHORIZATION_TOKEN"),
        };
        let mut request = HttpRequest::new(Method::Get, url, MAX_ANSWER);
        if let Some(token) = token {
            header(&mut request.headers, "authorization", &token)?;
        }
        let answer = fetch(context, &request, ATTEMPTS, CONTAINER_TIMEOUT)
            .await
            .map_err(uncoded)?;
        json_credentials(&answer.body)
    }
}

impl Provide for Container {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(self.ask())
    }
}

/// The role of the instance, through `IMDSv2`.
#[derive(Debug)]
pub struct Imds {
    context: Context,
    /// The session token and when it is no longer used.
    token: Mutex<Option<(String, Instant)>>,
}

/// How long the service is asked to keep a token, and how long before that end it is asked for a new one
/// (`imds/client/token.rs`).
const TOKEN_TTL: u64 = 21_600;
const TOKEN_BUFFER: u64 = 120;

impl Imds {
    /// The instance metadata service; the token it gives is kept.
    #[must_use]
    pub fn new(context: Context) -> Self {
        Self {
            context,
            token: Mutex::new(None),
        }
    }

    async fn token(&self, base: &str) -> Result<String, CredsError> {
        let context = &self.context;
        let now = context.timer.now();
        if let Some((token, until)) = self
            .token
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            if now < *until {
                return Ok(token.clone());
            }
        }
        let mut put = HttpRequest::new(
            Method::Put,
            url(&format!("{base}/latest/api/token"))?,
            MAX_ANSWER,
        );
        header(
            &mut put.headers,
            "x-aws-ec2-metadata-token-ttl-seconds",
            &TOKEN_TTL.to_string(),
        )?;
        let answer = fetch(context, &put, IMDS_ATTEMPTS, IMDS_TIMEOUT)
            .await
            .map_err(uncoded)?;
        let ttl = answer
            .headers
            .get("x-aws-ec2-metadata-token-ttl-seconds")
            .and_then(|ttl| std::str::from_utf8(ttl).ok())
            .and_then(|ttl| ttl.parse().ok())
            .unwrap_or(TOKEN_TTL);
        let token = String::from_utf8(answer.body).map_err(|_| CredsError::Answer)?;
        let until = now
            .checked_add(Duration::from_secs(ttl.saturating_sub(TOKEN_BUFFER)))
            .unwrap_or(now);
        *self.token.lock().unwrap_or_else(PoisonError::into_inner) = Some((token.clone(), until));
        Ok(token)
    }

    async fn ask(&self) -> Result<Credentials, CredsError> {
        let context = &self.context;
        let env = &context.env;
        if env
            .var("AWS_EC2_METADATA_DISABLED")
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
        {
            return Err(CredsError::NotConfigured);
        }
        let base = env
            .var("AWS_EC2_METADATA_SERVICE_ENDPOINT")
            .unwrap_or_else(|| {
                let ipv6 = env
                    .var("AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE")
                    .is_some_and(|mode| mode.eq_ignore_ascii_case("ipv6"));
                let host = if ipv6 {
                    "[fd00:ec2::254]"
                } else {
                    "169.254.169.254"
                };
                format!("http://{host}")
            });
        let base = base.trim_end_matches('/');
        match self.keys(base).await {
            // the service no longer takes the token: once more with a new one
            Err(CredsError::Refused(401, _)) => {
                *self.token.lock().unwrap_or_else(PoisonError::into_inner) = None;
                self.keys(base).await
            }
            other => other,
        }
    }

    async fn keys(&self, base: &str) -> Result<Credentials, CredsError> {
        let context = &self.context;
        let token = self.token(base).await?;
        let get = |path: &str| -> Result<HttpRequest, CredsError> {
            let mut request =
                HttpRequest::new(Method::Get, url(&format!("{base}{path}"))?, MAX_ANSWER);
            header(&mut request.headers, "x-aws-ec2-metadata-token", &token)?;
            Ok(request)
        };
        let list = "/latest/meta-data/iam/security-credentials/";
        let roles = fetch(context, &get(list)?, IMDS_ATTEMPTS, IMDS_TIMEOUT)
            .await
            .map_err(uncoded)?;
        let role = std::str::from_utf8(&roles.body)
            .ok()
            .and_then(|text| text.lines().next())
            .filter(|role| !role.is_empty())
            .ok_or(CredsError::Answer)?;
        let request = get(&format!("{list}{role}"))?;
        let answer = fetch(context, &request, IMDS_ATTEMPTS, IMDS_TIMEOUT)
            .await
            .map_err(uncoded)?;
        // expired keys are told as they are: the cache decides
        json_credentials(&answer.body)
    }
}

impl Provide for Imds {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(self.ask())
    }
}
