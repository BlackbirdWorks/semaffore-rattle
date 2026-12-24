//! The source of semaffore's `S3Source`: paged listings, the `ETag` (else the size) as the version, bounded reads.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_awscreds::{
    default_chain, load_timeout, unsupported_profile, AssumeRole, Cached, Context, Credentials,
    Provide, RetryQuota, Static, WebIdentity,
};
use sr_config::{ChecksumMode, CredentialsKind, S3Connection, Secret};
use sr_core::ratelimit::Limit;
use sr_core::secret::{resolve_secret_with, Lookup};
use sr_core::source::{
    BoxFuture, FolderPage, Object, ObjectInfo, Source, SourceError, Version, MAX_OBJECT_BYTES,
};
use sr_core::trace::{Attr, Child, PassTrace, SpanKind};
use sr_log::Logger;
use sr_rt::Handle;
use sr_time::Timestamp;
use sr_xml::Element;

use crate::checksum;
use crate::client::{
    client_config, unsupported, Address, Client, Failure, MAX_BACKOFF, REQUEST_TIMEOUT,
};
use crate::error::S3BuildError;

/// The largest page of a listing (semaphore: `MaxPage`).
pub const MAX_PAGE: usize = 1000;
/// Default attempts of one request (semaphore: 3).
const MAX_ATTEMPTS: u32 = 3;
/// A page of a thousand keys of 1024 bytes, every byte escaped, fits.
const MAX_LISTING_BYTES: u64 = 8 * 1024 * 1024;
const NO_BUCKET: &str = "NoSuchBucket";

/// The codes of a client error that passes: a throttle (Go `throttleCode`), and a signature that will be good again
/// with renewed credentials or a clock set right (Go `refreshCode`).
const RETRYABLE_CODES: [&str; 7] = [
    "SlowDown",
    "Throttling",
    "ThrottlingException",
    "RequestLimitExceeded",
    "RequestTimeout",
    "ExpiredToken",
    "RequestTimeTooSkewed",
];

/// Request counters, for tests and operators.
#[derive(Debug)]
pub struct S3Stats {
    lists: AtomicU64,
    gets: AtomicU64,
    client: Arc<Client>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl S3Stats {
    /// `ListObjectsV2` operations (one per page).
    #[must_use]
    pub fn lists(&self) -> u64 {
        self.lists.load(Ordering::Acquire)
    }

    /// `GetObject` operations.
    #[must_use]
    pub fn gets(&self) -> u64 {
        self.gets.load(Ordering::Acquire)
    }

    /// HTTP requests sent, retries included.
    #[must_use]
    pub fn requests(&self) -> u64 {
        self.client.requests.load(Ordering::Acquire)
    }

    /// Requests sent again after a transient failure.
    #[must_use]
    pub fn retries(&self) -> u64 {
        self.requests()
            .saturating_sub(self.lists().saturating_add(self.gets()))
    }
}

/// A listing that the request limit stopped: the pages it got and where the next one starts.
type Partial = (Option<String>, Vec<ObjectInfo>);

struct Page {
    entries: Vec<ObjectInfo>,
    next: Option<String>,
}

/// A bucket as a source.
pub struct S3Source {
    client: Arc<Client>,
    bucket: String,
    validate: bool,
    page_size: usize,
    stats: Arc<S3Stats>,
    limit: Option<Arc<Limit>>,
    partial: Mutex<BTreeMap<String, Partial>>,
    pass: PassTrace,
}

impl fmt::Debug for S3Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Source")
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

struct Secrets<'a> {
    name: &'a str,
    handle: &'a Handle,
    var: &'a Lookup,
}

impl Secrets<'_> {
    async fn get(
        &self,
        key: &'static str,
        secret: Option<&Secret>,
    ) -> Result<Option<String>, S3BuildError> {
        resolve_secret_with(self.handle, secret, self.var)
            .await
            .map_err(|_| S3BuildError::SecretUnresolved {
                connection: self.name.to_owned(),
                key,
            })
    }
}

/// The retry settings of a connection, which its own STS client and its cache take too.
#[derive(Clone, Copy)]
struct Retry {
    attempts: u32,
    max_backoff: Duration,
    load_limit: Duration,
}

// Functions, not closures: Rattle refuses another crate that awaits a future which holds a closure (a compiler bug).

/// The default chain, cached.
fn chain(context: &Context, retry: Retry) -> Arc<Cached> {
    Arc::new(
        Cached::new(Arc::new(default_chain(context)), context.clone())
            .with_load_timeout(retry.load_limit),
    )
}

/// The setting of a block that its kind needs, or the error of an incomplete block.
fn needed(value: Option<&String>, connection: &str) -> Result<String, S3BuildError> {
    value
        .cloned()
        .ok_or_else(|| S3BuildError::Credentials(connection.to_owned()))
}

/// The source of credentials the block names; no block is the default chain.
async fn provider(
    secrets: &Secrets<'_>,
    connection: &S3Connection,
    context: &Context,
    retry: Retry,
) -> Result<Arc<dyn Provide>, S3BuildError> {
    // said at start: the chain would fail every request at a profile it cannot use
    let kind = connection.credentials.as_ref().and_then(|block| block.kind);
    if matches!(
        kind,
        None | Some(CredentialsKind::Chain | CredentialsKind::AssumeRole)
    ) {
        if let Some(setting) = unsupported_profile(context).await {
            return Err(S3BuildError::Profile {
                connection: secrets.name.to_owned(),
                setting,
            });
        }
    }
    let Some(block) = connection.credentials.as_ref() else {
        return Ok(chain(context, retry));
    };
    let source: Arc<dyn Provide> = match block.kind.unwrap_or(CredentialsKind::Chain) {
        CredentialsKind::Chain => return Ok(chain(context, retry)),
        CredentialsKind::Static => {
            let key = secrets
                .get("accessKeyId", block.access_key_id.as_ref())
                .await?;
            let secret = secrets
                .get("secretAccessKey", block.secret_access_key.as_ref())
                .await?;
            let (Some(key), Some(secret)) = (key, secret) else {
                return Err(S3BuildError::Secret(secrets.name.to_owned()));
            };
            let token = secrets
                .get("sessionToken", block.session_token.as_ref())
                .await?;
            let Ok(fixed) = Credentials::new(&key, &secret, token.as_deref(), None) else {
                return Err(S3BuildError::Secret(secrets.name.to_owned()));
            };
            return Ok(Arc::new(Static(fixed)));
        }
        CredentialsKind::WebIdentity => Arc::new(
            WebIdentity::new(
                context.clone(),
                needed(block.role_arn.as_ref(), secrets.name)?,
                needed(block.token_file.as_ref(), secrets.name)?,
                block.session_name.clone(),
                block.sts_endpoint.clone(),
            )
            .with_retry(retry.attempts, retry.max_backoff),
        ),
        CredentialsKind::AssumeRole => {
            let role = needed(block.role_arn.as_ref(), secrets.name)?;
            let external = secrets
                .get("externalId", block.external_id.as_ref())
                .await?;
            Arc::new(
                AssumeRole::new(context.clone(), chain(context, retry), role)
                    .with(
                        block.session_name.clone(),
                        external,
                        block.sts_endpoint.clone(),
                    )
                    .with_retry(retry.attempts, retry.max_backoff),
            )
        }
    };
    Ok(Arc::new(
        Cached::new(source, context.clone()).with_load_timeout(retry.load_limit),
    ))
}

impl S3Source {
    /// A source from a bootstrap S3 connection (`name` is the connection name, for errors). The region of `context` is
    /// replaced by that of the connection; its HTTP client should be made with [`crate::client_config`].
    ///
    /// # Errors
    /// [`S3BuildError`] when the bucket, a secret, the endpoint or a setting is not usable.
    pub async fn connect(
        name: &str,
        connection: &S3Connection,
        var: &Lookup,
        handle: &Handle,
        mut context: Context,
    ) -> Result<Self, S3BuildError> {
        let bucket = connection
            .bucket
            .clone()
            .filter(|bucket| !bucket.is_empty())
            .ok_or_else(|| S3BuildError::NoBucket(name.to_owned()))?;
        if connection.ca_bundle_file.is_some() {
            return Err(S3BuildError::CaBundle(name.to_owned()));
        }
        // as `clientsection.go`: unset, null and the empty text are the default. `adaptive` is taken and runs as
        // standard: its client-side rate limiter is not written
        if let Some(mode) = connection.client.get("retryMode") {
            let known = matches!(mode, sr_config::Value::Null)
                || matches!(mode.as_str(), Some("" | "standard" | "adaptive"));
            if !known {
                return Err(S3BuildError::RetryMode(name.to_owned()));
            }
        }
        let retry = connection.retry;
        let attempts = retry
            .and_then(|retry| retry.max_attempts)
            .map_or(Ok(MAX_ATTEMPTS), |attempts| {
                u32::try_from(attempts).map_err(|_| S3BuildError::Attempts(name.to_owned()))
            })?;
        if let Some(form) = unsupported(&connection.region, &bucket) {
            return Err(S3BuildError::Unsupported {
                connection: name.to_owned(),
                form,
            });
        }
        context.region.clone_from(&connection.region);
        let address = Address::new(
            connection.endpoint.as_deref(),
            &connection.region,
            &bucket,
            connection.path_style,
        )
        .ok_or_else(|| S3BuildError::Endpoint(name.to_owned()))?;
        let secrets = Secrets { name, handle, var };
        let max_backoff = retry
            .and_then(|retry| retry.max_backoff)
            .map_or(MAX_BACKOFF, sr_config::Duration::get);
        let request_timeout = connection
            .timeouts
            .and_then(|timeouts| timeouts.request)
            .map_or(REQUEST_TIMEOUT, sr_config::Duration::get);
        let connect_timeout = client_config(connection).connect_timeout;
        let load_limit = load_timeout(attempts, max_backoff, connect_timeout, request_timeout);
        let retries = Retry {
            attempts,
            max_backoff,
            load_limit,
        };
        let credentials = provider(&secrets, connection, &context, retries).await?;
        let client = Arc::new(Client {
            context,
            credentials,
            address,
            attempts,
            max_backoff,
            request_timeout,
            quota: RetryQuota::default(),
            skew: AtomicI64::new(0),
            requests: AtomicU64::new(0),
        });
        Ok(Self {
            stats: Arc::new(S3Stats {
                lists: AtomicU64::new(0),
                gets: AtomicU64::new(0),
                client: Arc::clone(&client),
            }),
            client,
            bucket,
            validate: connection.response_checksum_validation != Some(ChecksumMode::WhenRequired),
            page_size: MAX_PAGE,
            limit: None,
            partial: Mutex::new(BTreeMap::new()),
            pass: PassTrace::default(),
        })
    }

    /// The same source, writing the lines of a failed credential refresh to `log`.
    #[must_use]
    pub fn with_log(self, log: &Logger) -> Self {
        self.client.credentials.log_to(log);
        self
    }

    /// The same source with a smaller page (one to [`MAX_PAGE`] keys), to make a listing paginate.
    #[must_use]
    pub fn with_page_size(mut self, size: usize) -> Self {
        self.page_size = size.clamp(1, MAX_PAGE);
        self
    }

    /// The same source behind a request limit: one request of the limit per page of a listing and per read.
    #[must_use]
    pub fn with_limit(mut self, limit: Arc<Limit>) -> Self {
        self.limit = Some(limit);
        self
    }

    /// The same source with its client spans under the flag source pass that `pass` follows.
    #[must_use]
    pub fn with_pass_trace(mut self, pass: PassTrace) -> Self {
        self.pass = pass;
        self
    }

    /// The request counters.
    #[must_use]
    pub fn stats(&self) -> Arc<S3Stats> {
        Arc::clone(&self.stats)
    }

    /// The client span of one operation, with the name and attributes of the AWS SDK for Go.
    fn span(&self, name: &str, method: &'static str) -> Child {
        let mut span = self.pass.current().child(name, SpanKind::Client);
        span.set_with("rpc.system", || Attr::Str("aws-api".to_owned()));
        span.set_with("rpc.service", || Attr::Str("S3".to_owned()));
        span.set_with("rpc.method", || Attr::Str(method.to_owned()));
        span
    }

    fn take(&self) -> Result<(), SourceError> {
        self.limit.as_ref().map_or(Ok(()), |limit| limit.take())
    }

    fn partial(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Partial>> {
        self.partial.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One `ListObjectsV2` request with its span.
    async fn page(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
    ) -> Result<Page, SourceError> {
        self.stats.lists.fetch_add(1, Ordering::AcqRel);
        let span = self.span("S3.ListObjectsV2", "ListObjectsV2");
        let size = self.page_size.to_string();
        // no `encoding-type`, as the SDK: a key that XML cannot carry fails the listing
        let mut query = vec![("list-type", "2"), ("max-keys", &size), ("prefix", prefix)];
        if let Some(delimiter) = delimiter {
            query.push(("delimiter", delimiter));
        }
        if let Some(token) = token {
            query.push(("continuation-token", token));
        }
        let page = match self.client.get("", &query, false, MAX_LISTING_BYTES).await {
            Ok(answer) => parse_page(&answer.body).ok_or_else(|| SourceError::failed("service")),
            Err(Failure::Answer(404, code)) if code.as_deref() != Some(NO_BUCKET) => {
                Err(SourceError::failed("bucket not found"))
            }
            Err(failure) => Err(error_of(failure)),
        };
        end(span, page.is_ok());
        page
    }

    /// The pages of a listing; `paged` is set once a page of this call was answered.
    async fn pages(
        &self,
        prefix: &str,
        max_keys: usize,
        paged: &mut bool,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        // a listing the request limit stopped resumes after its last good page (semaphore keeps the same pages)
        let (mut token, mut found) = self.partial().remove(prefix).unwrap_or_default();
        loop {
            if let Err(error) = self.take() {
                if matches!(error, SourceError::Throttled) {
                    self.partial().insert(prefix.to_owned(), (token, found));
                }
                return Err(error);
            }
            let page = self.page(prefix, None, token.as_deref()).await?;
            *paged = true;
            found.extend(page.entries);
            if found.len() > max_keys {
                break;
            }
            match page.next {
                Some(next) if token.as_ref() != Some(&next) => token = Some(next),
                _ => break,
            }
        }
        found.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(found)
    }

    async fn folder_page(
        &self,
        folder: &str,
        token: Option<&str>,
    ) -> Result<FolderPage, SourceError> {
        self.take()?;
        let page = self.page(folder, Some("/"), token).await?;
        Ok(FolderPage {
            entries: page.entries,
            next: page.next.filter(|next| token != Some(next.as_str())),
        })
    }

    async fn object(&self, key: &str) -> Result<Object, SourceError> {
        self.take()?;
        self.stats.gets.fetch_add(1, Ordering::AcqRel);
        let span = self.span("S3.GetObject", "GetObject");
        let sent = self
            .client
            .get(
                key,
                &[("x-id", "GetObject")],
                self.validate,
                MAX_OBJECT_BYTES,
            )
            .await;
        // as the Go SDK: every error answer is an error span
        end(span, sent.is_ok());
        let answer = match sent {
            Ok(answer) => answer,
            Err(Failure::Answer(404, code)) if code.as_deref() != Some(NO_BUCKET) => {
                return Err(SourceError::NotFound)
            }
            Err(failure) => return Err(error_of(failure)),
        };
        if self.validate && !checksum::matches(&answer.headers, &answer.body) {
            return Err(SourceError::failed("body"));
        }
        let etag = answer
            .headers
            .get("etag")
            .and_then(|etag| std::str::from_utf8(etag).ok());
        Ok(Object {
            key: key.to_owned(),
            version: version_of(etag, u64::try_from(answer.body.len()).ok()),
            body: answer.body,
        })
    }
}

/// An error answer (Go `classifyS3`, a 404 aside): a client error and a missing bucket are the store's refusal, which
/// is its answer about what was asked; anything else is a failure of the store.
fn error_of(failure: Failure) -> SourceError {
    match failure {
        Failure::Kind("too large") => SourceError::TooLarge,
        Failure::Kind(word) => SourceError::failed(word),
        Failure::Answer(status, code) => {
            let code = code.as_deref();
            let refused = match status {
                _ if code == Some(NO_BUCKET) => true,
                429 => false,
                400..=499 => !code.is_some_and(|code| RETRYABLE_CODES.contains(&code)),
                _ => false,
            };
            if refused {
                SourceError::Denied
            } else {
                SourceError::failed("service")
            }
        }
    }
}

fn parse_page(body: &[u8]) -> Option<Page> {
    let root = Element::parse(body, body.len()).ok()?;
    if root.name() != "ListBucketResult" {
        return None;
    }
    let entries = root
        .children("Contents")
        .filter_map(|content| {
            let size = content
                .child_text("Size")
                .and_then(|size| size.parse().ok());
            Some(ObjectInfo {
                key: content.child_text("Key")?.to_owned(),
                version: version_of(content.child_text("ETag"), size),
                size,
                modified: content.child_text("LastModified").and_then(modified),
            })
        })
        .collect();
    Some(Page {
        entries,
        next: root.child_text("NextContinuationToken").map(str::to_owned),
    })
}

/// Whole seconds, as every request of S3 can give it (`storekit.WholeSecond`).
fn modified(text: &str) -> Option<std::time::SystemTime> {
    let at = Timestamp::parse_current_date_time(text).ok()?;
    let seconds = u64::try_from(at.unix_seconds()).ok()?;
    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(seconds))
}

/// End the span of an operation; the status carries no description.
fn end(mut span: Child, ok: bool) {
    if ok {
        span.ok();
    } else {
        span.fail("");
    }
}

/// The `ETag` without its quotes. A store that sends none is told apart by the size, as in semaphore's marker
/// (`ETag/size`), so a listing and a read of the same bytes agree.
fn version_of(etag: Option<&str>, size: Option<u64>) -> Version {
    match etag.map(|raw| raw.trim().trim_matches('"')) {
        Some(etag) if !etag.is_empty() => Version::new(etag),
        _ => Version::new(size.map_or_else(String::new, |size| format!("/{size}"))),
    }
}

impl Source for S3Source {
    fn request_limit(&self) -> Option<u32> {
        self.limit.as_ref().map(|limit| limit.per_second())
    }

    fn forget_listing(&self, place: &str) {
        self.partial().remove(place);
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move { self.pages(prefix, usize::MAX, &mut false).await })
    }

    fn list_paged<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        self.list_bounded(prefix, usize::MAX)
    }

    fn list_bounded<'a>(
        &'a self,
        prefix: &'a str,
        max_keys: usize,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let mut paged = false;
            let found = self.pages(prefix, max_keys, &mut paged).await;
            (found, paged)
        })
    }

    fn lists_folders(&self) -> bool {
        true
    }

    fn list_folder<'a>(
        &'a self,
        folder: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        Box::pin(self.folder_page(folder, token))
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(self.object(key))
    }
}
