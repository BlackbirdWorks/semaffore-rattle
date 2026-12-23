//! The chain of sources, and the identity cache of the SDK in front of one: `aws-runtime` 1.12.0
//! `static_stability.rs`.

use std::fmt;
use std::sync::{Arc, Mutex as Lock, MutexGuard as Held, PoisonError};
use std::time::Duration;

use sr_log::{Logger, Value};
use sr_rt::{timeout, Mutex};
use sr_time::Timestamp;

use crate::error::CredsError;
use crate::provider::{Context, Credentials, Provide, ProvideFuture};

/// From this long before the expiry every caller waits for a refresh.
const MANDATORY_WINDOW: Duration = Duration::from_secs(60);
/// The buffer of keys that static stability does not cover.
const CACHING_ONLY_BUFFER: Duration = Duration::from_secs(10);
/// How long keys without an expiry are kept.
const NO_EXPIRATION_LIFE: Duration = Duration::from_secs(15 * 60);
/// The shortest and the longest wait after a failed refresh.
const BACKOFF_MIN: u64 = 60;
const BACKOFF_UPPER_MIN: u64 = 90;
const BACKOFF_UPPER_MAX: u64 = 600;
/// A refusal that will not change is given again for 1 s and up to this many more.
const ERROR_CACHE_SPREAD: u64 = 4;
/// The SDK's connect timeout where none or a shorter one is set.
const DEFAULT_CONNECT: Duration = Duration::from_millis(3100);
/// Codes after which STS will not change its answer (`sts/util.rs`).
const TERMINAL: [&str; 6] = [
    "AccessDenied",
    "IDPRejectedClaim",
    "InvalidIdentityToken",
    "MalformedPolicyDocument",
    "PackedPolicyTooLarge",
    "RegionDisabledException",
];

/// How long one load may take, so that the source's own retries can end first. It follows from the client's settings
/// (`pessimistic_load_timeout`).
#[must_use]
pub fn load_timeout(
    attempts: u32,
    max_backoff: Duration,
    connect: Duration,
    attempt: Duration,
) -> Duration {
    let mut backoff = Duration::from_secs(1);
    let mut total = Duration::ZERO;
    for _ in 1..attempts {
        total = total.saturating_add(backoff.min(max_backoff));
        backoff = backoff.saturating_mul(2);
    }
    let per_attempt = connect.max(DEFAULT_CONNECT).saturating_mul(2).max(attempt);
    total
        .saturating_add(per_attempt.saturating_mul(attempts))
        .max(per_attempt)
}

/// The first source that is set up.
pub struct Chain(Vec<Box<dyn Provide>>);

impl Chain {
    /// Sources in the order they are asked.
    #[must_use]
    pub fn new(sources: Vec<Box<dyn Provide>>) -> Self {
        Self(sources)
    }
}

impl Provide for Chain {
    fn log_to(&self, log: &Logger) {
        for source in &self.0 {
            source.log_to(log);
        }
    }

    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(async move {
            for source in &self.0 {
                match source.load().await {
                    Err(CredsError::NotConfigured) => {}
                    other => return other,
                }
            }
            Err(CredsError::NotConfigured)
        })
    }
}

/// What is kept, and when it is asked for again.
#[derive(Default)]
struct State {
    /// Only ever replaced, never cleared: that is the static stability.
    cached: Option<Credentials>,
    expiration: Option<Timestamp>,
    /// From here one caller refreshes while the others are served.
    advisory_at: Timestamp,
    /// From here all callers wait.
    mandatory_at: Timestamp,
    /// No refresh before this, after one failed.
    next_allowed: Option<Timestamp>,
    /// A terminal refusal and until when it is given again.
    error: Option<(CredsError, Timestamp)>,
    /// The access key id a service rejected.
    rejected: Option<String>,
}

enum Decision {
    Serve(Credentials),
    Advisory(Credentials),
    Mandatory,
    Initial,
}

fn expired(expiration: Option<Timestamp>, now: Timestamp) -> bool {
    expiration.is_some_and(|at| at <= now)
}

fn earlier(at: Timestamp, by: Duration) -> Timestamp {
    at.checked_sub(by).unwrap_or(at)
}

fn later(at: Timestamp, by: Duration) -> Timestamp {
    at.checked_add(by).unwrap_or(at)
}

fn advisory_window(life: Duration) -> Duration {
    let seconds = if life <= Duration::from_secs(20 * 60) {
        300
    } else if life < Duration::from_secs(90 * 60) {
        900
    } else {
        3600
    };
    Duration::from_secs(seconds)
}

/// A whole number from 0 up to and with `top`, picked by `share`.
fn pick(share: f64, top: u64) -> u64 {
    let mut picked = 0;
    let slots = Duration::from_secs(top.saturating_add(1));
    if share > 0.0 {
        picked = slots.mul_f64(share.min(1.0)).as_secs();
    }
    picked.min(top)
}

impl State {
    fn classify(&self, now: Timestamp) -> Decision {
        let Some(cached) = &self.cached else {
            return Decision::Initial;
        };
        if now < self.advisory_at || self.next_allowed.is_some_and(|at| now < at) {
            Decision::Serve(cached.clone())
        } else if now < self.mandatory_at {
            Decision::Advisory(cached.clone())
        } else {
            Decision::Mandatory
        }
    }

    /// What another caller left while this one waited, if it can be served.
    fn recheck(&self, now: Timestamp) -> Option<Credentials> {
        match self.classify(now) {
            Decision::Serve(cached) => Some(cached),
            Decision::Advisory(_) | Decision::Mandatory | Decision::Initial => None,
        }
    }

    fn rejects(&self, credentials: &Credentials) -> bool {
        self.rejected.as_deref() == Some(credentials.keys.access_key_id())
    }

    fn expire_if_rejected(&mut self, now: Timestamp, share: f64) {
        if !self.cached.as_ref().is_some_and(|kept| self.rejects(kept)) {
            return;
        }
        let past = Timestamp::UNIX_EPOCH;
        self.expiration = Some(past);
        self.advisory_at = past;
        self.mandatory_at = past;
        // a long wait set while the keys had life left is cut to that of keys that have none
        let cap = later(now, Duration::from_secs(BACKOFF_UPPER_MIN));
        if self.next_allowed.is_some_and(|at| at > cap) {
            self.next_allowed = Some(later(now, backoff(share, Duration::ZERO)));
        }
    }

    /// Why an answer of the source counts as a failed refresh.
    fn refusal(&self, fresh: &Credentials, now: Timestamp) -> Option<&'static str> {
        let gone = expired(fresh.expires, now);
        if !fresh.stable {
            return gone.then_some("the source gave expired credentials");
        }
        // the first answer is kept even expired: there is nothing else
        let cached = self.cached.as_ref()?;
        if gone {
            Some("the source gave expired credentials")
        } else if self.rejects(fresh) {
            Some("the source gave the credentials a service rejected")
        } else if fresh.expires.is_none() && cached.expires.is_some() {
            Some("the source gave credentials without an expiration")
        } else {
            None
        }
    }

    fn keep(&mut self, fresh: &Credentials, now: Timestamp) {
        if let Some(expiry) = fresh.expires {
            self.expiration = Some(expiry);
            if fresh.stable {
                let life = expiry.duration_since(now).unwrap_or_default();
                self.advisory_at = earlier(expiry, advisory_window(life));
                self.mandatory_at = earlier(expiry, MANDATORY_WINDOW);
            } else {
                self.advisory_at = earlier(expiry, CACHING_ONLY_BUFFER);
                self.mandatory_at = self.advisory_at;
            }
        } else {
            self.expiration = None;
            self.advisory_at = later(now, NO_EXPIRATION_LIFE);
            self.mandatory_at = self.advisory_at;
        }
        self.cached = Some(fresh.clone());
        self.next_allowed = None;
        self.error = None;
        self.rejected = None;
    }
}

/// Uniform from 60 s up to half the life left, kept between 90 and 600.
fn backoff(share: f64, life: Duration) -> Duration {
    let upper = (life.as_secs() / 2).clamp(BACKOFF_UPPER_MIN, BACKOFF_UPPER_MAX);
    Duration::from_secs(BACKOFF_MIN.saturating_add(pick(share, upper.saturating_sub(BACKOFF_MIN))))
}

/// The identity cache of the SDK. Keys are asked for again ahead of their end, one load at a time. When a refresh of
/// keys from a service fails, the cached ones stay in use, past their end too, and the source is left alone for 60 to
/// 600 s. A terminal refusal of STS is raised instead.
///
/// The load runs in the caller that asked for it: a caller that leaves drops it, and the next one loads.
pub struct Cached {
    source: Arc<dyn Provide>,
    context: Context,
    limit: Duration,
    state: Lock<State>,
    gate: Mutex<()>,
    log: Lock<Logger>,
}

impl Cached {
    /// A cache in front of `source`, with the load timeout of a client of default settings.
    #[must_use]
    pub fn new(source: Arc<dyn Provide>, context: Context) -> Self {
        Self {
            source,
            context,
            limit: load_timeout(
                3,
                Duration::from_secs(20),
                DEFAULT_CONNECT,
                Duration::from_secs(30),
            ),
            state: Lock::default(),
            gate: Mutex::new(()),
            log: Lock::new(Logger::disabled()),
        }
    }

    /// The same cache, writing the lines of a failed refresh to `log`.
    #[must_use]
    pub fn with_log(self, log: &Logger) -> Self {
        self.log_to(log);
        self
    }

    /// The same cache with another [`load_timeout`].
    #[must_use]
    pub fn with_load_timeout(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    fn state(&self) -> Held<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn share(&self) -> f64 {
        (self.context.jitter)()
    }

    /// Asks the source; the gate is held by the caller.
    async fn refresh(&self) -> Result<Credentials, CredsError> {
        {
            let state = self.state();
            if let Some((error, until)) = &state.error {
                if self.context.clock.now() < *until {
                    return Err(error.clone());
                }
            }
        }
        let previous = self.state().cached.clone();
        let answer = timeout(&*self.context.timer, self.limit, self.source.load())
            .await
            .map_err(|_| CredsError::Timeout)
            .and_then(|answer| answer);
        let now = self.context.clock.now();
        let mut state = self.state();
        let (error, told) = match answer {
            Ok(fresh) => match state.refusal(&fresh, now) {
                None => {
                    state.keep(&fresh, now);
                    return Ok(fresh);
                }
                Some(reason) => (CredsError::Expired, reason.to_owned()),
            },
            Err(error) => {
                let told = error.to_string();
                (error, told)
            }
        };
        state.expire_if_rejected(now, self.share());
        if matches!(&error, CredsError::Refused(_, Some(code)) if TERMINAL.contains(&code.as_str()))
        {
            let spread =
                Duration::from_secs(pick(self.share(), ERROR_CACHE_SPREAD).saturating_add(1));
            state.error = Some((error.clone(), later(now, spread)));
            return Err(error);
        }
        match previous {
            // keys without an expiry have no static stability
            Some(kept) if kept.expires.is_none() => Err(error),
            Some(kept) if kept.stable => {
                let life = state
                    .expiration
                    .and_then(|at| at.duration_since(now))
                    .unwrap_or_default();
                let wait = backoff(self.share(), life);
                state.next_allowed = Some(later(now, wait));
                drop(state);
                let log = self
                    .log
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                log.warn(
                    "credential refresh failed, the cached credentials stay in use",
                    &[
                        ("error", Value::from(told)),
                        ("retry_in_seconds", Value::from(wait.as_secs())),
                    ],
                );
                Ok(kept)
            }
            Some(kept) if !expired(state.expiration, now) => Ok(kept),
            _ => Err(error),
        }
    }
}

impl Provide for Cached {
    fn log_to(&self, log: &Logger) {
        *self.log.lock().unwrap_or_else(PoisonError::into_inner) = log.clone();
        self.source.log_to(log);
    }

    fn invalidate(&self, rejected: &Credentials) {
        let mut state = self.state();
        let id = rejected.keys.access_key_id();
        // a rejection of keys no longer held is stale
        if !state
            .cached
            .as_ref()
            .is_some_and(|kept| kept.keys.access_key_id() == id)
        {
            return;
        }
        state.rejected = Some(id.to_owned());
        // while a refresh runs it applies the record itself
        if let Ok(_turn) = self.gate.try_lock() {
            let now = self.context.clock.now();
            state.expire_if_rejected(now, self.share());
        }
    }

    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(async move {
            let now = self.context.clock.now();
            let decision = self.state().classify(now);
            match decision {
                Decision::Serve(cached) => Ok(cached),
                Decision::Advisory(cached) => match self.gate.try_lock() {
                    Ok(_turn) => self.refresh().await,
                    Err(_) => Ok(cached),
                },
                Decision::Mandatory => {
                    let _turn = self.gate.lock().await;
                    let found = {
                        let mut state = self.state();
                        state.expire_if_rejected(now, self.share());
                        state.recheck(now)
                    };
                    match found {
                        Some(cached) => Ok(cached),
                        None => self.refresh().await,
                    }
                }
                Decision::Initial => {
                    let _turn = self.gate.lock().await;
                    let found = {
                        let mut state = self.state();
                        state.expire_if_rejected(now, self.share());
                        match &state.cached {
                            // what another caller fetched while this one waited, even expired
                            Some(kept) if kept.expires == state.expiration => Some(kept.clone()),
                            _ => state.recheck(now),
                        }
                    };
                    match found {
                        Some(cached) => Ok(cached),
                        None => self.refresh().await,
                    }
                }
            }
        })
    }
}

impl fmt::Debug for Cached {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cached").finish_non_exhaustive()
    }
}
