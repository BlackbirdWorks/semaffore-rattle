//! The chain of sources, and the cache in front of one.

use std::fmt;
use std::sync::{Arc, Mutex as Lock, PoisonError};
use std::time::Duration;

use sr_rt::{timeout, Mutex};
use sr_time::Timestamp;

use crate::error::CredsError;
use crate::provider::{Context, Credentials, Provide, ProvideFuture};

/// The SDK's identity cache: how long before expiry it loads again, ...
const BUFFER: Duration = Duration::from_secs(10);
/// ... of which up to this share is taken off at random, ...
const JITTER_SHARE: f64 = 0.5;
/// ... how long keys without an expiry are kept, ...
const DEFAULT_LIFE: Duration = Duration::from_secs(15 * 60);
/// ... and how long one load may take.
const LOAD_TIMEOUT: Duration = Duration::from_secs(5);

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

struct Entry {
    credentials: Credentials,
    refresh_at: Timestamp,
}

/// Keeps what a source gave until shortly before it expires. Callers that find nothing fresh wait for one load.
pub struct Cached {
    source: Arc<dyn Provide>,
    context: Context,
    entry: Mutex<Option<Entry>>,
    /// The keys last called expired: not given again, loaded anew instead.
    rejected: Lock<Option<sr_sigv4::Credentials>>,
}

impl Cached {
    /// A cache in front of `source`.
    #[must_use]
    pub fn new(source: Arc<dyn Provide>, context: Context) -> Self {
        Self {
            source,
            context,
            entry: Mutex::new(None),
            rejected: Lock::new(None),
        }
    }

    fn refresh_at(&self, expires: Option<Timestamp>) -> Timestamp {
        let now = self.context.clock.now();
        let expires = expires
            .or_else(|| now.checked_add(DEFAULT_LIFE))
            .unwrap_or(now);
        let share = (self.context.jitter)().clamp(0.0, 1.0) * JITTER_SHARE;
        let early = BUFFER.saturating_sub(BUFFER.mul_f64(share));
        expires.checked_sub(early).unwrap_or(now)
    }
}

impl Provide for Cached {
    fn invalidate(&self, rejected: &Credentials) {
        *self.rejected.lock().unwrap_or_else(PoisonError::into_inner) = Some(rejected.keys.clone());
    }

    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(async move {
            // held over the load: that is what makes it one load
            let mut entry = self.entry.lock().await;
            if let Some(kept) = entry.as_ref() {
                let rejected = self
                    .rejected
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if rejected.as_ref() != Some(&kept.credentials.keys)
                    && self.context.clock.now() < kept.refresh_at
                {
                    return Ok(kept.credentials.clone());
                }
            }
            *entry = None;
            let credentials = timeout(&*self.context.timer, LOAD_TIMEOUT, self.source.load())
                .await
                .map_err(|_| CredsError::Timeout)??;
            *entry = Some(Entry {
                credentials: credentials.clone(),
                refresh_at: self.refresh_at(credentials.expires),
            });
            Ok(credentials)
        })
    }
}

impl fmt::Debug for Cached {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cached").finish_non_exhaustive()
    }
}
