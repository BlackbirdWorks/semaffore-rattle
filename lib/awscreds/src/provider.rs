//! The ports of this crate and the values that pass through them.

use std::fmt;
use std::future::Future;
use std::io::Read;
use std::pin::Pin;
use std::sync::Arc;
use std::time::SystemTime;

use sr_httpclient::HttpSend;
use sr_log::Logger;
use sr_rt::{Handle, Timer};
use sr_time::Timestamp;

use crate::error::CredsError;

/// A token file or an answer is never longer than this.
const MAX_FILE: u64 = 64 * 1024;

/// Keys to sign with, and until when they are good.
#[derive(Debug, Clone)]
pub struct Credentials {
    /// The keys. Debug output shows none of them.
    pub keys: sr_sigv4::Credentials,
    /// When they stop being accepted; `None` for keys that do not expire.
    pub expires: Option<Timestamp>,
    /// Whether a service gave them, so that they stay in use when it cannot be asked again.
    pub stable: bool,
}

impl Credentials {
    /// # Errors
    /// [`CredsError::Answer`] for a part that cannot go into a header.
    pub fn new(
        access_key_id: &str,
        secret: &str,
        token: Option<&str>,
        expires: Option<Timestamp>,
    ) -> Result<Self, CredsError> {
        let keys = sr_sigv4::Credentials::new(access_key_id, secret, token)
            .map_err(|_| CredsError::Answer)?;
        Ok(Self {
            keys,
            expires,
            stable: false,
        })
    }
}

/// The future of [`Provide::load`].
pub type ProvideFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Credentials, CredsError>> + Send + 'a>>;

/// A source of credentials.
pub trait Provide: Send + Sync {
    /// The credentials of this source, asked anew.
    ///
    /// # Errors
    /// [`CredsError::NotConfigured`] if the source is not set up; any other error stops a chain.
    fn load(&self) -> ProvideFuture<'_>;

    /// The service called `rejected` expired: what is kept of them is not given again.
    fn invalidate(&self, rejected: &Credentials) {
        let _ = rejected;
    }

    /// Where the lines of a failed refresh go from now on.
    fn log_to(&self, log: &Logger) {
        let _ = log;
    }
}

/// Environment variables.
pub trait Environment: Send + Sync {
    /// The value of `name`; an empty one counts as unset.
    fn var(&self, name: &str) -> Option<String>;
}

/// The variables of this process.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessEnv;

impl Environment for ProcessEnv {
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|value| !value.is_empty())
    }
}

/// The region of the environment: `AWS_REGION`, else `AWS_DEFAULT_REGION`.
#[must_use]
pub fn region(env: &dyn Environment) -> Option<String> {
    env.var("AWS_REGION")
        .or_else(|| env.var("AWS_DEFAULT_REGION"))
}

/// The future of [`Files::read`].
pub type ReadFuture<'a> = Pin<Box<dyn Future<Output = Result<String, CredsError>> + Send + 'a>>;

/// Reads token files.
pub trait Files: Send + Sync {
    /// The text of the file at `path`.
    fn read(&self, path: String) -> ReadFuture<'_>;
}

/// The files of this machine, read on the blocking pool of a runtime.
pub struct RuntimeFiles(pub Handle);

impl Files for RuntimeFiles {
    fn read(&self, path: String) -> ReadFuture<'_> {
        let job = self.0.spawn_blocking(move || {
            let mut text = String::new();
            std::fs::File::open(path)
                .and_then(|file| file.take(MAX_FILE).read_to_string(&mut text))
                .map(|_| text)
        });
        Box::pin(async move {
            match job.await {
                Ok(Ok(text)) => Ok(text),
                Ok(Err(_)) | Err(_) => Err(CredsError::TokenFile),
            }
        })
    }
}

/// The time of day.
pub trait WallClock: Send + Sync {
    /// Now.
    fn now(&self) -> Timestamp;
}

/// The clock of the system.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl WallClock for SystemClock {
    fn now(&self) -> Timestamp {
        // a clock outside the years of a timestamp reads as the epoch
        Timestamp::from_system_time(SystemTime::now()).unwrap_or_default()
    }
}

/// A number from 0 up to 1, to spread refreshes and retries.
pub type Jitter = Arc<dyn Fn() -> f64 + Send + Sync>;

/// What the sources work with.
#[derive(Clone)]
pub struct Context {
    /// The environment.
    pub env: Arc<dyn Environment>,
    /// Token files.
    pub files: Arc<dyn Files>,
    /// The network.
    pub http: Arc<dyn HttpSend>,
    /// Waits and deadlines.
    pub timer: Arc<dyn Timer>,
    /// Expiry times.
    pub clock: Arc<dyn WallClock>,
    /// Spread.
    pub jitter: Jitter,
    /// The region whose token service is asked.
    pub region: String,
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("region", &self.region)
            .finish_non_exhaustive()
    }
}

/// Fixed keys.
#[derive(Debug, Clone)]
pub struct Static(pub Credentials);

impl Provide for Static {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(async move { Ok(self.0.clone()) })
    }
}
