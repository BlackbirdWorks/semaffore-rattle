//! The waiting of the background loops. The poll loop itself is not ported yet.

use std::sync::Arc;
use std::time::Duration;

use sr_rt::Timer;

use crate::source::BoxFuture;

/// Waits for the next pass.
pub trait Waiter: Send + Sync {
    /// Resolves when the pass that follows should start.
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()>;
}

/// The waiter of a running relay: a timer.
#[derive(Clone)]
pub struct TimerWaiter(Arc<dyn Timer>);

impl std::fmt::Debug for TimerWaiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TimerWaiter")
    }
}

impl TimerWaiter {
    /// A waiter on `timer`.
    #[must_use]
    pub fn new(timer: Arc<dyn Timer>) -> Self {
        Self(timer)
    }
}

impl Waiter for TimerWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        sr_rt::sleep(self.0.as_ref(), delay)
    }
}

/// The class of a failed start-up check (semaphore `connectcheck.Class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Nothing listens at the address.
    Refused,
    /// No answer within the bound.
    Timeout,
    /// The name does not resolve.
    Dns,
    /// The TLS handshake failed.
    Tls,
    /// The credentials were refused.
    Auth,
    /// The identity may not run a command of the check.
    Permission,
    /// Any other failure.
    Other,
    /// No segment uses the connection (yet): the check waits for a use, and ends as passed when its bound ends
    /// (`ErrNotUsed`: the result is skipped).
    NotUsed,
}

impl Class {
    /// The text that tells what to check (`connectcheck.Cause`); it holds no value of the connection.
    #[must_use]
    pub const fn cause(self) -> &'static str {
        match self {
            Self::Refused => {
                "nothing listens at the address: check the host, the port and the firewall"
            }
            Self::Timeout => {
                "no answer within the bound: check the route to the address, the firewall and the connect timeout"
            }
            Self::Dns => "the name does not resolve: check the host name and the DNS of the relay",
            Self::Tls => {
                "the TLS handshake failed: check tls.enable, the CA bundle and the server name"
            }
            Self::Auth => "the credentials were refused: check the user, the password or the key",
            Self::Permission => "the identity may not run the check: check the ACL or the policy",
            Self::Other => "the check failed",
            Self::NotUsed => "nothing uses the connection",
        }
    }

    /// The word of the class in a log line (`error=`).
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Timeout => "timeout",
            Self::Dns => "dns",
            Self::Tls => "tls",
            Self::Auth => "auth",
            Self::Permission => "permission",
            Self::Other => "other",
            Self::NotUsed => "not_used",
        }
    }

    /// `connectcheck.WaitCures`: the classes of a store that is not routeable yet (the rule of `startup: skip`).
    #[must_use]
    pub const fn cured_by_waiting(self) -> bool {
        matches!(
            self,
            Self::Refused | Self::Dns | Self::Timeout | Self::NotUsed
        )
    }

    /// `connectcheck.WaitCuresGated`: every class but a refused login, a failed TLS verification and a refused
    /// command (the rule of `startup: wait`).
    #[must_use]
    pub const fn cured_by_waiting_gated(self) -> bool {
        !matches!(self, Self::Auth | Self::Tls | Self::Permission)
    }
}
