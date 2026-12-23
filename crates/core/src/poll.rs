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
