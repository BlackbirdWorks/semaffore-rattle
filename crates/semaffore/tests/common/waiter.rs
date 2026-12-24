//! A waiter that the row lets go, and the bound of a wait on the runtime.

#![allow(dead_code, clippy::unwrap_used)]

use std::future::Future;
use std::time::Duration;

use sr_core::poll::Waiter;
use sr_core::source::BoxFuture;
use sr_rt::{Semaphore, ThreadTimer};

/// Wait for `future`, at most `bound`: a guard against a hang, never a pause.
pub async fn within_bound<F: Future>(bound: Duration, future: F) -> Option<F::Output> {
    let timer = ThreadTimer::new().unwrap();
    sr_rt::timeout(&timer, bound, future).await.ok()
}

/// A waiter that resolves only when the row lets it: `tick` lets one wait resolve.
pub struct ManualWaiter(Semaphore);

impl ManualWaiter {
    #[must_use]
    pub fn new() -> Self {
        Self(Semaphore::new(0))
    }

    pub fn tick(&self) {
        self.0.add_permits(1);
    }
}

impl Waiter for ManualWaiter {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Ok(permit) = self.0.acquire().await {
                permit.forget();
            }
        })
    }
}
