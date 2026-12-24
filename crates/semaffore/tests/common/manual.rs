//! Clocks and waits that a row drives by hand.
// TODO(sr-testhelpers): move
#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sr_core::poll::Waiter;
use sr_core::refresh::Places;
use sr_core::segments::Ticker;
use sr_core::source::BoxFuture;
use sr_rt::Semaphore;

/// A waiter that resolves only when the row lets it: `tick` lets one wait resolve.
pub struct ManualWaiter {
    permits: Semaphore,
    waits: AtomicU64,
}

impl ManualWaiter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            permits: Semaphore::new(0),
            waits: AtomicU64::new(0),
        })
    }

    pub fn tick(&self) {
        self.permits.add_permits(1);
    }

    /// How many waits were asked for.
    pub fn waits(&self) -> u64 {
        self.waits.load(Ordering::SeqCst)
    }
}

impl Waiter for ManualWaiter {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        self.waits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if let Ok(permit) = self.permits.acquire().await {
                permit.forget();
            }
        })
    }
}

/// A clock of the segment caches that the row moves.
#[derive(Default)]
pub struct ManualTicker(Mutex<Duration>);

impl ManualTicker {
    pub fn advance(&self, by: Duration) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) += by;
    }
}

impl Ticker for ManualTicker {
    fn elapsed(&self) -> Duration {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Let the other tasks run until `ready` holds, at most [`super::common::BOUND`].
pub async fn became(mut ready: impl FnMut() -> bool) -> bool {
    let began = Instant::now();
    while !ready() {
        if began.elapsed() >= super::common::BOUND {
            return false;
        }
        sr_rt::yield_now().await;
    }
    true
}

/// The places, among the first 64, with a pass that a call asked for and no loop has begun.
pub fn asked_places(places: &Places) -> Vec<usize> {
    (0..64)
        .filter(|place| places.get(*place).is_some_and(|gate| gate.is_asked()))
        .collect()
}

/// A pass of `place` begins and ends without a failure.
pub fn pass_place(places: &Places, place: usize) {
    if let Some(refresher) = places.get(place) {
        refresher.begin();
        refresher.end(true);
    }
}
