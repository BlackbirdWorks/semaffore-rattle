//! A point that a number of tasks reach before any goes on.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use crate::std_compat::lock;
use crate::waiters::{wake_all, Waiters};

/// What a wait at a [`Barrier`] returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BarrierWaitResult(bool);

impl BarrierWaitResult {
    /// True for one waiter of each round, the last to arrive.
    #[must_use]
    pub const fn is_leader(&self) -> bool {
        self.0
    }
}

struct State {
    arrived: usize,
    round: u64,
    waiting: Waiters,
}

/// Releases its waiters once there are as many as it was made for, and starts over.
///
/// As tokio's, a wait that is dropped after its first poll still counts as arrived.
pub struct Barrier {
    size: usize,
    state: Mutex<State>,
}

impl Barrier {
    /// A barrier for `size` waiters; none counts as one.
    #[must_use]
    pub const fn new(size: usize) -> Self {
        Self {
            size,
            state: Mutex::new(State {
                arrived: 0,
                round: 0,
                waiting: Waiters::new(),
            }),
        }
    }

    /// Arrives, and waits for the rest of the round.
    pub async fn wait(&self) -> BarrierWaitResult {
        Wait {
            barrier: self,
            round: None,
            key: None,
        }
        .await
    }
}

impl fmt::Debug for Barrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Barrier")
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

struct Wait<'a> {
    barrier: &'a Barrier,
    /// The round it arrived in.
    round: Option<u64>,
    key: Option<u64>,
}

impl Future for Wait<'_> {
    type Output = BarrierWaitResult;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<BarrierWaitResult> {
        let this = self.get_mut();
        let mut state = lock(&this.barrier.state);
        match this.round {
            Some(round) if round != state.round => return Poll::Ready(BarrierWaitResult(false)),
            Some(_) => {}
            None => {
                state.arrived = state.arrived.saturating_add(1);
                if state.arrived >= this.barrier.size {
                    state.arrived = 0;
                    state.round = state.round.wrapping_add(1);
                    let woken = state.waiting.drain();
                    drop(state);
                    wake_all(woken);
                    return Poll::Ready(BarrierWaitResult(true));
                }
                this.round = Some(state.round);
            }
        }
        state.waiting.register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            lock(&self.barrier.state).waiting.remove(key);
        }
    }
}
