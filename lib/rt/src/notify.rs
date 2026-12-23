//! Telling waiting tasks that something happened, with the permit semantics of tokio's `Notify`.

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};

use crate::std_compat::lock;
use crate::waiters::{wake_all, Waiters};

#[derive(Default)]
struct State {
    /// A `notify_one` that found nobody waiting.
    permit: bool,
    /// How many times `notify_waiters` was called.
    round: u64,
    waiters: Waiters,
    /// Waiters that `notify_one` chose and that have not seen it.
    chosen: BTreeSet<u64>,
}

impl State {
    fn pass_one(&mut self) -> Option<Waker> {
        if let Some((key, waker)) = self.waiters.pop() {
            self.chosen.insert(key);
            Some(waker)
        } else {
            self.permit = true;
            None
        }
    }
}

/// Wakes tasks without carrying a value.
#[derive(Default)]
pub struct Notify {
    state: Mutex<State>,
}

impl Notify {
    /// With no permit stored.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: Mutex::new(State {
                permit: false,
                round: 0,
                waiters: Waiters::new(),
                chosen: BTreeSet::new(),
            }),
        }
    }

    /// Wakes the longest waiting task, or else lets the next wait end at once. One such permit is stored at most.
    pub fn notify_one(&self) {
        let waker = lock(&self.state).pass_one();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Ends every [`Notified`] that exists now, polled or not. Nothing is stored for later ones.
    pub fn notify_waiters(&self) {
        let woken = {
            let mut state = lock(&self.state);
            state.round = state.round.wrapping_add(1);
            state.waiters.drain()
        };
        wake_all(woken);
    }

    /// Waits for a notice.
    pub fn notified(&self) -> Notified<'_> {
        Notified {
            notify: self,
            round: lock(&self.state).round,
            key: None,
        }
    }
}

impl fmt::Debug for Notify {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Notify").finish_non_exhaustive()
    }
}

/// The wait of [`Notify::notified`].
#[must_use = "a wait does nothing until awaited"]
pub struct Notified<'a> {
    notify: &'a Notify,
    round: u64,
    key: Option<u64>,
}

impl Future for Notified<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = lock(&this.notify.state);
        if let Some(key) = this.key {
            if state.chosen.remove(&key) {
                this.key = None;
                return Poll::Ready(());
            }
        }
        if state.round != this.round {
            return Poll::Ready(());
        }
        if this.key.is_none() && state.permit {
            state.permit = false;
            return Poll::Ready(());
        }
        state.waiters.register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl Drop for Notified<'_> {
    fn drop(&mut self) {
        let Some(key) = self.key else {
            return;
        };
        let waker = {
            let mut state = lock(&self.notify.state);
            if state.chosen.remove(&key) {
                // the notice was for one task: pass it on
                state.pass_one()
            } else {
                state.waiters.remove(key);
                None
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}
