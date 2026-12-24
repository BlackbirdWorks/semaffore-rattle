//! The latest value, for any number of readers that wait for the next one.
//!
//! A read is an `Arc` of the value as it was, so no lock is held while it is looked at.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::std_compat::lock;
use crate::waiters::{wake_all, Waiters};

/// Every sender is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecvError;

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the sender was dropped")
    }
}

impl std::error::Error for RecvError {}

/// No receiver is left. The value comes back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendError(..)")
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no receiver is left")
    }
}

impl<T> std::error::Error for SendError<T> {}

struct State<T> {
    value: Arc<T>,
    version: u64,
    senders: usize,
    receivers: usize,
    /// Receivers that wait for a change.
    changes: Waiters,
    /// Senders that wait for the receivers to go.
    closing: Waiters,
}

impl<T> State<T> {
    fn replace(&mut self, value: T) -> (Arc<T>, Vec<Waker>) {
        self.version = self.version.wrapping_add(1);
        let old = std::mem::replace(&mut self.value, Arc::new(value));
        (old, self.changes.drain())
    }
}

type Shared<T> = Arc<Mutex<State<T>>>;

/// A channel that starts with `value`, which counts as seen.
#[must_use]
pub fn channel<T>(value: T) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Mutex::new(State {
        value: Arc::new(value),
        version: 0,
        senders: 1,
        receivers: 1,
        changes: Waiters::new(),
        closing: Waiters::new(),
    }));
    (
        Sender {
            shared: Arc::clone(&shared),
        },
        Receiver { shared, seen: 0 },
    )
}

/// Replaces the value. Clone it for more senders.
pub struct Sender<T> {
    shared: Shared<T>,
}

impl<T> Sender<T> {
    /// Replaces the value and wakes the receivers.
    ///
    /// # Errors
    ///
    /// [`SendError`] if no receiver is left; the value stays as it was.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let (old, woken) = {
            let mut state = lock(&self.shared);
            if state.receivers == 0 {
                return Err(SendError(value));
            }
            state.replace(value)
        };
        wake_all(woken);
        drop(old);
        Ok(())
    }

    /// Replaces the value, with or without receivers, and returns the old one.
    #[allow(clippy::must_use_candidate, reason = "the replacing is what is wanted")]
    pub fn send_replace(&self, value: T) -> Arc<T> {
        let (old, woken) = lock(&self.shared).replace(value);
        wake_all(woken);
        old
    }

    /// Replaces the value by what `next` makes of it, in one step. `next` runs under the lock of the channel, so it
    /// must not use this channel.
    pub fn send_modify(&self, next: impl FnOnce(&T) -> T) {
        let (old, woken) = {
            let mut state = lock(&self.shared);
            let value = next(&state.value);
            state.replace(value)
        };
        wake_all(woken);
        drop(old);
    }

    /// The value now.
    #[must_use]
    pub fn borrow(&self) -> Arc<T> {
        Arc::clone(&lock(&self.shared).value)
    }

    /// Whether both feed the same channel.
    #[must_use]
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// A new receiver, for which the value now counts as seen.
    #[must_use]
    pub fn subscribe(&self) -> Receiver<T> {
        let mut state = lock(&self.shared);
        state.receivers = state.receivers.saturating_add(1);
        Receiver {
            shared: Arc::clone(&self.shared),
            seen: state.version,
        }
    }

    /// Receivers that exist.
    #[must_use]
    pub fn receiver_count(&self) -> usize {
        lock(&self.shared).receivers
    }

    /// Waits until every receiver is gone.
    pub async fn closed(&self) {
        Closed {
            shared: &self.shared,
            key: None,
        }
        .await;
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        {
            let mut state = lock(&self.shared);
            state.senders = state.senders.saturating_add(1);
        }
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let woken = {
            let mut state = lock(&self.shared);
            state.senders = state.senders.saturating_sub(1);
            if state.senders == 0 {
                state.changes.drain()
            } else {
                Vec::new()
            }
        };
        wake_all(woken);
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

struct Closed<'a, T> {
    shared: &'a Shared<T>,
    key: Option<u64>,
}

impl<T> Future for Closed<'_, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = lock(this.shared);
        if state.receivers == 0 {
            return Poll::Ready(());
        }
        state.closing.register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl<T> Drop for Closed<'_, T> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            lock(self.shared).closing.remove(key);
        }
    }
}

/// Reads the value and waits for the next. A clone keeps its own mark of what it has seen.
pub struct Receiver<T> {
    shared: Shared<T>,
    seen: u64,
}

impl<T> Receiver<T> {
    /// The value now, without marking it seen.
    #[must_use]
    pub fn borrow(&self) -> Arc<T> {
        Arc::clone(&lock(&self.shared).value)
    }

    /// The value now, marked seen.
    pub fn borrow_and_update(&mut self) -> Arc<T> {
        let state = lock(&self.shared);
        self.seen = state.version;
        Arc::clone(&state.value)
    }

    /// Marks the value now as seen.
    pub fn mark_unchanged(&mut self) {
        self.seen = lock(&self.shared).version;
    }

    /// Whether both read the same channel.
    #[must_use]
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// Whether there is a value that was not seen.
    ///
    /// # Errors
    ///
    /// [`RecvError`] if every sender is gone.
    pub fn has_changed(&self) -> Result<bool, RecvError> {
        let state = lock(&self.shared);
        if state.senders == 0 {
            return Err(RecvError);
        }
        Ok(state.version != self.seen)
    }

    /// Waits for a value that was not seen, and marks it seen.
    ///
    /// # Errors
    ///
    /// [`RecvError`] if every sender is gone and the last value was seen.
    pub async fn changed(&mut self) -> Result<(), RecvError> {
        Changed {
            receiver: self,
            key: None,
        }
        .await
    }

    /// The first value, the current one included, for which `wanted` holds. It is marked seen.
    ///
    /// # Errors
    ///
    /// [`RecvError`] if every sender is gone and the last value is not wanted.
    pub async fn wait_for(
        &mut self,
        mut wanted: impl FnMut(&T) -> bool,
    ) -> Result<Arc<T>, RecvError> {
        loop {
            let value = self.borrow_and_update();
            if wanted(&value) {
                return Ok(value);
            }
            self.changed().await?;
        }
    }
}

impl Receiver<bool> {
    /// Waits until the value is `true`, the current one included. It is marked seen.
    ///
    /// Apart from [`Receiver::wait_for`], whose future holds its predicate: Rattle refuses another crate that awaits
    /// such a future (a compiler bug).
    ///
    /// # Errors
    ///
    /// [`RecvError`] if every sender is gone and the last value is `false`.
    pub async fn wait_true(&mut self) -> Result<(), RecvError> {
        while !*self.borrow_and_update() {
            self.changed().await?;
        }
        Ok(())
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        {
            let mut state = lock(&self.shared);
            state.receivers = state.receivers.saturating_add(1);
        }
        Self {
            shared: Arc::clone(&self.shared),
            seen: self.seen,
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let woken = {
            let mut state = lock(&self.shared);
            state.receivers = state.receivers.saturating_sub(1);
            if state.receivers == 0 {
                state.closing.drain()
            } else {
                Vec::new()
            }
        };
        wake_all(woken);
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

struct Changed<'a, T> {
    receiver: &'a mut Receiver<T>,
    key: Option<u64>,
}

impl<T> Future for Changed<'_, T> {
    type Output = Result<(), RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let receiver = &mut *this.receiver;
        let mut state = lock(&receiver.shared);
        if state.version != receiver.seen {
            receiver.seen = state.version;
            return Poll::Ready(Ok(()));
        }
        if state.senders == 0 {
            return Poll::Ready(Err(RecvError));
        }
        state.changes.register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl<T> Drop for Changed<'_, T> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            lock(&self.receiver.shared).changes.remove(key);
        }
    }
}
