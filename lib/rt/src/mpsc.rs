//! A bounded channel with many senders and one receiver. A sender waits while it is full.

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::semaphore::{Semaphore, TryAcquireError};
use crate::std_compat::lock;

/// The channel is closed. The value comes back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendError(..)")
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the channel is closed")
    }
}

impl<T> std::error::Error for SendError<T> {}

/// Why a value could not be sent at once. It comes back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// No place is free.
    Full(T),
    /// The channel is closed.
    Closed(T),
}

impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full(_) => "Full(..)",
            Self::Closed(_) => "Closed(..)",
        })
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full(_) => "the channel is full",
            Self::Closed(_) => "the channel is closed",
        })
    }
}

impl<T> std::error::Error for TrySendError<T> {}

struct State<T> {
    queue: VecDeque<T>,
    senders: usize,
    closed: bool,
    receiver: Option<Waker>,
}

struct Chan<T> {
    places: Semaphore,
    state: Mutex<State<T>>,
}

impl<T> Chan<T> {
    /// Queues a value for which a place was taken.
    fn push(&self, value: T) -> Result<(), T> {
        let waker = {
            let mut state = lock(&self.state);
            if state.closed {
                return Err(value);
            }
            state.queue.push_back(value);
            state.receiver.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    fn close(&self) {
        lock(&self.state).closed = true;
        self.places.close();
    }
}

/// A channel that holds `capacity` values, at least one.
#[must_use]
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let chan = Arc::new(Chan {
        places: Semaphore::new(capacity.max(1)),
        state: Mutex::new(State {
            queue: VecDeque::new(),
            senders: 1,
            closed: false,
            receiver: None,
        }),
    });
    (
        Sender {
            chan: Arc::clone(&chan),
        },
        Receiver { chan },
    )
}

/// Sends values. Clone it for more senders.
pub struct Sender<T> {
    chan: Arc<Chan<T>>,
}

impl<T> Sender<T> {
    /// Waits for a place, behind the senders that wait already, and queues the value. Dropping the wait drops the
    /// value and gives up the place.
    ///
    /// # Errors
    ///
    /// [`SendError`] if the channel is closed.
    pub async fn send(&self, value: T) -> Result<(), SendError<T>> {
        match self.chan.places.acquire().await {
            Ok(place) => {
                place.forget();
                self.chan.push(value).map_err(SendError)
            }
            Err(_) => Err(SendError(value)),
        }
    }

    /// Queues the value if a place is free now.
    ///
    /// # Errors
    ///
    /// [`TrySendError`] if the channel is full or closed.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        match self.chan.places.try_acquire() {
            Ok(place) => {
                place.forget();
                self.chan.push(value).map_err(TrySendError::Closed)
            }
            Err(TryAcquireError::NoPermits) => Err(TrySendError::Full(value)),
            Err(TryAcquireError::Closed) => Err(TrySendError::Closed(value)),
        }
    }

    /// Whether the receiver closed the channel or is gone.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        lock(&self.chan.state).closed
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        {
            let mut state = lock(&self.chan.state);
            state.senders = state.senders.saturating_add(1);
        }
        Self {
            chan: Arc::clone(&self.chan),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let waker = {
            let mut state = lock(&self.chan.state);
            state.senders = state.senders.saturating_sub(1);
            if state.senders == 0 {
                state.receiver.take()
            } else {
                None
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

/// Receives the values, in the order they were queued.
pub struct Receiver<T> {
    chan: Arc<Chan<T>>,
}

impl<T> Receiver<T> {
    /// The next value. `None` once nothing is queued and no more can come. Dropping the wait loses nothing.
    pub async fn recv(&mut self) -> Option<T> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut state = lock(&self.chan.state);
        if let Some(value) = state.queue.pop_front() {
            drop(state);
            self.chan.places.add_permits(1);
            return Poll::Ready(Some(value));
        }
        if state.senders == 0 || state.closed {
            return Poll::Ready(None);
        }
        state.receiver = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Refuses new values. Those queued can still be received.
    pub fn close(&mut self) {
        self.chan.close();
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.chan.close();
        let (queue, waker) = {
            let mut state = lock(&self.chan.state);
            (std::mem::take(&mut state.queue), state.receiver.take())
        };
        drop((queue, waker));
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}
