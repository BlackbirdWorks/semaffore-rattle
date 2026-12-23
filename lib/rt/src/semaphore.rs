//! A fair counting semaphore. The async mutex, the channel capacity and the blocking queue are built on it.

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::std_compat::lock;
use crate::waiters::{wake_all, Waiters};

/// The semaphore was closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcquireError;

impl fmt::Display for AcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the semaphore is closed")
    }
}

impl std::error::Error for AcquireError {}

/// Why no permit could be taken at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TryAcquireError {
    /// Every permit is held, or waiters are ahead.
    NoPermits,
    /// The semaphore was closed.
    Closed,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoPermits => "no permit is free",
            Self::Closed => "the semaphore is closed",
        })
    }
}

impl std::error::Error for TryAcquireError {}

#[derive(Default)]
struct State {
    /// Free permits. It is zero while anyone waits.
    permits: usize,
    closed: bool,
    waiters: Waiters,
    /// Waiters that were handed a permit and have not come for it.
    granted: BTreeSet<u64>,
}

impl State {
    fn grant(&mut self) -> Vec<Waker> {
        let mut woken = Vec::new();
        while self.permits > 0 {
            let Some((key, waker)) = self.waiters.pop() else {
                break;
            };
            self.permits = self.permits.saturating_sub(1);
            self.granted.insert(key);
            woken.push(waker);
        }
        woken
    }
}

/// Counts permits and hands them to waiters in the order they asked.
#[derive(Default)]
pub struct Semaphore {
    state: Mutex<State>,
}

impl Semaphore {
    /// A semaphore with `permits` free permits.
    #[must_use]
    pub const fn new(permits: usize) -> Self {
        Self {
            state: Mutex::new(State {
                permits,
                closed: false,
                waiters: Waiters::new(),
                granted: BTreeSet::new(),
            }),
        }
    }

    /// Waits for a permit that is given back when the guard is dropped.
    ///
    /// # Errors
    ///
    /// [`AcquireError`] if the semaphore is closed.
    pub async fn acquire(&self) -> Result<Permit<'_>, AcquireError> {
        Acquire::new(self).await?;
        Ok(Permit {
            semaphore: Some(self),
        })
    }

    /// As [`Self::acquire`], with a guard that owns the semaphore.
    ///
    /// # Errors
    ///
    /// [`AcquireError`] if the semaphore is closed.
    pub async fn acquire_owned(self: Arc<Self>) -> Result<OwnedPermit, AcquireError> {
        Acquire::new(&self).await?;
        Ok(OwnedPermit {
            semaphore: Some(self),
        })
    }

    /// Takes a permit if one is free now.
    ///
    /// # Errors
    ///
    /// [`TryAcquireError`] if none is free or the semaphore is closed.
    pub fn try_acquire_owned(self: Arc<Self>) -> Result<OwnedPermit, TryAcquireError> {
        self.try_take()?;
        Ok(OwnedPermit {
            semaphore: Some(self),
        })
    }

    /// As [`Self::try_acquire_owned`], with a guard that borrows the semaphore.
    ///
    /// # Errors
    ///
    /// [`TryAcquireError`] if none is free or the semaphore is closed.
    pub fn try_acquire(&self) -> Result<Permit<'_>, TryAcquireError> {
        self.try_take()?;
        Ok(Permit {
            semaphore: Some(self),
        })
    }

    fn try_take(&self) -> Result<(), TryAcquireError> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(TryAcquireError::Closed);
        }
        state.permits = state
            .permits
            .checked_sub(1)
            .ok_or(TryAcquireError::NoPermits)?;
        Ok(())
    }

    /// Adds free permits and wakes the waiters they serve.
    pub fn add_permits(&self, count: usize) {
        let woken = {
            let mut state = lock(&self.state);
            state.permits = state.permits.saturating_add(count);
            state.grant()
        };
        wake_all(woken);
    }

    /// Permits that are free now.
    #[must_use]
    pub fn available_permits(&self) -> usize {
        lock(&self.state).permits
    }

    /// Fails every waiter and every later call. A permit already handed over stays good.
    pub fn close(&self) {
        let woken = {
            let mut state = lock(&self.state);
            state.closed = true;
            state.waiters.drain()
        };
        wake_all(woken);
    }

    /// Whether [`Self::close`] was called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }
}

impl fmt::Debug for Semaphore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = lock(&self.state);
        f.debug_struct("Semaphore")
            .field("permits", &state.permits)
            .field("waiting", &state.waiters.len())
            .finish_non_exhaustive()
    }
}

struct Acquire<'a> {
    semaphore: &'a Semaphore,
    key: Option<u64>,
}

impl<'a> Acquire<'a> {
    const fn new(semaphore: &'a Semaphore) -> Self {
        Self {
            semaphore,
            key: None,
        }
    }
}

impl Future for Acquire<'_> {
    type Output = Result<(), AcquireError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut state = lock(&this.semaphore.state);
        if let Some(key) = this.key {
            if state.granted.remove(&key) {
                this.key = None;
                return Poll::Ready(Ok(()));
            }
        }
        if state.closed {
            return Poll::Ready(Err(AcquireError));
        }
        if this.key.is_none() && state.permits > 0 {
            state.permits = state.permits.saturating_sub(1);
            return Poll::Ready(Ok(()));
        }
        state.waiters.register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl Drop for Acquire<'_> {
    fn drop(&mut self) {
        let Some(key) = self.key else {
            return;
        };
        let woken = {
            let mut state = lock(&self.semaphore.state);
            if state.granted.remove(&key) {
                state.permits = state.permits.saturating_add(1);
                state.grant()
            } else {
                state.waiters.remove(key);
                Vec::new()
            }
        };
        wake_all(woken);
    }
}

/// A permit that goes back when dropped.
#[derive(Debug)]
#[must_use = "dropping the permit gives it back"]
pub struct Permit<'a> {
    semaphore: Option<&'a Semaphore>,
}

impl Permit<'_> {
    /// Keeps the permit out of the semaphore for good.
    pub fn forget(mut self) {
        self.semaphore = None;
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if let Some(semaphore) = self.semaphore {
            semaphore.add_permits(1);
        }
    }
}

/// A permit that owns its semaphore and goes back when dropped.
#[derive(Debug)]
#[must_use = "dropping the permit gives it back"]
pub struct OwnedPermit {
    semaphore: Option<Arc<Semaphore>>,
}

impl OwnedPermit {
    /// Keeps the permit out of the semaphore for good.
    pub fn forget(mut self) {
        self.semaphore = None;
    }
}

impl Drop for OwnedPermit {
    fn drop(&mut self) {
        if let Some(semaphore) = &self.semaphore {
            semaphore.add_permits(1);
        }
    }
}
