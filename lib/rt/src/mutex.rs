//! A lock that may be held across an `await`, served first come first.

use std::fmt;
use std::ops::{Deref, DerefMut};

use crate::semaphore::{Permit, Semaphore};
use crate::std_compat::lock;

/// The lock is held, or others wait for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TryLockError;

impl fmt::Display for TryLockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the lock is held")
    }
}

impl std::error::Error for TryLockError {}

/// A value that one task at a time may use.
pub struct Mutex<T> {
    turn: Semaphore,
    /// The value while nobody holds the lock: the holder takes it out, so that the guard is `Send` without `unsafe`.
    value: std::sync::Mutex<Option<T>>,
}

impl<T> Mutex<T> {
    /// An unlocked mutex.
    #[must_use]
    pub const fn new(value: T) -> Self {
        Self {
            turn: Semaphore::new(1),
            value: std::sync::Mutex::new(Some(value)),
        }
    }

    /// Waits for the lock, behind those that asked before.
    pub async fn lock(&self) -> MutexGuard<'_, T> {
        match self.turn.acquire().await {
            Ok(permit) => self.guard(permit),
            // the semaphore is private and never closed
            Err(_) => std::future::pending().await,
        }
    }

    /// Takes the lock if it is free.
    ///
    /// # Errors
    ///
    /// [`TryLockError`] if it is not.
    pub fn try_lock(&self) -> Result<MutexGuard<'_, T>, TryLockError> {
        match self.turn.try_acquire() {
            Ok(permit) => Ok(self.guard(permit)),
            Err(_) => Err(TryLockError),
        }
    }

    fn guard<'a>(&'a self, permit: Permit<'a>) -> MutexGuard<'a, T> {
        MutexGuard {
            mutex: self,
            value: lock(&self.value).take(),
            _permit: permit,
        }
    }
}

impl<T> fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Mutex").finish_non_exhaustive()
    }
}

/// The lock, held until dropped.
#[must_use = "dropping the guard unlocks"]
pub struct MutexGuard<'a, T> {
    mutex: &'a Mutex<T>,
    /// Empty only inside `drop`.
    value: Option<T>,
    /// Given back after `drop` has put the value back.
    _permit: Permit<'a>,
}

impl<T> Deref for MutexGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        match &self.value {
            Some(value) => value,
            None => std::process::abort(),
        }
    }
}

impl<T> DerefMut for MutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        match &mut self.value {
            Some(value) => value,
            None => std::process::abort(),
        }
    }
}

impl<T> Drop for MutexGuard<'_, T> {
    fn drop(&mut self) {
        *lock(&self.mutex.value) = self.value.take();
    }
}

impl<T: fmt::Debug> fmt::Debug for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}
