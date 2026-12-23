//! A value swapped whole, in the place of `arc_swap::ArcSwap`. A reader clones the `Arc` under a lock that is held
//! only for that clone, never across a wait.

use std::sync::{Arc, PoisonError, RwLock};

/// An `Arc` that can be replaced while others read it.
#[derive(Debug, Default)]
pub struct Swap<T>(RwLock<Arc<T>>);

impl<T> Swap<T> {
    /// Hold `value`.
    #[must_use]
    pub fn new(value: Arc<T>) -> Self {
        Self(RwLock::new(value))
    }

    /// Hold `value` in a new `Arc`.
    #[must_use]
    pub fn from_pointee(value: T) -> Self {
        Self::new(Arc::new(value))
    }

    /// The value of this moment. A later [`Swap::store`] does not change it.
    #[must_use]
    pub fn load(&self) -> Arc<T> {
        Arc::clone(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replace the value.
    pub fn store(&self, value: Arc<T>) {
        // the old value is dropped after the lock is gone
        drop(self.swap(value));
    }

    /// Replace the value and give back the old one.
    pub fn swap(&self, value: Arc<T>) -> Arc<T> {
        std::mem::replace(
            &mut *self.0.write().unwrap_or_else(PoisonError::into_inner),
            value,
        )
    }

    /// Replace the value only if it is still `current`, the same `Arc`. Gives back the value found.
    pub fn compare_and_swap(&self, current: &Arc<T>, new: Arc<T>) -> Arc<T> {
        let mut held = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let found = Arc::clone(&held);
        let old = Arc::ptr_eq(&found, current).then(|| std::mem::replace(&mut *held, new));
        drop(held);
        drop(old);
        found
    }

    /// Replace the value with `next` of the old one, with no other write in between. Gives back the old value. `next`
    /// runs under the write lock: it must be short and must not read this value.
    pub fn rcu(&self, next: impl FnOnce(&T) -> T) -> Arc<T> {
        let mut held = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let new = Arc::new(next(&held));
        let old = std::mem::replace(&mut *held, new);
        drop(held);
        old
    }
}
