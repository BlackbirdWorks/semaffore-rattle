//! A value that is made once, by whoever needs it first.

use std::fmt;
use std::future::Future;
use std::sync::OnceLock;

use crate::mutex::Mutex;

/// Holds one value, set at most once. One initialiser runs at a time; if it fails or is dropped, the next one runs.
pub struct OnceCell<T> {
    value: OnceLock<T>,
    turn: Mutex<()>,
}

impl<T> OnceCell<T> {
    /// An empty cell.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            value: OnceLock::new(),
            turn: Mutex::new(()),
        }
    }

    /// The value, if it was made.
    #[must_use]
    pub fn get(&self) -> Option<&T> {
        self.value.get()
    }

    /// Sets the value of an empty cell. It does not wait for an initialiser that runs; the first value stays.
    ///
    /// # Errors
    ///
    /// The value back if the cell has one.
    pub fn set(&self, value: T) -> Result<(), T> {
        self.value.set(value)
    }

    /// The value, made by `init` if there is none.
    pub async fn get_or_init<F: Future<Output = T>>(&self, init: impl FnOnce() -> F) -> &T {
        if let Some(value) = self.value.get() {
            return value;
        }
        let _turn = self.turn.lock().await;
        if let Some(value) = self.value.get() {
            return value;
        }
        let made = init().await;
        self.value.get_or_init(|| made)
    }

    /// As [`OnceCell::get_or_init`], for an initialiser that may fail.
    ///
    /// # Errors
    ///
    /// The error of `init`; the cell stays empty.
    pub async fn get_or_try_init<E, F: Future<Output = Result<T, E>>>(
        &self,
        init: impl FnOnce() -> F,
    ) -> Result<&T, E> {
        if let Some(value) = self.value.get() {
            return Ok(value);
        }
        let _turn = self.turn.lock().await;
        if let Some(value) = self.value.get() {
            return Ok(value);
        }
        let made = init().await?;
        Ok(self.value.get_or_init(|| made))
    }
}

impl<T> Default for OnceCell<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: fmt::Debug> fmt::Debug for OnceCell<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("OnceCell").field(&self.value.get()).finish()
    }
}
