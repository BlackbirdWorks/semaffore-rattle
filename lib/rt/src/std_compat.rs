//! The only calls whose spelling differs between Rust's std and Rattle's.
//!
//! Rust's locks return a `Result` because of poisoning and its `join` returns one because of unwinding. Rattle aborts
//! on a panic, so it has neither: only the bodies here change there.

use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn wait<'a, T>(condvar: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    condvar.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn join(thread: JoinHandle<()>) {
    // an error is a panic of the thread, which the hook has already reported
    drop(thread.join());
}
