//! The executor and synchronisation primitives of the relay, on `std` alone.
//!
//! A [`Runtime`] owns every thread. Every task has an owner: dropping its [`JoinHandle`] aborts it, and no task can be
//! detached. Nothing here is global, so code that spawns is handed a [`Handle`].

mod executor;
mod future;
mod std_compat;
mod task;

pub use executor::{block_on, Config, Handle, Runtime, ShutdownReport, StartError};
pub use future::{yield_now, BoxFuture};
pub use task::{AbortHandle, JoinError, JoinHandle, TaskId};
