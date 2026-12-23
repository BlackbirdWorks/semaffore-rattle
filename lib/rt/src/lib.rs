//! The executor, reactor and synchronisation primitives of the relay, on `std` and `sr-sys`.
//!
//! A [`Runtime`] owns every thread. Every task has an owner: dropping its [`JoinHandle`] aborts it, and no task can be
//! detached. Nothing here is global, so code that spawns is handed a [`Handle`].

mod blocking;
mod executor;
pub mod fs;
mod future;
mod join_set;
pub mod mpsc;
mod mutex;
pub mod net;
mod notify;
pub mod oneshot;
mod reactor;
mod semaphore;
pub mod signal;
mod std_compat;
mod task;
mod time;
mod waiters;
pub mod watch;

pub use executor::{block_on, Config, Handle, Runtime, ShutdownReport, StartError};
pub use future::{join2, join_all, race2, race3, yield_now, BoxFuture, Race2, Race3};
pub use join_set::JoinSet;
pub use mutex::{Mutex, MutexGuard, TryLockError};
pub use notify::{Notified, Notify};
pub use semaphore::{AcquireError, OwnedPermit, Permit, Semaphore, TryAcquireError};
pub use task::{AbortHandle, JoinError, JoinHandle, TaskId};
pub use time::{sleep, timeout, timeout_at, Elapsed, ManualTimer, ThreadTimer, Timer};
