//! Signals as a future. A subscription is made in `main` before the runtime starts its threads, as Rattle requires,
//! and attached to the runtime afterwards.

use std::fmt;
use std::io::{self, ErrorKind};

pub use sr_sys::Signal;

use crate::executor::Handle;
use crate::reactor::{Direction, Registered};

/// Signals that the process holds for us. Until it is made they have their usual effect.
pub struct Subscription(sr_sys::Signals);

// Written out: Rattle's signal type has no `Debug` to forward to.
impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription").finish_non_exhaustive()
    }
}

impl Subscription {
    /// # Errors
    ///
    /// The process has a subscription already, or the system refused; Rattle refuses once a thread has started.
    pub fn new(signals: &[Signal]) -> io::Result<Self> {
        sr_sys::Signals::new(signals).map(Self)
    }
}

/// A subscription that can be waited on.
pub struct Signals {
    io: Registered<sr_sys::Signals>,
}

impl Signals {
    /// # Errors
    ///
    /// The runtime has stopped.
    pub fn new(handle: &Handle, subscription: Subscription) -> io::Result<Self> {
        Ok(Self {
            io: Registered::new(handle.reactor(), subscription.0)?,
        })
    }

    /// The next signal. One that is sent again before it is taken may come once.
    ///
    /// # Errors
    ///
    /// The read failed, or the runtime has stopped.
    pub async fn recv(&self) -> io::Result<Signal> {
        loop {
            let tick = self.io.ready(Direction::Read).await?;
            let next = match self.io.get().try_next() {
                Ok(next) => next.ok_or(ErrorKind::WouldBlock.into()),
                Err(error) => Err(error),
            };
            if let Some(result) = self.io.settle(Direction::Read, tick, next) {
                return result;
            }
        }
    }
}

impl fmt::Debug for Signals {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Signals").finish_non_exhaustive()
    }
}
