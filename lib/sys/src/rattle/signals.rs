use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::signal;
use std::time::Duration;

use super::Poller;
use crate::Signal;

fn theirs(signal: Signal) -> signal::Signal {
    match signal {
        Signal::Hangup => signal::Signal::Hangup,
        Signal::Interrupt => signal::Signal::Interrupt,
        Signal::Terminate => signal::Signal::Terminate,
    }
}

/// `std::signal`'s subscription, whose `wait` blocks. A probe asks first whether it would.
pub struct Signals {
    subscription: signal::Signals,
    probe: Poller,
}

impl Signals {
    /// Rattle refuses it once a thread has been started.
    pub fn new(signals: &[Signal]) -> io::Result<Self> {
        let wanted: Vec<signal::Signal> = signals.iter().map(|&signal| theirs(signal)).collect();
        let subscription = signal::Signals::new(&wanted)?;
        let probe = Poller::new()?;
        probe.add_probe(subscription.as_raw_fd())?;
        Ok(Self {
            subscription,
            probe,
        })
    }

    pub fn try_next(&self) -> io::Result<Option<Signal>> {
        let mut events = Vec::new();
        self.probe.wait(&mut events, Some(Duration::ZERO))?;
        if events.is_empty() {
            return Ok(None);
        }
        Ok(match self.subscription.wait()? {
            signal::Signal::Hangup => Some(Signal::Hangup),
            signal::Signal::Interrupt => Some(Signal::Interrupt),
            signal::Signal::Terminate => Some(Signal::Terminate),
            _ => None,
        })
    }
}

impl std::fmt::Debug for Signals {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Signals")
    }
}

impl AsRawFd for Signals {
    fn as_raw_fd(&self) -> RawFd {
        self.subscription.as_raw_fd()
    }
}
