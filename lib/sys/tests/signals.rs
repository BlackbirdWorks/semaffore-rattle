#![allow(clippy::unwrap_used, clippy::panic)]

//! Alone in its binary: it signals its own process.

use std::os::fd::AsRawFd;
use std::process::Command;
use std::time::Duration;

use sr_sys::{Poller, Signal, Signals};

fn kill(name: &str) {
    let status = Command::new("kill")
        .args(["-s", name, &std::process::id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "{name}");
}

#[test]
fn a_signal_is_read_from_the_descriptor() {
    let signals = Signals::new(&[Signal::Terminate, Signal::Interrupt]).unwrap();
    assert!(Signals::new(&[Signal::Hangup]).is_err(), "one per process");
    assert_eq!(signals.try_next().unwrap(), None);
    let poller = Poller::new().unwrap();
    poller.add(signals.as_raw_fd(), 1).unwrap();
    let mut events = Vec::new();
    for (name, signal) in [("TERM", Signal::Terminate), ("INT", Signal::Interrupt)] {
        kill(name);
        poller
            .wait(&mut events, Some(Duration::from_secs(60)))
            .unwrap();
        assert_eq!(events.len(), 1, "{name}");
        assert_eq!(signals.try_next().unwrap(), Some(signal), "{name}");
        assert_eq!(signals.try_next().unwrap(), None, "{name}");
    }
}
