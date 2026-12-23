#![allow(clippy::unwrap_used, clippy::panic)]

//! Alone in its binary: it signals its own process.

use std::process::Command;
use std::time::Duration;

use sr_rt::signal::{Signal, Signals, Subscription};
use sr_rt::{block_on, timeout, Runtime, ThreadTimer};

fn kill(name: &str) {
    let status = Command::new("kill")
        .args(["-s", name, &std::process::id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "{name}");
}

#[test]
fn each_signal_is_received_in_turn() {
    // before the runtime starts its threads, as Rattle requires
    let subscription = Subscription::new(&[Signal::Terminate, Signal::Interrupt]).unwrap();
    let runtime = Runtime::new(2).unwrap();
    let timer = ThreadTimer::new().unwrap();
    let signals = Signals::new(&runtime.handle(), subscription).unwrap();
    for (name, signal) in [
        ("TERM", Signal::Terminate),
        ("INT", Signal::Interrupt),
        ("TERM", Signal::Terminate),
    ] {
        kill(name);
        let got = block_on(timeout(&timer, Duration::from_secs(60), signals.recv()));
        assert_eq!(got.unwrap().unwrap(), signal, "{name}");
    }
}
