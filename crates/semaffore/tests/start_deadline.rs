//! The deadline of the first read of the flag sources (`startTimeout`), on the injected waiter.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use semaffore::app::{start_watchdog, RunError};
use sr_core::poll::{TimerWaiter, Waiter};
use sr_core::source::BoxFuture;
use sr_core::state::Status;
use sr_log::Logger;
use sr_rt::{watch, ManualTimer};

const DEADLINE: Duration = Duration::from_secs(30);

/// A waiter that only the test ends, and that tells what it was asked to wait.
struct ManualWaiter {
    timer: Arc<ManualTimer>,
    waiter: TimerWaiter,
    delays: Mutex<Vec<Duration>>,
}

impl ManualWaiter {
    fn new() -> Self {
        let timer = Arc::new(ManualTimer::new());
        let shared = Arc::clone(&timer);
        Self {
            waiter: TimerWaiter::new(shared),
            timer,
            delays: Mutex::default(),
        }
    }
}

impl Waiter for ManualWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        self.delays.lock().unwrap().push(delay);
        self.waiter.wait(delay)
    }
}

/// What happens after the watchdog has started to wait.
#[derive(Clone, Copy)]
enum Step {
    /// A pass ends; `true` when it left a source unread.
    Pass(bool),
    Deadline,
    /// The relay is told to stop.
    Stop,
}

#[test]
fn the_deadline_fails_only_a_start_with_an_unread_source() {
    struct Case {
        name: &'static str,
        steps: &'static [Step],
        fails: bool,
    }
    let cases = [
        Case {
            name: "no pass",
            steps: &[Step::Deadline],
            fails: true,
        },
        Case {
            name: "a source unread",
            steps: &[Step::Pass(true), Step::Deadline],
            fails: true,
        },
        Case {
            name: "read, then the deadline",
            steps: &[Step::Pass(false), Step::Deadline],
            fails: false,
        },
        Case {
            name: "read between the last look and the deadline",
            steps: &[Step::Deadline, Step::Pass(false)],
            fails: false,
        },
        Case {
            name: "a stop and the deadline at once: a stop is no failed start",
            steps: &[Step::Stop, Step::Deadline],
            fails: false,
        },
    ];
    for case in cases {
        let status = Arc::new(Status::new());
        let waiter = ManualWaiter::new();
        let (stop, signal) = watch::channel(false);
        let mut watchdog = pin!(start_watchdog(
            Logger::disabled(),
            (Arc::clone(&status), signal),
            DEADLINE,
            &waiter
        ));
        let mut context = Context::from_waker(Waker::noop());
        assert!(
            watchdog.as_mut().poll(&mut context).is_pending(),
            "{}",
            case.name
        );
        // every step lands before the watchdog is looked at again
        for step in case.steps {
            match *step {
                Step::Pass(unread) => status.pass_done(unread, false, false),
                Step::Deadline => waiter.timer.advance(DEADLINE),
                Step::Stop => {
                    let _ = stop.send_replace(true);
                }
            }
        }
        let ended = watchdog.as_mut().poll(&mut context);
        assert_eq!(
            matches!(ended, Poll::Ready(Err(RunError::StartTimeout))),
            case.fails,
            "{}: {ended:?}",
            case.name
        );
        assert_eq!(*waiter.delays.lock().unwrap(), [DEADLINE], "{}", case.name);
    }
}
