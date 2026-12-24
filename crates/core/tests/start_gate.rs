//! The start waits for the connections of `startup: wait` while the passes run (semaphore `connectcheck.Gate`), and
//! the words of a failed check.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_core::loader::{Loader, LoaderConfig};
use sr_core::poll::{
    run_after_connections_refreshable, Awaited, Check, Class, PollSettings, Polling, Spread,
    StartFailed, StartGate, Tally, Target, CHECK_RETRY_EVERY,
};
use sr_core::source::BoxFuture;
use sr_core::state::{Readiness, Registry, Status};
use sr_rt::{watch, ManualTimer};
use support::{logger, run, within, ManualWaiter};

/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(60);
const LIMIT: Duration = Duration::from_secs(30);

fn target() -> Target {
    Target {
        kind: "valkey",
        endpoint: "a:1,b:2".to_owned(),
        dial_bound: Duration::from_secs(1),
    }
}

/// A connection that answers its tries as scripted, and never once the script is used up.
struct Store(Mutex<VecDeque<Check>>);

impl Awaited for Store {
    fn check(&self) -> BoxFuture<'_, Check> {
        let next = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        Box::pin(async move {
            match next {
                Some(check) => check,
                None => std::future::pending().await,
            }
        })
    }

    fn target(&self) -> Target {
        target()
    }
}

/// What the test does once the gate runs.
#[derive(Clone, Copy)]
enum Then {
    Nothing,
    Tick,
    Stop,
}

struct Case {
    name: &'static str,
    tries: &'static [Check],
    then: Then,
    /// The start fails with this class.
    fails: Option<Class>,
    /// The probes still say that the relay waits for its connections once the gate has ended; unsaid after a stop,
    /// where the passes and the wait end in either order.
    waiting: Option<bool>,
    waits: &'static [Duration],
    lines: &'static [&'static str],
}

#[test]
fn the_start_waits_for_each_connection_and_fails_at_the_first_that_does_not_pass() {
    let cases = [
        Case {
            name: "it passes at once",
            tries: &[Check::Passed],
            then: Then::Nothing,
            fails: None,
            waiting: Some(false),
            waits: &[LIMIT],
            lines: &["connection check passed", "connections checked"],
        },
        Case {
            name: "a refused address is tried again",
            tries: &[Check::Failed(Class::Refused, ""), Check::Passed],
            then: Then::Tick,
            fails: None,
            waiting: Some(false),
            waits: &[LIMIT, CHECK_RETRY_EVERY],
            lines: &["connection check passed", "connections checked"],
        },
        Case {
            name: "refused credentials end the start",
            tries: &[Check::Failed(Class::Auth, "")],
            then: Then::Nothing,
            fails: Some(Class::Auth),
            waiting: Some(true),
            waits: &[LIMIT],
            lines: &[
                "connection check failed",
                "error=auth",
                "connections checked",
            ],
        },
        Case {
            name: "no answer within the bound",
            tries: &[],
            then: Then::Tick,
            fails: Some(Class::Timeout),
            waiting: Some(true),
            waits: &[LIMIT],
            lines: &["connection check failed", "error=timeout"],
        },
        Case {
            name: "a stop ends the wait and is no failed start",
            tries: &[],
            then: Then::Stop,
            fails: None,
            waiting: None,
            waits: &[LIMIT],
            lines: &[],
        },
    ];
    run(|handle| async move {
        for case in cases {
            let status = Arc::new(Status::new());
            status.waiting_for_connections(true);
            let loader = Loader::new(
                &handle,
                LoaderConfig {
                    unusable: BTreeMap::new(),
                    set_sources: Vec::new(),
                    default_set: None,
                },
                BTreeMap::new(),
                Arc::new(Registry::new()),
                Arc::clone(&status),
            );
            let (stop, stopped) = watch::channel(false);
            let waiter = Arc::new(ManualWaiter::new());
            let polling = Polling {
                loader,
                settings: PollSettings::default(),
                waiter: Arc::<ManualWaiter>::clone(&waiter),
                spread: Spread::new(1),
                stop: stopped,
                timer: Arc::new(ManualTimer::new()),
            };
            let (log, capture) = logger();
            let store: Arc<dyn Awaited> =
                Arc::new(Store(Mutex::new(case.tries.iter().copied().collect())));
            let gate = StartGate {
                waits: vec![("segments".to_owned(), store)],
                limit: LIMIT,
                status: Arc::clone(&status),
                tally: Arc::new(Tally::new(1).with_logger(log)),
            };
            let task = handle.spawn(run_after_connections_refreshable(gate, polling, None));
            match case.then {
                Then::Nothing => {}
                Then::Tick => waiter.tick(),
                Then::Stop => {
                    let waiting = within(GUARD, async {
                        while waiter.waits() == 0 {
                            sr_rt::yield_now().await;
                        }
                    })
                    .await;
                    assert!(waiting.is_ok(), "{}: no wait", case.name);
                    stop.send_replace(true);
                }
            }
            // a start that goes on serves until the stop
            if case.fails.is_none() && !matches!(case.then, Then::Stop) {
                let ready = within(GUARD, async {
                    while status.is_waiting() || status.passes() == 0 {
                        sr_rt::yield_now().await;
                    }
                })
                .await;
                assert!(ready.is_ok(), "{}: still waiting", case.name);
                stop.send_replace(true);
            }
            let ended = within(GUARD, task).await;
            let Ok(Ok(answer)) = ended else {
                panic!("{}: the gate does not end", case.name);
            };
            let want = case.fails.map_or(Ok(()), |class| {
                Err(StartFailed {
                    name: "segments".to_owned(),
                    target: target(),
                    class,
                })
            });
            assert_eq!(answer, want, "{}", case.name);
            if let Some(waiting) = case.waiting {
                assert_eq!(status.is_waiting(), waiting, "{}", case.name);
            }
            if case.waiting == Some(false) {
                assert_eq!(
                    status.readiness(),
                    Readiness::Ready("empty"),
                    "{}",
                    case.name
                );
            }
            assert_eq!(waiter.delays(), case.waits, "{}", case.name);
            let text = capture.text();
            for line in case.lines {
                assert!(text.contains(line), "{}: {line} in {text}", case.name);
            }
            assert_eq!(text.is_empty(), case.lines.is_empty(), "{}", case.name);
        }
    });
}

#[test]
fn a_failed_start_says_the_words_of_semaffore() {
    let cases = [
        (
            Class::Refused,
            "refused",
            "nothing listens at the address: check the host, the port and the firewall",
        ),
        (
            Class::Timeout,
            "timeout",
            "no answer within the bound: check the route to the address, the firewall and the connect timeout",
        ),
        (
            Class::Dns,
            "dns",
            "the name does not resolve: check the host name and the DNS of the relay",
        ),
        (
            Class::Tls,
            "tls",
            "the TLS handshake failed: check tls.enable, the CA bundle and the server name",
        ),
        (
            Class::Auth,
            "auth",
            "the credentials were refused: check the user, the password or the key",
        ),
        (
            Class::Permission,
            "permission",
            "the identity may not run the check: check the ACL or the policy",
        ),
        (Class::Other, "other", "the check failed"),
        (Class::NotUsed, "not_used", "nothing uses the connection"),
    ];
    for (class, word, cause) in cases {
        let failed = StartFailed {
            name: "segments".to_owned(),
            target: target(),
            class,
        };
        let want = format!(
            "connection \"segments\" (valkey at a:1,b:2) did not connect, error={word}: the start-up check did not pass: {cause}"
        );
        assert_eq!(failed.text(), want, "{word}");
    }
}
