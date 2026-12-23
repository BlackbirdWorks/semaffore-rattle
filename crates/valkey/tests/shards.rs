//! One shard of a cluster over a double of its node connection: what a node that hangs, refuses or has moved a slot
//! costs.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::{Class, Waiter};
use sr_core::segments::{Store, StoreError};
use sr_core::source::BoxFuture;
use sr_resp::{ServerError, Value};
use sr_rt::{Handle, JoinHandle, ManualTimer, Semaphore, Timer};
use sr_valkey::client::{ClientError, Pipeline};
use sr_valkey::shards::{Node, Sent, Shard};
use sr_valkey::GlideOptions;
use store_support::{free_port, members, store_with};
use support::{bulk, run, send, until, Fake};

/// The bound the caller puts on one request.
const BOUND: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Behaviour {
    Answers,
    NeverAnswers,
    Refuses,
    Moved,
    /// Answers after 150 ms, while the name of the node does not resolve.
    AnswersSlowlyUnresolved,
}

struct State {
    behaviour: Behaviour,
    refusing: AtomicBool,
    dial_takes: Duration,
    timer: Arc<dyn Timer>,
    sends: AtomicU64,
    dials: AtomicU64,
}

#[derive(Clone)]
struct Double(Arc<State>);

impl Node for Double {
    fn send<'a>(
        &'a self,
        _pipeline: &'a Pipeline,
    ) -> BoxFuture<'a, Result<Vec<Value>, ClientError>> {
        Box::pin(async {
            self.0.sends.fetch_add(1, Ordering::SeqCst);
            match self.0.behaviour {
                Behaviour::Answers => Ok(vec![Value::Integer(1)]),
                Behaviour::AnswersSlowlyUnresolved => {
                    sr_rt::sleep(&*self.0.timer, Duration::from_millis(150)).await;
                    Ok(vec![Value::Integer(1)])
                }
                // a client with no connection holds the request, as one of a silent node does
                Behaviour::NeverAnswers | Behaviour::Refuses => std::future::pending().await,
                Behaviour::Moved => Err(ClientError::Server(ServerError::parse(
                    b"MOVED 1 127.0.0.1:1",
                ))),
            }
        })
    }

    fn dial(&self) -> BoxFuture<'_, Option<Class>> {
        self.0.dials.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            if !self.0.dial_takes.is_zero() {
                sr_rt::sleep(&*self.0.timer, self.0.dial_takes).await;
            }
            if self.0.behaviour == Behaviour::AnswersSlowlyUnresolved {
                return Some(Class::Dns);
            }
            self.0
                .refusing
                .load(Ordering::SeqCst)
                .then_some(Class::Refused)
        })
    }
}

/// A waiter the row lets go, one wait for each tick.
struct Ticks {
    permits: Semaphore,
    waits: AtomicU64,
}

impl Waiter for Ticks {
    fn wait(&self, _delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.waits.fetch_add(1, Ordering::SeqCst);
            if let Ok(permit) = self.permits.acquire().await {
                permit.forget();
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Got {
    Answered,
    Failed,
    Redirected,
    /// Not ended within the caller's bound.
    Held,
}

struct Rig {
    handle: Handle,
    clock: Arc<ManualTimer>,
    timer: Arc<dyn Timer>,
    node: Double,
    ticks: Arc<Ticks>,
    shard: Arc<Shard<Double>>,
}

impl Rig {
    fn new(handle: &Handle, behaviour: Behaviour, dial_takes: Duration) -> Self {
        let clock = Arc::new(ManualTimer::new());
        let timer: Arc<dyn Timer> = clock.clone();
        let node = Double(Arc::new(State {
            behaviour,
            refusing: AtomicBool::new(behaviour == Behaviour::Refuses),
            dial_takes,
            timer: Arc::clone(&timer),
            sends: AtomicU64::new(0),
            dials: AtomicU64::new(0),
        }));
        let ticks = Arc::new(Ticks {
            permits: Semaphore::new(0),
            waits: AtomicU64::new(0),
        });
        let shard = Arc::new(Shard::new(
            node.clone(),
            Arc::clone(&ticks) as Arc<dyn Waiter>,
            handle,
            Arc::clone(&timer),
        ));
        Self {
            handle: handle.clone(),
            clock,
            timer,
            node,
            ticks,
            shard,
        }
    }

    /// One request under the caller's `bound`: what it got and how long it took.
    fn request(&self, bound: Duration) -> JoinHandle<(Got, Duration)> {
        let (shard, timer) = (Arc::clone(&self.shard), Arc::clone(&self.timer));
        self.handle.spawn(async move {
            let pipeline = Pipeline::new();
            let asked = timer.now();
            let got = match sr_rt::timeout(&*timer, bound, shard.send(&pipeline)).await {
                Ok(Sent::Answer(Ok(_))) => Got::Answered,
                Ok(Sent::Answer(Err(_))) => Got::Failed,
                Ok(Sent::Redirected) => Got::Redirected,
                Err(_) => Got::Held,
            };
            (got, timer.now().saturating_duration_since(asked))
        })
    }

    /// Moves the clock by each step once the step's number of sleeps is registered (or `done` ended).
    async fn drive(&self, done: impl Fn() -> bool, steps: &[(usize, u64)]) {
        for &(sleepers, by) in steps {
            until("the sleeps of a step", || {
                done() || self.clock.sleepers() >= sleepers
            })
            .await;
            // a dial that takes no time has ended before the clock moves on
            until("the dial has ended", || {
                done() || !self.node.0.dial_takes.is_zero() || !self.shard.is_dialling()
            })
            .await;
            self.clock.advance(Duration::from_millis(by));
        }
    }

    async fn send(&self, bound: Duration, steps: &[(usize, u64)]) -> (Got, Duration) {
        let request = self.request(bound);
        self.drive(|| request.is_finished(), steps).await;
        until("the request ends", || request.is_finished()).await;
        request.await.unwrap()
    }
}

#[test]
fn a_shard_costs_only_what_its_node_does() {
    struct Case {
        name: &'static str,
        behaviour: Behaviour,
        dial_takes: u64,
        /// The bound the caller puts on each request.
        bound: Duration,
        /// The sleeps to wait for and the advance that follows, for each request.
        steps: [&'static [(usize, u64)]; 2],
        want: [(Got, Duration); 2],
        down: bool,
        sends: u64,
    }
    let at = Duration::from_millis;
    let cases = [
        Case {
            name: "answers",
            behaviour: Behaviour::Answers,
            dial_takes: 0,
            bound: BOUND,
            steps: [&[], &[]],
            want: [(Got::Answered, at(0)), (Got::Answered, at(0))],
            down: false,
            sends: 2,
        },
        Case {
            name: "never answers",
            behaviour: Behaviour::NeverAnswers,
            dial_takes: 0,
            bound: BOUND,
            steps: [
                &[(2, 100), (2, 1000), (2, 900)],
                &[(2, 100), (2, 1000), (2, 900)],
            ],
            want: [(Got::Held, BOUND), (Got::Held, BOUND)],
            down: false,
            sends: 2,
        },
        Case {
            name: "refuses",
            behaviour: Behaviour::Refuses,
            dial_takes: 0,
            bound: BOUND,
            steps: [&[(2, 100)], &[]],
            want: [(Got::Failed, at(100)), (Got::Failed, at(0))],
            down: true,
            sends: 1,
        },
        Case {
            name: "moved",
            behaviour: Behaviour::Moved,
            dial_takes: 0,
            bound: BOUND,
            steps: [&[], &[]],
            want: [(Got::Redirected, at(0)), (Got::Redirected, at(0))],
            down: false,
            sends: 2,
        },
        Case {
            name: "refuses, after the first request has ended",
            behaviour: Behaviour::Refuses,
            dial_takes: 3000,
            bound: BOUND,
            steps: [&[(2, 100), (3, 1000), (3, 900)], &[(3, 100), (3, 1000)]],
            want: [(Got::Held, BOUND), (Got::Failed, at(1100))],
            down: true,
            sends: 2,
        },
        Case {
            name: "refuses, a caller bound under the wait for a dial",
            behaviour: Behaviour::Refuses,
            dial_takes: 0,
            bound: at(50),
            steps: [&[(2, 50)], &[]],
            want: [(Got::Held, at(50)), (Got::Failed, at(0))],
            down: true,
            sends: 1,
        },
        Case {
            name: "answers slowly on its connection while its name does not resolve",
            behaviour: Behaviour::AnswersSlowlyUnresolved,
            dial_takes: 0,
            bound: BOUND,
            steps: [&[(3, 100), (3, 50)], &[(3, 100), (3, 50)]],
            want: [(Got::Answered, at(150)), (Got::Answered, at(150))],
            down: false,
            sends: 2,
        },
    ];
    for case in cases {
        run(|handle| async move {
            let rig = Rig::new(&handle, case.behaviour, at(case.dial_takes));
            let first = rig.send(case.bound, case.steps[0]).await;
            // what the first request left to the shard's task runs before the next one
            until("the shard's task", || {
                case.dial_takes != 0 || !rig.shard.is_dialling() || rig.shard.is_down()
            })
            .await;
            let got = [first, rig.send(case.bound, case.steps[1]).await];
            assert_eq!(got, case.want, "{}", case.name);
            assert_eq!(
                (rig.shard.is_down(), rig.node.0.sends.load(Ordering::SeqCst)),
                (case.down, case.sends),
                "{}",
                case.name
            );
            rig.shard.close().await;
        });
    }
}

/// A node that is down is dialled by the pace of the waiter, never by a request, and serves again once a dial passes.
#[test]
fn a_shard_that_is_down_is_dialled_on_the_pace_of_the_waiter() {
    run(|handle| async move {
        let rig = Rig::new(&handle, Behaviour::Refuses, Duration::ZERO);
        assert_eq!(rig.send(BOUND, &[(2, 100)]).await.0, Got::Failed);
        let dials = || rig.node.0.dials.load(Ordering::SeqCst);
        let dialled = dials();
        for _ in 0..3 {
            assert_eq!(rig.send(BOUND, &[]).await.0, Got::Failed);
        }
        assert_eq!(dials(), dialled, "by requests");
        let waits = || rig.ticks.waits.load(Ordering::SeqCst);
        until("the prober waits", || waits() == 1).await;
        rig.ticks.permits.add_permits(1);
        until("the prober waits again", || waits() == 2).await;
        assert!(rig.shard.is_down(), "still refusing");
        rig.node.0.refusing.store(false, Ordering::SeqCst);
        rig.ticks.permits.add_permits(1);
        until("the prober ends", || !rig.shard.is_dialling()).await;
        assert!(!rig.shard.is_down(), "it takes connections");
        assert_eq!(dials(), dialled + 2);
        rig.shard.close().await;
    });
}

/// The requests that wait for one node share its dial.
#[test]
fn the_requests_that_wait_for_a_node_share_one_dial() {
    struct Case {
        name: &'static str,
        behaviour: Behaviour,
        steps: &'static [(usize, u64)],
        want: (Got, Duration),
        dials: u64,
    }
    let cases = [
        Case {
            name: "a node that never answers: one dial a second",
            behaviour: Behaviour::NeverAnswers,
            steps: &[(100, 100), (100, 1000), (100, 900)],
            want: (Got::Held, BOUND),
            dials: 2,
        },
        Case {
            name: "a node that refuses",
            behaviour: Behaviour::Refuses,
            steps: &[(100, 100)],
            want: (Got::Failed, Duration::from_millis(100)),
            dials: 1,
        },
    ];
    for case in cases {
        run(|handle| async move {
            let rig = Rig::new(&handle, case.behaviour, Duration::ZERO);
            let requests: Vec<_> = (0..50).map(|_| rig.request(BOUND)).collect();
            let ended = || requests.iter().all(JoinHandle::is_finished);
            rig.drive(ended, case.steps).await;
            until("every request ends", ended).await;
            for request in requests {
                assert_eq!(request.await.unwrap(), case.want, "{}", case.name);
            }
            assert_eq!(
                rig.node.0.dials.load(Ordering::SeqCst),
                case.dials,
                "{}",
                case.name
            );
            rig.shard.close().await;
        });
    }
}

/// The store on a cluster whose only primary refuses: the lookup ends at the first dial and the next one at once, both
/// long before the caller's bound.
#[test]
fn a_lookup_on_a_refusing_node_fails_fast_through_the_store() {
    run(|handle| async move {
        let clock = Arc::new(ManualTimer::new());
        let timer: Arc<dyn Timer> = clock.clone();
        let slots = format!(
            "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n{}:{}\r\n",
            bulk("127.0.0.1"),
            free_port()
        );
        let seed = Fake::start(&handle, move |_, words| match words[0].as_str() {
            "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
            "CLUSTER" => send(&slots),
            _ => send("+OK\r\n"),
        });
        let store = Arc::new(
            store_with(
                &handle,
                &timer,
                &[seed.address.port()],
                ", lookupTimeout: 10s, timeouts: {io: 30s}",
                &GlideOptions::default(),
            )
            .await,
        );
        let lookup = || {
            let store = Arc::clone(&store);
            handle.spawn(async move { store.round_trip(&members("k")).await })
        };
        let asked = timer.now();
        let first = lookup();
        // each step gives the sockets a moment of real time; the bound is far in steps of the clock
        for _ in 0..20 {
            let stepped = std::time::Instant::now();
            while !first.is_finished() && stepped.elapsed() < Duration::from_millis(200) {
                sr_rt::yield_now().await;
            }
            if first.is_finished() {
                break;
            }
            clock.advance(Duration::from_millis(100));
        }
        assert!(first.is_finished(), "the first lookup waits for its bound");
        assert!(timer.now().saturating_duration_since(asked) < Duration::from_secs(10));
        let outcome = |got: Result<Vec<Result<_, StoreError>>, StoreError>| {
            got.map(|replies| replies.into_iter().map(|reply| reply.err()).collect())
        };
        let want: Result<Vec<Option<StoreError>>, StoreError> = Err(StoreError::Timeout);
        let got: Result<Vec<Option<StoreError>>, StoreError> = outcome(first.await.unwrap());
        assert!(
            got == want || got == Ok(vec![Some(StoreError::Timeout)]),
            "{got:?}"
        );
        // no advance of the clock: the node is known to be down
        let next = lookup();
        until("the next lookup fails at once", || next.is_finished()).await;
        let got: Result<Vec<Option<StoreError>>, StoreError> = outcome(next.await.unwrap());
        assert!(
            got == want || got == Ok(vec![Some(StoreError::Timeout)]),
            "{got:?}"
        );
        store.close().await;
        seed.stop().await;
    });
}
