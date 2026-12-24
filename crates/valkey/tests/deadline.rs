//! One deadline for a whole lookup call (semaphore `callContext`): `lookupTimeout` bounds the call, the retries run
//! inside it. The store is a scripted server that never answers, and the clock is manual, so the time a call took is
//! exact and no row sleeps.
//!
//! semaffore's two rows about the reconnect strategy of the GLIDE client are rows about the one wait of the client of
//! this port: its length, and that both clients keep it.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sr_core::poll::Class;
use sr_core::segments::{Reply, Store, StoreError};
use sr_rt::{Handle, ManualTimer, Timer};
use sr_valkey::client::{
    reconnect_wait, Cluster, ClusterSettings, Discovery, Pipeline, Settings, Standalone,
};
use sr_valkey::{Client, GlideOptions, RetryWaiter, ValkeyStore};
use store_support::{free_port, members, store_with, Gate};
use support::{bulk, send, until, Act, Fake};

type Got = Result<Vec<Result<Reply, StoreError>>, StoreError>;

const LIMIT: Duration = Duration::from_millis(100);

/// Calls a store that never answers and moves the clock to just before the bound, then to it.
async fn takes_exactly(handle: &Handle, clock: &ManualTimer, store: &Arc<ValkeyStore>) -> Got {
    let before = clock.sleepers();
    let asked = Arc::clone(store);
    let task = handle.spawn(async move { asked.round_trip(&members("k")).await });
    // the call arms two timers; the dial behind it may arm one of its own at any time
    until("the call waits", || {
        clock.sleepers() >= before + 2 || task.is_finished()
    })
    .await;
    clock.advance(LIMIT - Duration::from_millis(1));
    for _ in 0..200 {
        sr_rt::yield_now().await;
    }
    assert!(!task.is_finished(), "the call ended before its bound");
    clock.advance(Duration::from_millis(1));
    until("the call ended", || task.is_finished()).await;
    task.await.unwrap()
}

/// A store on a server that takes every command and answers none, once the server has seen the first one.
async fn on_silence(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    extra: &str,
) -> (Fake, Arc<ValkeyStore>) {
    let fake = Fake::start(handle, |_, _| Act::Mute);
    let options = GlideOptions::default();
    let store = store_with(handle, timer, &[fake.address.port()], extra, &options).await;
    until("the dial reached the server", || {
        !fake.log.words().is_empty()
    })
    .await;
    (fake, Arc::new(store))
}

async fn shut(fake: Fake, store: Arc<ValkeyStore>) {
    store.close().await;
    fake.stop().await;
}

#[test]
fn a_store_that_never_answers_ends_the_call_at_the_lookup_timeout() {
    for (name, extra) in [
        ("no retry block", ""),
        ("attempts 1", ", retry: {attempts: 1}"),
        ("attempts 2", ", retry: {attempts: 2}"),
        ("attempts 3", ", retry: {attempts: 3}"),
    ] {
        support::run(|handle| async move {
            let clock = Arc::new(ManualTimer::new());
            let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
            let extra = format!(", lookupTimeout: 100ms{extra}");
            let (fake, store) = on_silence(&handle, &timer, &extra).await;
            let got = takes_exactly(&handle, &clock, &store).await;
            assert_eq!(got, Err(StoreError::Unreached(Class::Timeout)), "{name}");
            shut(fake, store).await;
        });
    }
}

/// A port that refuses is told at once, well inside the one deadline of the call.
#[test]
fn a_retry_that_fails_fast_still_ends_inside_the_one_deadline() {
    for (name, extra) in [
        ("no retry block", ""),
        ("an empty block", ", retry: {}"),
        ("attempts 1", ", retry: {attempts: 1}"),
        ("attempts 10", ", retry: {attempts: 10}"),
    ] {
        support::run(|handle| async move {
            let clock = Arc::new(ManualTimer::new());
            let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
            let extra = format!(", lookupTimeout: 100ms{extra}");
            let options = GlideOptions::default();
            let store = store_with(&handle, &timer, &[free_port()], &extra, &options).await;
            // the clock stands still: the call ends with no time passed
            let got = store.round_trip(&members("k")).await;
            assert!(
                matches!(got, Err(StoreError::Unreached(_))),
                "{name}: {got:?}"
            );
            store.close().await;
        });
    }
}

#[test]
fn a_store_that_never_connected_is_refused_without_a_retry() {
    for (name, extra) in [
        ("no retry block, default atomic", ""),
        ("no retry block, atomic true", ", atomic: true"),
        ("no retry block, atomic false", ", atomic: false"),
        ("retry block, default atomic", ", retry: {attempts: 3}"),
        (
            "retry block, atomic true",
            ", atomic: true, retry: {attempts: 3}",
        ),
        (
            "retry block, atomic false",
            ", atomic: false, retry: {attempts: 3}",
        ),
        (
            "retry block with attempts 0, atomic false",
            ", atomic: false, retry: {attempts: 0}",
        ),
    ] {
        support::run(|handle| async move {
            let clock = Arc::new(ManualTimer::new());
            let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
            let fake = Fake::start(&handle, |_, _| Act::Close(Vec::new()));
            let extra = format!(", lookupTimeout: 3s{extra}");
            let options = GlideOptions::default();
            let store = store_with(&handle, &timer, &[fake.address.port()], &extra, &options).await;
            drop(store.round_trip(&members("k")).await);
            let sent = store.lookup_sends();
            let got = store.round_trip(&members("k")).await;
            assert!(
                matches!(got, Err(StoreError::Unreached(_))),
                "{name}: {got:?}"
            );
            assert_eq!(store.lookup_sends(), sent, "{name}: sent");
            store.close().await;
            fake.stop().await;
        });
    }
}

/// The call bound (`segments.resolver.callTimeout`) below `lookupTimeout` bounds the wait for the first dial too.
#[test]
fn the_call_timeout_bounds_the_wait_for_the_first_dial() {
    support::run(|handle| async move {
        let clock = Arc::new(ManualTimer::new());
        let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
        let fake = Fake::start(&handle, |_, _| Act::Mute);
        let extra = ", lookupTimeout: 30s, timeouts: {connect: 30s}";
        let options = GlideOptions::default();
        let store = store_with(&handle, &timer, &[fake.address.port()], extra, &options)
            .await
            .with_call_timeout(LIMIT);
        until("the dial reached the server", || {
            !fake.log.words().is_empty()
        })
        .await;
        let store = Arc::new(store);
        let got = takes_exactly(&handle, &clock, &store).await;
        assert_eq!(got, Err(StoreError::Unreached(Class::Timeout)));
        shut(fake, store).await;
    });
}

/// The wait of the first dial is shared: once a request has spent it, the next one is refused at once.
#[test]
fn a_request_that_finds_the_shared_wait_spent_is_refused_at_once() {
    support::run(|handle| async move {
        let clock = Arc::new(ManualTimer::new());
        let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
        let (fake, store) = on_silence(&handle, &timer, ", lookupTimeout: 100ms").await;
        let first = takes_exactly(&handle, &clock, &store).await;
        assert_eq!(first, Err(StoreError::Unreached(Class::Timeout)), "first");
        // the clock stands still: only a call that does not wait ends
        let second = store.round_trip(&members("k")).await;
        assert_eq!(second, Err(StoreError::Unreached(Class::Timeout)), "second");
        shut(fake, store).await;
    });
}

/// While the next dial runs, a lookup still says why the last one failed.
#[test]
fn a_lookup_during_a_retry_keeps_the_class_of_the_last_failed_dial() {
    support::run(|handle| async move {
        let clock = Arc::new(ManualTimer::new());
        let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
        let silent = Arc::new(AtomicBool::new(false));
        let told = Arc::clone(&silent);
        let fake = Fake::start(&handle, move |_, _| {
            if told.load(Ordering::SeqCst) {
                Act::Mute
            } else {
                send("-WRONGPASS invalid username-password pair or user is disabled.\r\n")
            }
        });
        let gate = Gate::new();
        let options = GlideOptions {
            retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&gate))),
            ..GlideOptions::default()
        };
        let extra = ", timeouts: {connect: 30s}";
        let store = store_with(&handle, &timer, &[fake.address.port()], extra, &options).await;
        until("the first dial failed", || gate.waits() >= 1).await;
        let first = store.round_trip(&members("k")).await;
        silent.store(true, Ordering::SeqCst);
        let seen = fake.log.words().len();
        gate.tick();
        until("a retry reached the store", || {
            fake.log.words().len() > seen
        })
        .await;
        let during = store.round_trip(&members("k")).await;
        for (name, got) in [
            ("after the first dial", first),
            ("during the retry", during),
        ] {
            assert_eq!(got, Err(StoreError::Unreached(Class::Auth)), "{name}");
        }
        store.close().await;
        fake.stop().await;
    });
}

/// The longest wait between two reconnects stays far below the 3.2 s of GLIDE's default.
#[test]
fn the_reconnect_wait_is_short_and_capped() {
    let waits: Vec<Duration> = [0, 1, 2, 3, u32::MAX]
        .into_iter()
        .map(reconnect_wait)
        .collect();
    assert_eq!(waits, [50, 100, 200, 200, 200].map(Duration::from_millis));
}

/// Both clients, the standalone and the cluster one, dial a lost connection again after that wait, not before.
#[test]
fn both_clients_carry_the_reconnect_wait() {
    for name in ["standalone", "cluster"] {
        support::run(|handle| async move {
            let port = Arc::new(OnceLock::<u16>::new());
            let own = Arc::clone(&port);
            let fake = Fake::start(&handle, move |_, words| match words.join(" ").as_str() {
                "CLUSTER SLOTS" => send(&format!(
                    "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n{}:{}\r\n",
                    bulk("127.0.0.1"),
                    own.get().copied().unwrap_or_default()
                )),
                "GET drop" => Act::Close(Vec::new()),
                _ => send("+OK\r\n"),
            });
            port.set(fake.address.port()).unwrap();
            let clock = Arc::new(ManualTimer::new());
            let timer: Arc<dyn Timer> = clock.clone();
            let settings = Settings::new(fake.address.ip().to_string(), fake.address.port());
            let client = if name == "cluster" {
                let seeds = vec![(settings.host.clone(), settings.port)];
                let settings = ClusterSettings {
                    seeds,
                    node: settings,
                    lazy: false,
                };
                Client::Cluster(Cluster::connect(&handle, timer, settings).await.unwrap())
            } else {
                let nodes = vec![settings];
                Client::Standalone(
                    Standalone::connect(&handle, timer, nodes, Discovery::Static)
                        .await
                        .unwrap(),
                )
            };
            let connected = fake.log.accepted();
            let mut drop_me = Pipeline::new();
            drop_me.cmd("GET").arg("drop");
            let lost = match &client {
                Client::Standalone(client) => client.send(&drop_me).await,
                Client::Cluster(client) => client.send(0, &drop_me).await,
            };
            assert!(lost.is_err(), "{name}: {lost:?}");
            // the keepalive of the lost connection sleeps until the task that dials has seen the loss
            for _ in 0..1000 {
                sr_rt::yield_now().await;
            }
            // the periodic read of the slots of a cluster is a sleeper of its own
            let sleepers = if name == "cluster" { 2 } else { 1 };
            until("the dialler waits", || clock.sleepers() >= sleepers).await;
            clock.advance(Duration::from_millis(49));
            for _ in 0..1000 {
                sr_rt::yield_now().await;
            }
            assert_eq!(fake.log.accepted(), connected, "{name}: before the wait");
            clock.advance(Duration::from_millis(1));
            // on a loaded machine the dialler may have armed its wait late: a few more steps, far under the next wait
            let (yields, stepped) = (Cell::new(0_u32), Cell::new(0_u32));
            until("the dial after the wait", || {
                yields.set(yields.get() + 1);
                if yields.get() % 500 == 0 && stepped.get() < 60 {
                    stepped.set(stepped.get() + 1);
                    clock.advance(Duration::from_millis(1));
                }
                fake.log.accepted() > connected
            })
            .await;
            client.close().await;
            fake.stop().await;
        });
    }
}
