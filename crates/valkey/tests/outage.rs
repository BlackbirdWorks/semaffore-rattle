//! Rows of semaffore `tests/valkey.rs` about a store that fails and recovers, on the scripted server: what semaffore
//! does with containers and a proxy, the script does with a switch, and the manual timer tells a call that waits from
//! one that does not.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_config::SegmentsDocument;
use sr_core::poll::{Check, Class, TimerWaiter, Waiter};
use sr_core::segments::{
    default_key, BreakerTuning, CallBound, ConnStates, DialState, ProbePlan, SegmentSetup,
    Segments, Store, StoreError, SystemTicker,
};
use sr_core::source::BoxFuture;
use sr_core::trace::Trace;
use sr_json::Value;
use sr_rt::{Handle, ManualTimer, Semaphore, ThreadTimer, Timer};
use sr_rules::{SegmentLookup, SegmentState, SegmentStatus};
use sr_valkey::{slot_of, GlideOptions, RetryWaiter, ValkeyStore};
use store_support::{free_port, store_with, Gate};
use support::{bulk, run, until, Act, Fake, Held};

const UP: u8 = 0;
const DOWN: u8 = 1;
const MUTE: u8 = 2;

/// What a scripted node is at the moment.
#[derive(Default)]
struct Node {
    mode: AtomicU8,
    replica: AtomicBool,
    /// The one member every set has.
    member: Mutex<String>,
    /// The reply to `CLUSTER SLOTS`; empty for a server that is no cluster.
    slots: Mutex<String>,
    /// Lookups of a key that holds the text answer the error.
    refuse: Mutex<Option<(&'static str, &'static str, &'static str)>>,
}

impl Node {
    fn new(member: &str) -> Arc<Self> {
        let node = Self::default();
        *node.member.lock().unwrap() = member.to_owned();
        Arc::new(node)
    }

    fn set(&self, mode: u8) {
        self.mode.store(mode, Ordering::SeqCst);
    }

    fn reply(&self, words: &[String]) -> String {
        let name = words[0].as_str();
        if let Some((command, key, reply)) = *self.refuse.lock().unwrap() {
            if command == name && words.get(1).is_some_and(|k| k.contains(key)) {
                return reply.to_owned();
            }
        }
        match name {
            "HELLO" => "%1\r\n+proto\r\n:3\r\n".to_owned(),
            "INFO" if self.replica.load(Ordering::SeqCst) => bulk("role:slave\r\n"),
            "INFO" => bulk("role:master\r\n"),
            "CLUSTER" => {
                let slots = self.slots.lock().unwrap();
                if slots.is_empty() {
                    "-ERR This instance has cluster support disabled\r\n".to_owned()
                } else {
                    slots.clone()
                }
            }
            "PING" => "+PONG\r\n".to_owned(),
            "EXISTS" => ":1\r\n".to_owned(),
            "GET" => bulk("1"),
            "HMGET" => "*6\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n".to_owned(),
            "SCARD" => ":1\r\n".to_owned(),
            "SMISMEMBER" => {
                let member = self.member.lock().unwrap();
                let flags: String = words[2..]
                    .iter()
                    .map(|id| if *id == *member { ":1\r\n" } else { ":0\r\n" })
                    .collect();
                format!("*{}\r\n{flags}", words.len() - 2)
            }
            _ => "+OK\r\n".to_owned(),
        }
    }

    fn script(self: &Arc<Self>) -> impl Fn(usize, &[String]) -> Act + Send + Sync + 'static {
        let node = Arc::clone(self);
        // the commands queued and whether one of them was refused, per connection
        let open: Mutex<BTreeMap<usize, (Vec<String>, bool)>> = Mutex::default();
        move |number, words| {
            match node.mode.load(Ordering::SeqCst) {
                DOWN => return Act::Close(Vec::new()),
                MUTE => return Act::Mute,
                _ => {}
            }
            let mut open = open.lock().unwrap_or_else(PoisonError::into_inner);
            let reply = match words[0].as_str() {
                "MULTI" => {
                    open.insert(number, (Vec::new(), false));
                    "+OK\r\n".to_owned()
                }
                "EXEC" => {
                    let ran = open.remove(&number);
                    let refused = node.refuse.lock().unwrap().filter(|r| r.0 == "EXEC");
                    match (refused, ran) {
                        (Some((_, _, reply)), _) => reply.to_owned(),
                        (None, Some((items, false))) => {
                            format!("*{}\r\n{}", items.len(), items.concat())
                        }
                        (None, _) => "-EXECABORT Transaction discarded.\r\n".to_owned(),
                    }
                }
                _ => {
                    let reply = node.reply(words);
                    match open.get_mut(&number) {
                        Some((items, aborted)) => {
                            if reply.starts_with("-NOPERM") {
                                *aborted = true;
                                reply
                            } else {
                                items.push(reply);
                                "+QUEUED\r\n".to_owned()
                            }
                        }
                        None => reply,
                    }
                }
            };
            Act::Send(reply.into_bytes())
        }
    }

    fn serve(self: &Arc<Self>, handle: &Handle) -> Fake {
        Fake::start(handle, self.script())
    }
}

const DEFS: &str = "
  - {name: s, connection: v, mode: lookup, onError: notMember, lru: {enabled: false}}
  - {name: err-member, connection: v, mode: lookup, onError: member, lru: {enabled: false}}
  - {name: err-unknown, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}
";
const ONE_SET: &str =
    "\n  - {name: s, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}\n";
const IO: &str = ", timeouts: {connect: 5s, io: 5s}";

fn timers() -> (Arc<ManualTimer>, Arc<dyn Timer>) {
    let clock = Arc::new(ManualTimer::new());
    let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
    (clock, timer)
}

fn thread_timer() -> Arc<dyn Timer> {
    Arc::new(ThreadTimer::new().unwrap())
}

async fn open(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    ports: &[u16],
    extra: &str,
    options: &GlideOptions,
) -> Arc<ValkeyStore> {
    Arc::new(store_with(handle, timer, ports, extra, options).await)
}

async fn connected(store: &Arc<ValkeyStore>) {
    until("connected", || store.dial_state() == DialState::Connected).await;
}

fn built(
    timer: &Arc<dyn Timer>,
    store: &Arc<ValkeyStore>,
    defs: &str,
    breaker: Option<BreakerTuning>,
) -> Segments {
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("v".to_owned(), Arc::clone(store) as Arc<dyn Store>);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter::new(Arc::clone(timer))))
            .with_breaker(breaker),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
    };
    let text = format!("apiVersion: semaphore/v1\nkind: Segments\nsegments:{defs}");
    setup.build(&SegmentsDocument::from_yaml(&text).unwrap().segments)
}

fn segments(timer: &Arc<dyn Timer>, store: &Arc<ValkeyStore>, defs: &str) -> Segments {
    built(timer, store, defs, None)
}

async fn state(segments: &Segments, name: &str, id: &str) -> (SegmentState, bool) {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    let subject = Value::String(id.to_owned());
    (
        got.state(name, Some(&subject)),
        got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
    )
}

const MEMBER: (SegmentState, bool) = (SegmentState::Member, false);
const FAILED: (SegmentState, bool) = (SegmentState::Unknown, true);

/// Asks until the answer is `want`; the ceiling of [`until`] is the failure limit.
async fn until_state(segments: &Segments, id: &str, want: (SegmentState, bool)) {
    let start = std::time::Instant::now();
    while state(segments, "s", id).await != want {
        assert!(start.elapsed() < Duration::from_secs(60), "never: {want:?}");
        sr_rt::yield_now().await;
    }
}

async fn shut(fake: Fake, store: Arc<ValkeyStore>) {
    store.close().await;
    fake.stop().await;
}

#[test]
fn store_goes_away_follows_on_error_and_recovers() {
    for atomic in [", atomic: true", ", atomic: false"] {
        run(|handle| async move {
            let timer = thread_timer();
            let node = Node::new("alice");
            let fake = node.serve(&handle);
            let extra = format!("{IO}, lookupTimeout: 2s{atomic}");
            let options = GlideOptions::default();
            let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
            connected(&store).await;
            let segments = segments(&timer, &store, DEFS);
            assert_eq!(state(&segments, "s", "alice").await, MEMBER, "{atomic}");
            node.set(DOWN);
            for (name, want) in [
                ("s", SegmentState::NotMember),
                ("err-member", SegmentState::Member),
                ("err-unknown", SegmentState::Unknown),
            ] {
                let got = state(&segments, name, "zed").await;
                assert_eq!(got, (want, true), "{name}{atomic}");
            }
            "dora".clone_into(&mut node.member.lock().unwrap());
            node.set(UP);
            until_state(&segments, "dora", MEMBER).await;
            shut(fake, store).await;
        });
    }
}

/// After many failed reconnects the next lookups are answered by the connection made again (the cap of the wait is
/// pinned by `deadline.rs`).
#[test]
fn the_first_lookups_after_an_outage_are_answered_at_once() {
    run(|handle| async move {
        let timer = thread_timer();
        let node = Node::new("alice");
        let fake = node.serve(&handle);
        let extra = format!("{IO}, lookupTimeout: 2s, atomic: false");
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
        connected(&store).await;
        let segments = segments(&timer, &store, ONE_SET);
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        node.set(DOWN);
        assert_eq!(state(&segments, "s", "alice").await, FAILED);
        // six reconnect attempts, each ended by the server
        let before = fake.log.accepted();
        until("six reconnects", || fake.log.accepted() >= before + 6).await;
        node.set(UP);
        until_state(&segments, "alice", MEMBER).await;
        shut(fake, store).await;
    });
}

#[test]
fn several_addresses_with_no_primary_never_stop_the_start() {
    run(|handle| async move {
        let timer = thread_timer();
        let fakes: Vec<Fake> = (0..2)
            .map(|_| {
                let node = Node::new("alice");
                node.replica.store(true, Ordering::SeqCst);
                node.serve(&handle)
            })
            .collect();
        let ports: Vec<u16> = fakes.iter().map(|f| f.address.port()).collect();
        let extra = format!("{IO}, lookupTimeout: 2s");
        let store = open(&handle, &timer, &ports, &extra, &GlideOptions::default()).await;
        assert!(!store.read_only_endpoint());
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(state(&segments, "err-unknown", "alice").await, FAILED);
        assert!(!store.read_only_endpoint());
        store.close().await;
        for fake in fakes {
            fake.stop().await;
        }
    });
}

#[test]
fn a_store_that_comes_up_later_as_a_replica_only_endpoint_is_served_with_no_restart() {
    run(|handle| async move {
        let timer = thread_timer();
        let port = free_port();
        let gate = Gate::new();
        let options = GlideOptions {
            retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&gate))),
            ..GlideOptions::default()
        };
        let extra = format!("{IO}, lookupTimeout: 2s");
        let store = open(&handle, &timer, &[port], &extra, &options).await;
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(state(&segments, "err-unknown", "alice").await, FAILED);
        until("the first try failed", || gate.waits() == 1).await;
        let node = Node::new("alice");
        node.replica.store(true, Ordering::SeqCst);
        let fake = Fake::start_at(&handle, port, node.script());
        gate.tick();
        connected(&store).await;
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        assert!(store.read_only_endpoint());
        shut(fake, store).await;
    });
}

#[test]
fn a_look_for_a_primary_slower_than_the_bound_never_decides_the_mode() {
    run(|handle| async move {
        let (_clock, timer) = timers();
        let node = Node::new("alice");
        node.replica.store(true, Ordering::SeqCst);
        let fake = node.serve(&handle);
        let held = Held::start(&handle, fake.address);
        let extra = format!("{IO}, lookupTimeout: 2s");
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[held.address.port()], &extra, &options).await;
        until("the look is held", || held.taken() >= 1).await;
        assert!(!store.read_only_endpoint());
        until("the look goes on", || {
            held.release();
            store.dial_state() == DialState::Connected
        })
        .await;
        assert!(store.read_only_endpoint());
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        store.close().await;
        held.stop().await;
        fake.stop().await;
    });
}

/// A store that takes longer to answer than a lookup waits for nothing: the first lookup waits for the dial.
#[test]
fn a_store_with_a_slow_connect_is_answered_after_the_dial() {
    run(|handle| async move {
        let (clock, timer) = timers();
        let node = Node::new("alice");
        let fake = node.serve(&handle);
        let held = Held::start(&handle, fake.address);
        let extra = ", lookupTimeout: 60s, timeouts: {connect: 60s, io: 60s}";
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[held.address.port()], extra, &options).await;
        let segments = Arc::new(segments(&timer, &store, ONE_SET));
        let first = {
            let segments = Arc::clone(&segments);
            handle.spawn(async move { state(&segments, "s", "alice").await })
        };
        until("the dial is held", || held.taken() >= 1).await;
        clock.advance(Duration::from_secs(1));
        assert!(!first.is_finished(), "answered before the dial");
        until("the dial ended", || {
            held.release();
            first.is_finished()
        })
        .await;
        assert_eq!(first.await.unwrap(), MEMBER, "first");
        let dialled = held.taken();
        assert_eq!(state(&segments, "s", "alice").await, MEMBER, "later");
        assert_eq!(held.taken(), dialled, "a later lookup dialled again");
        store.close().await;
        held.stop().await;
        fake.stop().await;
    });
}

/// Starts `count` lookups together and moves the clock until each ended; the time the first waited is the answer.
async fn all_end(
    handle: &Handle,
    segments: &Arc<Segments>,
    count: usize,
) -> Vec<(SegmentState, bool)> {
    let tasks: Vec<_> = (0..count)
        .map(|_| {
            let segments = Arc::clone(segments);
            handle.spawn(async move { state(&segments, "s", "alice").await })
        })
        .collect();
    let mut got = Vec::new();
    for task in tasks {
        got.push(task.await.unwrap());
    }
    got
}

/// One lookup that waits `limit` for a dial that does not end.
async fn waits(handle: &Handle, clock: &ManualTimer, segments: &Arc<Segments>, limit: Duration) {
    let before = clock.sleepers();
    let asked = Arc::clone(segments);
    let task = handle.spawn(async move { state(&asked, "s", "alice").await });
    // the lookup arms more than one timer; the dial behind it may arm one of its own at any time
    until("the lookup waits", || clock.sleepers() >= before + 2).await;
    clock.advance(limit);
    assert_eq!(task.await.unwrap(), FAILED);
}

/// A store that takes the connection and never answers, with and without a `retry` block: one lookup waits for the
/// dial, and every one after it is refused with the clock standing still, on the one dial there is.
#[test]
fn a_silent_store_costs_one_dial_not_one_for_each_request() {
    for (name, extra) in [
        ("no retry block", ""),
        ("retry block", ", atomic: false, retry: {attempts: 1}"),
    ] {
        run(|handle| async move {
            let (clock, timer) = timers();
            let node = Node::new("alice");
            node.set(MUTE);
            let fake = node.serve(&handle);
            let extra = format!(", lookupTimeout: 300ms, timeouts: {{connect: 30s}}{extra}");
            let options = GlideOptions::default();
            let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
            until("the dial reached the server", || {
                !fake.log.words().is_empty()
            })
            .await;
            let segments = Arc::new(segments(&timer, &store, ONE_SET));
            waits(&handle, &clock, &segments, Duration::from_millis(300)).await;
            let rows = all_end(&handle, &segments, 200).await;
            assert!(rows.iter().all(|row| *row == FAILED), "{name}");
            assert!(fake.log.accepted() <= 2, "{name}: {}", fake.log.accepted());
            assert_eq!(store.lookup_sends(), 0, "{name}");
            shut(fake, store).await;
        });
    }
}

#[test]
fn a_store_that_comes_up_after_a_refused_start_is_answered() {
    run(|handle| async move {
        let (_clock, timer) = timers();
        let port = free_port();
        let gate = Gate::new();
        let options = GlideOptions {
            retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&gate))),
            ..GlideOptions::default()
        };
        let store = open(&handle, &timer, &[port], ", lookupTimeout: 2s", &options).await;
        until("the first try failed", || gate.waits() == 1).await;
        let segments = segments(&timer, &store, ONE_SET);
        // the clock stands still: a refusal is told at once
        assert_eq!(state(&segments, "s", "alice").await, FAILED);
        let node = Node::new("alice");
        let fake = Fake::start_at(&handle, port, node.script());
        gate.tick();
        connected(&store).await;
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        shut(fake, store).await;
    });
}

#[test]
fn a_store_that_hangs_at_the_start_answers_at_once_after_the_dial_bound() {
    run(|handle| async move {
        let (clock, timer) = timers();
        let node = Node::new("alice");
        node.set(MUTE);
        let fake = node.serve(&handle);
        let gate = Gate::new();
        let options = GlideOptions {
            retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&gate))),
            ..GlideOptions::default()
        };
        let extra = ", lookupTimeout: 300ms, timeouts: {connect: 500ms}";
        let store = open(&handle, &timer, &[fake.address.port()], extra, &options).await;
        until("the dial ended at its bound", || {
            clock.advance(Duration::from_millis(500));
            gate.waits() == 1
        })
        .await;
        let segments = segments(&timer, &store, ONE_SET);
        let dials = fake.log.accepted();
        for round in 0..5 {
            assert_eq!(
                state(&segments, "s", "alice").await,
                FAILED,
                "round {round}"
            );
        }
        assert_eq!(fake.log.accepted(), dials, "no dial without the retry tick");
        assert_eq!(gate.waits(), 1);
        shut(fake, store).await;
    });
}

/// The one wait of the first dial is spent once, though each lookup's own bound cuts it short.
#[test]
fn the_wait_for_the_first_dial_is_spent_across_lookups() {
    run(|handle| async move {
        let (clock, timer) = timers();
        let node = Node::new("alice");
        node.set(MUTE);
        let fake = node.serve(&handle);
        let extra = ", lookupTimeout: 1s, timeouts: {connect: 30s}";
        let options = GlideOptions::default();
        let store = store_with(&handle, &timer, &[fake.address.port()], extra, &options).await;
        let store = Arc::new(store.with_call_timeout(Duration::from_millis(200)));
        until("the dial reached the server", || {
            !fake.log.words().is_empty()
        })
        .await;
        let segments = Arc::new(segments(&timer, &store, ONE_SET));
        for _ in 0..5 {
            waits(&handle, &clock, &segments, Duration::from_millis(200)).await;
        }
        for round in 5..12 {
            assert_eq!(
                state(&segments, "s", "alice").await,
                FAILED,
                "round {round}"
            );
        }
        shut(fake, store).await;
    });
}

/// `CLUSTER SLOTS` of primaries on these ports, the slots split evenly in their order.
fn slots_of(ports: &[u16]) -> String {
    let each = 16384 / ports.len();
    let mut out = format!("*{}\r\n", ports.len());
    for (at, port) in ports.iter().enumerate() {
        let start = at * each;
        let end = if at + 1 == ports.len() {
            16383
        } else {
            start + each - 1
        };
        out.push_str(&format!(
            "*3\r\n:{start}\r\n:{end}\r\n*2\r\n$9\r\n127.0.0.1\r\n:{port}\r\n"
        ));
    }
    out
}

fn cluster_of(handle: &Handle, count: usize) -> (Vec<Arc<Node>>, Vec<Fake>, Vec<u16>) {
    let nodes: Vec<Arc<Node>> = (0..count).map(|_| Node::new("alice")).collect();
    let fakes: Vec<Fake> = nodes.iter().map(|node| node.serve(handle)).collect();
    let ports: Vec<u16> = fakes.iter().map(|f| f.address.port()).collect();
    for node in &nodes {
        *node.slots.lock().unwrap() = slots_of(&ports);
    }
    (nodes, fakes, ports)
}

fn cluster_options() -> GlideOptions {
    GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    }
}

/// Segment names of which the set keys are, or are not, on the second of three nodes.
fn names(on_victim: bool, count: usize) -> Vec<String> {
    (0..)
        .map(|n| format!("n{n}"))
        .filter(|name| {
            let slot = slot_of(&default_key("", name, sr_config::Layout::Set));
            (5461..10922).contains(&slot) == on_victim
        })
        .take(count)
        .collect()
}

fn defs_of<'a>(names: impl Iterator<Item = &'a String>) -> String {
    let mut defs = String::new();
    for (at, name) in names.enumerate() {
        let missing = ["", ", missingKey: unknown"][at % 2];
        defs.push_str(&format!(
            "\n  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{missing}}}"
        ));
    }
    defs.push('\n');
    defs
}

#[test]
fn a_dead_first_seed_does_not_hide_a_live_second_one() {
    run(|handle| async move {
        let timer = thread_timer();
        let (_nodes, mut fakes, ports) = cluster_of(&handle, 1);
        let extra = format!("{IO}, lookupTimeout: 2s");
        let seeds = [free_port(), ports[0]];
        let store = open(&handle, &timer, &seeds, &extra, &cluster_options()).await;
        connected(&store).await;
        let segments = segments(&timer, &store, ONE_SET);
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        shut(fakes.remove(0), store).await;
    });
}

/// A node that is down, or that accepts and never answers, fails the lookups of its own slots only.
#[test]
fn a_node_that_is_down_or_hung_fails_only_its_own_lookups() {
    for (name, mode) in [("down", DOWN), ("hung", MUTE)] {
        for atomic in [", atomic: true", ", atomic: false"] {
            run(|handle| async move {
                let timer = thread_timer();
                let (nodes, fakes, ports) = cluster_of(&handle, 3);
                let victim = names(true, 2);
                let healthy = names(false, 4);
                let extra = format!("{atomic}, lookupTimeout: 2s, timeouts: {{io: 30s}}");
                let store = open(&handle, &timer, &ports, &extra, &cluster_options()).await;
                connected(&store).await;
                let defs = defs_of(victim.iter().chain(&healthy));
                let segments = segments(&timer, &store, &defs);
                let all: Vec<(&str, &str)> = victim
                    .iter()
                    .chain(&healthy)
                    .map(|n| (n.as_str(), "alice"))
                    .collect();
                nodes[1].set(mode);
                for round in 0..3 {
                    let got = segments.prefetch_traced(&all, &Trace::off()).await;
                    for (segment, id) in &all {
                        let subject = Value::String((*id).to_owned());
                        let want = if victim.iter().any(|n| n == segment) {
                            FAILED
                        } else {
                            MEMBER
                        };
                        let answer = got.answer(segment, Some(&subject));
                        assert_eq!(
                            (
                                got.state(segment, Some(&subject)),
                                answer.status == SegmentStatus::StoreError
                            ),
                            want,
                            "{name}{atomic}: round {round}: {segment}"
                        );
                    }
                    assert!(got.tally().failed, "{name}{atomic}: the tally");
                }
                store.close().await;
                for fake in fakes {
                    fake.stop().await;
                }
            });
        }
    }
}

/// A node that hangs already when the connection is made holds neither the connect beyond its bound nor the lookups of
/// the healthy nodes.
#[test]
fn a_node_hung_at_the_first_connect_holds_only_itself() {
    run(|handle| async move {
        let timer = thread_timer();
        let (nodes, fakes, ports) = cluster_of(&handle, 3);
        nodes[1].set(MUTE);
        let hung = names(true, 1);
        let healthy = names(false, 4);
        let extra = ", lookupTimeout: 2s, timeouts: {io: 30s, connect: 2s}";
        let store = open(&handle, &timer, &ports, extra, &cluster_options()).await;
        connected(&store).await;
        let segments = segments(&timer, &store, &defs_of(hung.iter().chain(&healthy)));
        let all: Vec<(&str, &str)> = hung
            .iter()
            .chain(&healthy)
            .map(|n| (n.as_str(), "alice"))
            .collect();
        let got = segments.prefetch_traced(&all, &Trace::off()).await;
        for (segment, id) in &all {
            let subject = Value::String((*id).to_owned());
            let want = if hung.iter().any(|n| n == segment) {
                SegmentState::Unknown
            } else {
                SegmentState::Member
            };
            assert_eq!(got.state(segment, Some(&subject)), want, "{segment}");
        }
        store.close().await;
        for fake in fakes {
            fake.stop().await;
        }
    });
}

/// The relay reads from the primary only, so a replica that accepts and never answers holds neither the connect nor a
/// lookup.
#[test]
fn a_replica_that_hangs_at_the_start_leaves_the_lookup_to_the_primary() {
    run(|handle| async move {
        let timer = thread_timer();
        let primary = Node::new("alice");
        let replica = Node::new("alice");
        replica.set(MUTE);
        let (p, r) = (primary.serve(&handle), replica.serve(&handle));
        let ports = [p.address.port(), r.address.port()];
        let node = |port: u16| format!("*2\r\n$9\r\n127.0.0.1\r\n:{port}\r\n");
        *primary.slots.lock().unwrap() = format!(
            "*1\r\n*4\r\n:0\r\n:16383\r\n{}{}",
            node(ports[0]),
            node(ports[1])
        );
        let extra = ", lookupTimeout: 2s, timeouts: {io: 30s, connect: 2s}";
        let store = open(&handle, &timer, &ports, extra, &cluster_options()).await;
        connected(&store).await;
        let segments = segments(&timer, &store, ONE_SET);
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        store.close().await;
        p.stop().await;
        r.stop().await;
    });
}

/// A waiter that parks and counts the waits that were dropped before they ended.
#[derive(Default)]
struct Parked {
    entered: AtomicUsize,
    dropped: AtomicUsize,
}

struct CountDrop<'a>(&'a AtomicUsize);

impl Drop for CountDrop<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Waiter for Parked {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {
            let _guard = CountDrop(&self.dropped);
            self.entered.fetch_add(1, Ordering::SeqCst);
            let never = Semaphore::new(0);
            drop(never.acquire().await);
        })
    }
}

#[test]
fn closing_the_store_ends_the_dial_task() {
    run(|handle| async move {
        let timer = thread_timer();
        let waiter = Arc::new(Parked::default());
        let options = GlideOptions {
            retry_waiter: Some(RetryWaiter(Arc::<Parked>::clone(&waiter))),
            ..GlideOptions::default()
        };
        let store = open(&handle, &timer, &[free_port()], "", &options).await;
        until("the dial parked", || {
            waiter.entered.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(waiter.dropped.load(Ordering::SeqCst), 0);
        store.close().await;
        assert_eq!(waiter.dropped.load(Ordering::SeqCst), 1);
    });
}

/// The retry of the connection: a `retry` block turns it on unless it says `attempts: 0`; the count never bounds it.
/// On the manual clock, so that the deadline of the call (`lookupTimeout: 2s`, semaffore's row) is met to the
/// millisecond: a retried lookup is still out 1 ms before it, one that is not retried ends with the clock standing.
#[test]
fn a_lost_connection_is_read_again_until_the_deadline() {
    const LIMIT: Duration = Duration::from_secs(2);
    const LAST: Duration = Duration::from_millis(1);
    for (name, extra, sends) in [
        ("no retry block", "", 1),
        ("an empty block", ", retry: {}", 2),
        ("attempts 0", ", retry: {attempts: 0}", 1),
        ("attempts 1", ", retry: {attempts: 1}", 2),
        ("attempts 10", ", retry: {attempts: 10}", 2),
        ("a backoff only", ", retry: {backoff: 10ms}", 2),
    ] {
        run(|handle| async move {
            let (clock, timer) = timers();
            let node = Node::new("alice");
            let fake = node.serve(&handle);
            let extra = format!("{IO}, lookupTimeout: 2s, atomic: false{extra}");
            let options = GlideOptions::default();
            let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
            connected(&store).await;
            let segments = Arc::new(segments(&timer, &store, ONE_SET));
            assert_eq!(state(&segments, "s", "alice").await, MEMBER, "{name}");
            node.set(DOWN);
            let before = store.lookup_sends();
            let start = clock.now();
            let asked = Arc::clone(&segments);
            let task = handle.spawn(async move { state(&asked, "s", "bob").await });
            if sends > 1 {
                // the second send waits for a connection that never comes: only the deadline ends it
                // the clock moves only once the call has read it for its deadline
                until("sent", || store.lookup_sends() > before).await;
                until("sent again", || {
                    clock.advance(Duration::from_micros(2));
                    store.lookup_sends() == before + sends
                })
                .await;
                clock.advance((LIMIT - LAST).saturating_sub(clock.now() - start));
                assert!(!task.is_finished(), "{name}: ended before the deadline");
                clock.advance(LAST);
            }
            assert_eq!(task.await.unwrap(), FAILED, "{name}");
            assert_eq!(store.lookup_sends() - before, sends, "{name}");
            shut(fake, store).await;
        });
    }
}

/// The store is down, five lookups open the breaker, the store comes back: the first lookup after the reconnect asks
/// it, long before the cool-down ends.
#[test]
fn a_reconnect_lets_the_open_breaker_ask_the_store_again() {
    run(|handle| async move {
        let timer = thread_timer();
        let node = Node::new("alice");
        let fake = node.serve(&handle);
        let extra = format!("{IO}, lookupTimeout: 2s");
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
        connected(&store).await;
        let breaker = BreakerTuning::new(Some(5), Some(Duration::from_secs(3600)));
        let segments = built(&timer, &store, ONE_SET, Some(breaker));
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        node.set(DOWN);
        for call in 0..5 {
            assert!(state(&segments, "s", "alice").await.1, "call {call}");
        }
        node.set(UP);
        until("the reconnect is told", || store.reconnects() > 0).await;
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        shut(fake, store).await;
    });
}

#[test]
fn metadata_and_version_reads_of_a_store_that_goes_away_are_unavailable() {
    run(|handle| async move {
        let timer = thread_timer();
        let node = Node::new("alice");
        let fake = node.serve(&handle);
        let extra = ", timeouts: {connect: 60s, io: 1s}";
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[fake.address.port()], extra, &options).await;
        connected(&store).await;
        let keys = vec!["meta:a".to_owned()];
        let versions = vec!["ver".to_owned()];
        assert!(store.version("ver").await.unwrap().is_some(), "before");
        assert_eq!(store.metadata(&keys).await.unwrap().len(), 1, "before");
        node.set(DOWN);
        let rows = [
            ("version", store.version("ver").await.err()),
            ("metadata", store.metadata(&keys).await.err()),
            ("watch", store.watch(&versions, &keys).await.err()),
            ("size", store.size("ver").await.err()),
        ];
        for (name, got) in rows {
            assert_eq!(got, Some(StoreError::Unavailable), "{name}");
        }
        shut(fake, store).await;
    });
}

/// A store that is down is not a store that refuses: a class that waiting cures.
#[test]
fn the_start_check_of_a_store_that_is_down_is_refused_and_cured_by_waiting() {
    run(|handle| async move {
        let timer = thread_timer();
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[free_port()], ", atomic: true", &options).await;
        store.declare(&ProbePlan::of(&[]));
        let got = store.probe().await;
        assert_eq!(got, Check::Failed(Class::Refused, ""));
        assert!(Class::Refused.cured_by_waiting_gated());
        store.close().await;
    });
}

/// The key of one set has another type: its lookups are unknown and failed, the healthy set of the same call is
/// answered, in a transaction and without.
#[test]
fn one_segment_answers_an_error() {
    const YAML: &str = "
  - {name: s, connection: v, mode: lookup}
  - {name: w, connection: v, mode: lookup, onError: unknown}
";
    for atomic in ["", ", atomic: false"] {
        run(|handle| async move {
            let timer = thread_timer();
            let node = Node::new("alice");
            *node.refuse.lock().unwrap() = Some((
                "SMISMEMBER",
                "{w}",
                "-WRONGTYPE Operation against a key\r\n",
            ));
            let fake = node.serve(&handle);
            let extra = format!("{IO}, lookupTimeout: 2s{atomic}");
            let options = GlideOptions::default();
            let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
            connected(&store).await;
            let segments = segments(&timer, &store, YAML);
            let got = segments
                .prefetch_traced(
                    &[("s", "alice"), ("w", "alice"), ("w", "zed")],
                    &Trace::off(),
                )
                .await;
            for ((name, id), want) in [
                (("s", "alice"), MEMBER),
                (("w", "alice"), FAILED),
                (("w", "zed"), FAILED),
            ] {
                let subject = Value::String(id.to_owned());
                let answer = got.answer(name, Some(&subject));
                assert_eq!(
                    (
                        got.state(name, Some(&subject)),
                        answer.status == SegmentStatus::StoreError
                    ),
                    want,
                    "{name} {id}{atomic}"
                );
            }
            shut(fake, store).await;
        });
    }
}

/// The user may not run `EXISTS`: the member of a `missingKey: unknown` set is still a member, only the other id stays
/// unknown.
#[test]
fn the_key_check_of_a_set_fails() {
    const YAML: &str =
        "\n  - {name: gone, connection: v, mode: lookup, missingKey: unknown, onError: unknown}\n";
    run(|handle| async move {
        let timer = thread_timer();
        let node = Node::new("alice");
        *node.refuse.lock().unwrap() = Some((
            "EXISTS",
            "",
            "-NOPERM User default has no permissions to run the 'exists' command\r\n",
        ));
        let fake = node.serve(&handle);
        let extra = format!("{IO}, lookupTimeout: 2s, atomic: false");
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
        connected(&store).await;
        let segments = segments(&timer, &store, YAML);
        let got = segments
            .prefetch_traced(&[("gone", "alice"), ("gone", "zed")], &Trace::off())
            .await;
        for (id, want) in [("alice", MEMBER), ("zed", FAILED)] {
            let subject = Value::String(id.to_owned());
            let answer = got.answer("gone", Some(&subject));
            assert_eq!(
                (
                    got.state("gone", Some(&subject)),
                    answer.status == SegmentStatus::StoreError
                ),
                want,
                "{id}"
            );
        }
        shut(fake, store).await;
    });
}

#[test]
fn a_user_without_exec_only_falls_back_to_the_plain_call() {
    run(|handle| async move {
        let timer = thread_timer();
        let node = Node::new("alice");
        *node.refuse.lock().unwrap() = Some((
            "EXEC",
            "",
            "-NOPERM User default has no permissions to run the 'exec' command\r\n",
        ));
        let fake = node.serve(&handle);
        let extra = format!("{IO}, lookupTimeout: 2s");
        let options = GlideOptions::default();
        let store = open(&handle, &timer, &[fake.address.port()], &extra, &options).await;
        connected(&store).await;
        let segments = segments(&timer, &store, ONE_SET);
        assert_eq!(state(&segments, "s", "alice").await, MEMBER);
        assert!(!store.transaction_enabled());
        shut(fake, store).await;
    });
}

/// The reconnect after a node stopped answering opens that node's connection again, never those of the others: an
/// evaluation that runs meanwhile would fail on a healthy node.
#[test]
fn the_reconnect_leaves_the_connections_of_the_healthy_nodes_alone() {
    run(|handle| async move {
        let timer = thread_timer();
        let (nodes, fakes, ports) = cluster_of(&handle, 3);
        let victim = names(true, 1);
        let healthy = names(false, 4);
        let gate = Gate::new();
        let options = GlideOptions {
            retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&gate))),
            ..cluster_options()
        };
        let extra = ", atomic: false, lookupTimeout: 2s, timeouts: {connect: 60s, io: 2s}";
        let store = open(&handle, &timer, &ports, extra, &options).await;
        connected(&store).await;
        let segments = segments(&timer, &store, &defs_of(victim.iter().chain(&healthy)));
        let all: Vec<(&str, &str)> = victim
            .iter()
            .chain(&healthy)
            .map(|n| (n.as_str(), "alice"))
            .collect();
        drop(segments.prefetch_traced(&all, &Trace::off()).await);
        let accepted = || [fakes[0].log.accepted(), fakes[2].log.accepted()];
        let before = accepted();
        nodes[1].set(DOWN);
        for _ in 0..2 {
            drop(segments.prefetch_traced(&all, &Trace::off()).await);
        }
        for tries in 1..=3 {
            until("the reconnect tried", || gate.waits() == tries).await;
            gate.tick();
        }
        until("the reconnect tried again", || gate.waits() == 4).await;
        let only: Vec<(&str, &str)> = all[1..].to_vec();
        let got = segments.prefetch_traced(&only, &Trace::off()).await;
        assert!(!got.tally().failed);
        assert_eq!(accepted(), before, "a healthy connection was opened again");
        store.close().await;
        for fake in fakes {
            fake.stop().await;
        }
    });
}
