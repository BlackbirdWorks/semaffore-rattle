//! What a lookup call does with the replies of a server (semaphore `TestProvider_ErrorRepliesAreNeverAnAnswer` and
//! the shape rows of `TestContainsFailures`), against a scripted server that speaks just enough RESP: an error
//! reply fails its own lookups only, never as an answer; a reply of a shape its command does not return fails the
//! whole call.
//!
//! The usage rows: what the sink does with a refused dial, a lost answer and a refused command.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use sr_config::SegmentsDocument;
use sr_core::flush::{FlushSettings, Flusher, OnExhausted};
use sr_core::poll::{Awaited, TimerWaiter};
use sr_core::segments::{
    CallBound, Command, ConnStates, SegmentSetup, Segments, Store, SystemTicker,
};
use sr_core::trace::Trace;
use sr_core::usage::{Settlement, UsageError, UsageLedger, UsageRecord, UsageSink};
use sr_json::Value;
use sr_rt::{Handle, ThreadTimer, Timer};
use sr_rules::{SegmentLookup, SegmentState, SegmentStatus};
use sr_valkey::usage::{Layout, Retention, ValkeyUsageSink};
use sr_valkey::{slot_of, GlideOptions, ReadFrom, ValkeyStore};
use store_support::{free_port, store_with, Gate};
use support::{bulk, until, Act, Fake};

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

/// What the scripted server answers instead of the usual reply.
#[derive(Clone, Default)]
struct Script {
    /// The reply to a lookup command that runs alone, or the item of `EXEC` for it.
    element: Option<String>,
    /// The reply when a lookup command is queued in `MULTI` (the server then aborts the transaction at `EXEC`).
    queued: Option<String>,
    /// The reply to `EXEC` itself.
    exec: Option<String>,
    /// When set, `element` is the reply only of the lookups whose key holds this text.
    only_key: Option<&'static str>,
    /// The reply to `CLUSTER SLOTS` of a fake that is one node of several.
    slots: Option<String>,
    /// Set to a count of `EXEC`s: the first is answered by `exec`, no later one gets an answer.
    held_exec: Option<Arc<AtomicUsize>>,
    /// The node never answers a lookup, nor anything that comes after it on that connection.
    mute: bool,
}

/// What one connection is in the middle of.
#[derive(Default)]
struct Conn {
    queued: Option<Vec<Vec<String>>>,
    aborted: bool,
    silent: bool,
}

struct Scripted {
    fake: Fake,
    script: Arc<Mutex<Script>>,
}

impl Scripted {
    fn port(&self) -> u16 {
        self.fake.address.port()
    }

    fn set(&self, script: Script) {
        *self.script.lock().unwrap_or_else(PoisonError::into_inner) = script;
    }

    /// With `cluster` the fake says it is one node of a cluster that owns every slot.
    fn start(handle: &Handle, cluster: bool) -> Self {
        let script = Arc::new(Mutex::new(Script::default()));
        let shared = Arc::clone(&script);
        let conns: Mutex<BTreeMap<usize, Conn>> = Mutex::default();
        let own = Arc::new(OnceLock::<u16>::new());
        let port = Arc::clone(&own);
        let fake = Fake::start(handle, move |number, words| {
            let script = shared
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let mut conns = conns.lock().unwrap_or_else(PoisonError::into_inner);
            let conn = conns.entry(number).or_default();
            let slots = cluster.then(|| slots_of(port.get().copied().unwrap_or_default()));
            answer(&script, conn, words, slots)
        });
        own.set(fake.address.port()).unwrap();
        Self { fake, script }
    }

    async fn stop(self) {
        self.fake.stop().await;
    }
}

fn usual(words: &[String]) -> String {
    match words.first().map(String::as_str) {
        Some("SMISMEMBER") => {
            let flags: String = words
                .iter()
                .skip(2)
                .map(|id| if id == "alice" { ":1\r\n" } else { ":0\r\n" })
                .collect();
            format!("*{}\r\n{flags}", words.len().saturating_sub(2))
        }
        Some("EXISTS") => ":1\r\n".to_owned(),
        _ => "+OK\r\n".to_owned(),
    }
}

fn is_lookup(words: &[String]) -> bool {
    matches!(
        words.first().map(String::as_str),
        Some("SMISMEMBER" | "EXISTS")
    )
}

/// Is the reply of `script` meant for this command?
fn scripted(script: &Script, words: &[String]) -> bool {
    script
        .only_key
        .is_none_or(|part| words.get(1).is_some_and(|key| key.contains(part)))
}

fn answer(script: &Script, conn: &mut Conn, words: &[String], slots: Option<String>) -> Act {
    let name = words.first().map_or("", String::as_str);
    conn.silent |= script.mute && (name == "MULTI" || is_lookup(words));
    if conn.silent {
        return Act::Mute;
    }
    let cluster = slots.is_some();
    let reply = match name {
        "CLUSTER" if cluster => script.slots.clone().or(slots).unwrap_or_default(),
        "CLUSTER" => "-ERR This instance has cluster support disabled\r\n".to_owned(),
        "HELLO" => "%1\r\n+proto\r\n:3\r\n".to_owned(),
        "INFO" => bulk("# Replication\r\nrole:master\r\n"),
        "PING" => "+PONG\r\n".to_owned(),
        "MULTI" => {
            conn.queued = Some(Vec::new());
            conn.aborted = false;
            "+OK\r\n".to_owned()
        }
        "EXEC"
            if script
                .held_exec
                .as_ref()
                .is_some_and(|execs| execs.fetch_add(1, Ordering::SeqCst) > 0) =>
        {
            conn.silent = true;
            return Act::Mute;
        }
        "EXEC" => {
            let items = conn.queued.take().unwrap_or_default();
            if let Some(raw) = &script.exec {
                raw.clone()
            } else if conn.aborted {
                "-EXECABORT Transaction discarded because of previous errors.\r\n".to_owned()
            } else {
                let body: String = items
                    .iter()
                    .map(|w| match (&script.element, is_lookup(w)) {
                        (Some(raw), true) if scripted(script, w) => raw.clone(),
                        _ => usual(w),
                    })
                    .collect();
                format!("*{}\r\n{body}", items.len())
            }
        }
        _ => match (&mut conn.queued, is_lookup(words)) {
            (Some(items), true) => {
                if let Some(raw) = &script.queued {
                    conn.aborted = true;
                    raw.clone()
                } else {
                    items.push(words.to_vec());
                    "+QUEUED\r\n".to_owned()
                }
            }
            (None, true) if scripted(script, words) => {
                script.element.clone().unwrap_or_else(|| usual(words))
            }
            (None, true) | (_, false) => usual(words),
        },
    };
    Act::Send(reply.into_bytes())
}

/// `CLUSTER SLOTS` of a cluster of one node that owns all the slots.
fn slots_of(port: u16) -> String {
    format!("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:{port}\r\n")
}

/// `CLUSTER SLOTS` of two nodes: the first owns the slots up to `end`, the second the rest.
fn split_slots(first: u16, second: u16, end: u16) -> String {
    let range = |from: u16, to: u16, port: u16| {
        format!("*3\r\n:{from}\r\n:{to}\r\n*2\r\n$9\r\n127.0.0.1\r\n:{port}\r\n")
    };
    format!(
        "*2\r\n{}{}",
        range(0, end, first),
        range(end.saturating_add(1), 16383, second)
    )
}

/// The lookup, connect and request timeouts of every store here: far above what a loaded machine needs, so the outcome
/// of a lookup comes from the reply of the server, never from a clock. A minute is the largest `io` accepted.
const TIMEOUTS: &str = ", lookupTimeout: 1m, timeouts: {connect: 1m, io: 1m}";

/// For the rows with a node that never answers, where the lookup timeout is what ends the wait.
// on a real clock, so the healthy node needs room on a loaded machine; the silent one always waits it out
const SILENT_TIMEOUTS: &str = ", lookupTimeout: 5s, timeouts: {connect: 1m, io: 1m}";

/// A body on a runtime with a real clock.
fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle, Arc<dyn Timer>) -> F) {
    support::run(|handle| body(handle, Arc::new(ThreadTimer::new().unwrap())));
}

/// The connection is made in the background: the rows start once the server has answered.
async fn connected(store: ValkeyStore) -> Arc<ValkeyStore> {
    assert!(
        store.wait_up(Duration::from_secs(60)).await,
        "the fake server never answered"
    );
    Arc::new(store)
}

async fn store(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    ports: &[u16],
    extra: &str,
    cluster: bool,
) -> Arc<ValkeyStore> {
    let options = GlideOptions {
        cluster,
        ..GlideOptions::default()
    };
    connected(store_with(handle, timer, ports, extra, &options).await).await
}

fn segments(timer: &Arc<dyn Timer>, store: &Arc<ValkeyStore>) -> Segments {
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("v".to_owned(), Arc::clone(store) as Arc<dyn Store>);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter::new(Arc::clone(timer)))),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
    };
    let yaml = "apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: beta, connection: v, mode: lookup, onError: unknown}
  - {name: flags, connection: v, mode: lookup, layout: keys, onError: unknown}
  - {name: gamma, connection: v, mode: lookup, onError: unknown}
";
    setup.build(&SegmentsDocument::from_yaml(yaml).unwrap().segments)
}

type Seen = Vec<((&'static str, &'static str), (SegmentState, bool))>;

async fn ask(segments: &Segments, wanted: &[(&'static str, &'static str)]) -> (Seen, bool) {
    let got = segments.prefetch_traced(wanted, &Trace::off()).await;
    let seen = wanted
        .iter()
        .map(|&(name, id)| {
            let subject = Value::String(id.to_owned());
            (
                (name, id),
                (
                    got.state(name, Some(&subject)),
                    got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
                ),
            )
        })
        .collect();
    (seen, got.tally().failed)
}

fn all(wanted: &[(&'static str, &'static str)], state: (SegmentState, bool)) -> Seen {
    wanted.iter().map(|&key| (key, state)).collect()
}

/// Go `TestProvider_ErrorRepliesAreNeverAnAnswer`: each of the seven error replies, as the reply of a command alone,
/// of a command queued in a transaction, and of `EXEC`; no lookup is answered, and the next call reads the store again.
#[test]
fn an_error_reply_is_never_an_answer() {
    let replies = [
        ("ERR", "-ERR something broke\r\n"),
        (
            "LOADING",
            "-LOADING Valkey is loading the dataset in memory\r\n",
        ),
        (
            "READONLY",
            "-READONLY You can't write against a read only replica.\r\n",
        ),
        ("MOVED", "-MOVED 3999 127.0.0.1:6381\r\n"),
        ("CLUSTERDOWN", "-CLUSTERDOWN The cluster is down\r\n"),
        ("NOAUTH", "-NOAUTH Authentication required.\r\n"),
        ("WRONGTYPE", WRONG_TYPE),
    ];
    let wanted = [("beta", "alice"), ("beta", "nobody")];
    for (kind, raw) in replies {
        for (place, extra) in [
            ("command alone", ", atomic: false"),
            ("command queued in a transaction", ", atomic: true"),
            ("EXEC", ", atomic: true"),
        ] {
            run(|handle, timer| async move {
                let server = Scripted::start(&handle, false);
                let extra = format!("{TIMEOUTS}{extra}");
                let store = store(&handle, &timer, &[server.port()], &extra, false).await;
                let segments = segments(&timer, &store);
                let raw = raw.to_owned();
                server.set(match place {
                    "command alone" => Script {
                        element: Some(raw),
                        ..Script::default()
                    },
                    "EXEC" => Script {
                        exec: Some(raw),
                        ..Script::default()
                    },
                    _ => Script {
                        queued: Some(raw),
                        ..Script::default()
                    },
                });
                let (seen, failed) = ask(&segments, &wanted).await;
                assert_eq!(
                    seen,
                    all(&wanted, (SegmentState::Unknown, true)),
                    "{kind}/{place}"
                );
                assert!(failed, "{kind}/{place}: the tally");
                server.set(Script::default());
                let (seen, failed) = ask(&segments, &wanted).await;
                assert_eq!(
                    seen,
                    vec![
                        (("beta", "alice"), (SegmentState::Member, false)),
                        (("beta", "nobody"), (SegmentState::NotMember, false)),
                    ],
                    "{kind}/{place}: the next call reads the store again"
                );
                assert!(!failed, "{kind}/{place}: healed tally");
                store.close().await;
                server.stop().await;
            });
        }
    }
}

/// Go `TestContainsFailures`, the shape rows: a reply that is no reply of its command means the stream cannot be
/// trusted, so every lookup of the call fails, also the ones whose own reply was well formed. The row "a list with a
/// value that is not 0 or 1" is Go's; semaffore cannot have it (GLIDE turns every integer into a boolean), this can.
#[test]
fn a_reply_of_the_wrong_shape_fails_the_whole_call() {
    type Wanted = &'static [(&'static str, &'static str)];
    let rows: [(&str, &str, Wanted); 5] = [
        (
            "a reply of the wrong type",
            "+OK\r\n",
            &[("beta", "alice"), ("flags", "alice")],
        ),
        (
            "a count that is not 0 or 1",
            ":7\r\n",
            &[("flags", "alice")],
        ),
        (
            "a list of the wrong length",
            "*1\r\n:1\r\n",
            &[("beta", "alice"), ("beta", "carol")],
        ),
        (
            "a list with a value that is not 0 or 1",
            "*1\r\n:7\r\n",
            &[("beta", "alice")],
        ),
        (
            "a stream that does not parse",
            "?garbage\r\n",
            &[("beta", "alice"), ("flags", "alice")],
        ),
    ];
    for (name, element, wanted) in rows {
        for extra in [", atomic: false", ", atomic: true"] {
            run(|handle, timer| async move {
                let server = Scripted::start(&handle, false);
                let settings = format!("{TIMEOUTS}{extra}");
                let store = store(&handle, &timer, &[server.port()], &settings, false).await;
                let segments = segments(&timer, &store);
                server.set(Script {
                    element: Some(element.to_owned()),
                    ..Script::default()
                });
                let (seen, failed) = ask(&segments, wanted).await;
                assert_eq!(
                    seen,
                    all(wanted, (SegmentState::Unknown, true)),
                    "{name} ({extra})"
                );
                assert!(failed, "{name} ({extra}): the tally");
                store.close().await;
                server.stop().await;
            });
        }
    }
}

/// Go `TestContainsFailures`, row "server down": nothing listens, so every lookup is unknown and failed.
#[test]
fn a_server_that_is_down_fails_every_lookup() {
    run(|handle, timer| async move {
        let options = GlideOptions::default();
        let store = Arc::new(store_with(&handle, &timer, &[free_port()], "", &options).await);
        let segments = segments(&timer, &store);
        let wanted = [("beta", "alice"), ("flags", "alice")];
        let (seen, failed) = ask(&segments, &wanted).await;
        assert_eq!(seen, all(&wanted, (SegmentState::Unknown, true)));
        assert!(failed, "the tally");
        store.close().await;
    });
}

/// Go `isMalformed` and `read`: a reply that is no reply of its command on the batch of one hash slot of a cluster
/// fails every lookup of the call, also the ones of the other slots that answered whole.
#[test]
fn a_malformed_reply_on_one_cluster_group_fails_the_whole_call() {
    let wanted = [("beta", "alice"), ("gamma", "alice")];
    for extra in [", atomic: false", ", atomic: true"] {
        run(|handle, timer| async move {
            let server = Scripted::start(&handle, true);
            let settings = format!("{TIMEOUTS}{extra}");
            let store = store(&handle, &timer, &[server.port()], &settings, true).await;
            let segments = segments(&timer, &store);
            server.set(Script {
                element: Some("+OK\r\n".to_owned()),
                only_key: Some("beta"),
                ..Script::default()
            });
            let (seen, failed) = ask(&segments, &wanted).await;
            assert_eq!(seen, all(&wanted, (SegmentState::Unknown, true)), "{extra}");
            assert!(failed, "{extra}: the tally");
            server.set(Script::default());
            let (seen, failed) = ask(&segments, &wanted).await;
            assert_eq!(
                seen,
                all(&wanted, (SegmentState::Member, false)),
                "{extra}: the next call reads the store again"
            );
            assert!(!failed, "{extra}: healed tally");
            store.close().await;
            server.stop().await;
        });
    }
}

/// A group that is never answered holds no other back: with more slot groups than may be in flight at once, every
/// other group and the plain one are still sent and answered inside the one `lookupTimeout`.
#[test]
fn a_silent_group_does_not_keep_the_later_groups_from_being_sent() {
    run(|handle, timer| async move {
        let mut keys: Vec<String> = (0..20).map(|n| format!("checked-{n}")).collect();
        keys.sort_by_key(|key| slot_of(key));
        // the groups are sent in the order of their slots: the first one is alone on the node that never answers
        let end = slot_of(&keys[0]);
        assert!(slot_of(&keys[1]) > end, "the first slot holds one key");
        let plain = (0..1000)
            .map(|n| format!("plain-{n}"))
            .find(|key| slot_of(key) > end)
            .unwrap();
        let silent = Scripted::start(&handle, true);
        let answering = Scripted::start(&handle, true);
        let slots = Some(split_slots(silent.port(), answering.port(), end));
        silent.set(Script {
            slots: slots.clone(),
            mute: true,
            ..Script::default()
        });
        answering.set(Script {
            slots,
            ..Script::default()
        });
        let store = store(&handle, &timer, &[answering.port()], SILENT_TIMEOUTS, true).await;
        let mut commands = Vec::new();
        for key in &keys {
            commands.push(Command::Exists { key: key.clone() });
            commands.push(Command::Members {
                key: key.clone(),
                ids: vec!["alice".to_owned()],
            });
        }
        commands.push(Command::Exists { key: plain });
        let got = store.round_trip(&commands).await.unwrap();
        let unanswered: Vec<bool> = got.iter().map(Result::is_err).collect();
        let mut want = vec![false; commands.len()];
        want[..2].fill(true);
        assert_eq!(unanswered, want, "{got:?}");
        store.close().await;
        silent.stop().await;
        answering.stop().await;
    });
}

#[test]
fn a_silent_node_leaves_the_plain_lookups_of_the_other_node_answered() {
    for atomic in [", atomic: true", ", atomic: false"] {
        run(|handle, timer| async move {
            let keys: Vec<String> = (0..40).map(|n| format!("plain-{n}")).collect();
            let end = 8191;
            let on_silent: Vec<bool> = keys.iter().map(|key| slot_of(key) <= end).collect();
            assert!(on_silent.contains(&true) && on_silent.contains(&false));
            let commands: Vec<Command> = keys
                .iter()
                .map(|key| Command::Members {
                    key: key.clone(),
                    ids: vec!["alice".to_owned()],
                })
                .collect();
            let silent = Scripted::start(&handle, true);
            let answering = Scripted::start(&handle, true);
            let slots = Some(split_slots(silent.port(), answering.port(), end));
            silent.set(Script {
                slots: slots.clone(),
                mute: true,
                ..Script::default()
            });
            answering.set(Script {
                slots,
                ..Script::default()
            });
            let settings = format!("{SILENT_TIMEOUTS}{atomic}");
            let store = store(&handle, &timer, &[answering.port()], &settings, true).await;
            let got = store.round_trip(&commands).await.unwrap();
            let unanswered: Vec<bool> = got.iter().map(Result::is_err).collect();
            assert_eq!(unanswered, on_silent, "{atomic}: {got:?}");
            store.close().await;
            silent.stop().await;
            answering.stop().await;
        });
    }
}

/// A node that does not answer may have been replaced: the slots are read again, though the call's own bound ended
/// the wait before the client's did.
#[test]
fn an_unanswered_cluster_lookup_has_the_slots_read_again() {
    run(|handle, timer| async move {
        let server = Scripted::start(&handle, true);
        let settings = format!("{SILENT_TIMEOUTS}, atomic: false");
        let store = store(&handle, &timer, &[server.port()], &settings, true).await;
        let reads = || {
            let words = server.fake.log.words();
            words.iter().filter(|word| *word == "CLUSTER SLOTS").count()
        };
        let before = reads();
        server.set(Script {
            mute: true,
            ..Script::default()
        });
        let got = store
            .round_trip(&store_support::members("k"))
            .await
            .unwrap();
        assert!(got.iter().all(Result::is_err), "{got:?}");
        // far under the period of the reads that no request asks for
        let start = std::time::Instant::now();
        while reads() == before && start.elapsed() < Duration::from_secs(20) {
            sr_rt::yield_now().await;
        }
        assert!(reads() > before, "the slots were not read again");
        store.close().await;
        server.stop().await;
    });
}

/// The try of a refused transaction is a task of the store: the close ends it and waits for it, so the try has ended
/// (and is counted) when the close returns.
#[test]
fn the_close_waits_for_the_try_of_a_refused_transaction() {
    run(|handle, timer| async move {
        let server = Scripted::start(&handle, false);
        server.set(Script {
            exec: Some(
                "-NOPERM this user has no permissions to run the 'exec' command\r\n".to_owned(),
            ),
            held_exec: Some(Arc::default()),
            ..Script::default()
        });
        // due at once
        let options = GlideOptions {
            transaction_recheck: Some(Duration::ZERO),
            ..GlideOptions::default()
        };
        let made = store_with(&handle, &timer, &[server.port()], TIMEOUTS, &options).await;
        let store = connected(made).await;
        let segments = segments(&timer, &store);
        // the try reads a key that the loader tells of
        segments.declare_uses();
        ask(&segments, &[("beta", "alice")]).await;
        assert!(!store.transaction_enabled(), "the transaction was refused");
        // the next call starts the try and does not wait for it
        ask(&segments, &[("beta", "bob")]).await;
        assert_eq!(store.transaction_tries(), 0, "the try has no answer");

        <ValkeyStore as Awaited>::close(&store).await;

        assert_eq!(store.transaction_tries(), 1);
        server.stop().await;
    });
}

/// Two lookups that are not answered give the connection up: the next one runs on a new one, and the reconnect is
/// counted (semaphore `reviveAfter`).
#[test]
fn two_unanswered_lookups_replace_a_silent_connection() {
    run(|handle, timer| async move {
        let dead = Arc::new(Mutex::new(None::<usize>));
        let mute = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (first_dead, muted) = (Arc::clone(&dead), Arc::clone(&mute));
        let conns: Mutex<BTreeMap<usize, Conn>> = Mutex::default();
        // the first of the two shared lookups is answered with the second, so that the two are surely under way at once
        let shared = std::sync::atomic::AtomicUsize::new(0);
        let fake = Fake::start(&handle, move |number, words| {
            if is_lookup(words) {
                match shared.fetch_add(1, Ordering::SeqCst) {
                    0 => return Act::Mute,
                    1 => return Act::Send(b"*1\r\n:1\r\n*1\r\n:1\r\n".to_vec()),
                    _ => {}
                }
            }
            let mut dead = first_dead.lock().unwrap_or_else(PoisonError::into_inner);
            if muted.load(Ordering::SeqCst) && is_lookup(words) {
                muted.store(false, Ordering::SeqCst);
                *dead = Some(number);
            }
            if *dead == Some(number) {
                return Act::Mute;
            }
            let mut conns = conns.lock().unwrap_or_else(PoisonError::into_inner);
            answer(
                &Script::default(),
                conns.entry(number).or_default(),
                words,
                None,
            )
        });
        // on a real clock: the muted lookups and the reconnect's try (half of `connect`) wait these out
        let settings = ", atomic: false, lookupTimeout: 2s, timeouts: {connect: 4s, io: 1m}";
        let store = store(&handle, &timer, &[fake.address.port()], settings, false).await;
        let commands = store_support::members("k");
        // follows valkey-go (owner decision 2026-12-23); semaffore/GLIDE: no shared call before them. A connection
        // that has never been shared is closed by the first deadline, with no reconnect to count
        let (one, two) =
            sr_rt::join2(store.round_trip(&commands), store.round_trip(&commands)).await;
        one.unwrap();
        two.unwrap();
        for lookup in ["first", "second"] {
            mute.store(lookup == "first", Ordering::SeqCst);
            let got = store.round_trip(&commands).await;
            assert!(got.is_err(), "{lookup}: {got:?}");
        }
        until("the connection is open again", || store.reconnects() == 1).await;
        let got = store.round_trip(&commands).await.unwrap();
        assert!(got.iter().all(Result::is_ok), "{got:?}");
        let used: Vec<usize> = fake
            .log
            .commands()
            .into_iter()
            .filter(|(_, command)| command.starts_with("SMISMEMBER"))
            .map(|(number, _)| number)
            .collect();
        assert!(used.last() != used.first(), "a new connection: {used:?}");
        store.close().await;
        fake.stop().await;
    });
}

/// The clock of the usage sinks of the rows below.
const USAGE_NOW: i64 = 4_102_444_799;

fn sink_of(store: ValkeyStore, now: &Arc<AtomicI64>) -> Arc<ValkeyUsageSink> {
    let clock = Arc::clone(now);
    Arc::new(ValkeyUsageSink::new(
        store,
        Layout::new("").unwrap(),
        Retention::default(),
        Box::new(move || clock.load(Ordering::SeqCst)),
        "row",
    ))
}

fn one_use() -> [UsageRecord; 1] {
    [UsageRecord {
        flag_set: "s".to_owned(),
        flag: "a".to_owned(),
        count: 1,
        last_used: USAGE_NOW,
    }]
}

/// What a fake usage store does, and what it saw.
#[derive(Default)]
struct Usage {
    /// The reply to `MULTI` when it is refused: the commands that follow run one by one.
    multi: Option<&'static str>,
    /// The reply to a `SET` of a marker.
    marker: Option<&'static str>,
    /// The reply to an `HINCRBY`.
    count: Option<&'static str>,
    /// The connection is closed at `EXEC`, after the commands were taken.
    drop_at_exec: bool,
    /// The reply to `GET`; unset, the marker value that the last transaction wrote.
    get: Option<&'static str>,
    /// `HINCRBY`s applied, by one `EXEC` or one by one.
    applied: usize,
    execs: usize,
    gets: usize,
    notes: usize,
    written: Option<String>,
}

#[derive(Default)]
struct Tx {
    open: bool,
    aborted: bool,
    queued: usize,
    counts: usize,
}

fn usage_fake(handle: &Handle, script: &Arc<Mutex<Usage>>) -> Fake {
    let script = Arc::clone(script);
    let conns: Mutex<BTreeMap<usize, Tx>> = Mutex::default();
    Fake::start(handle, move |number, words| {
        let mut script = script.lock().unwrap_or_else(PoisonError::into_inner);
        let mut conns = conns.lock().unwrap_or_else(PoisonError::into_inner);
        let tx = conns.entry(number).or_default();
        let name = words.first().map_or("", String::as_str);
        let key = words.get(1).map_or("", String::as_str);
        let reply = match name {
            "HELLO" => "%1\r\n+proto\r\n:3\r\n".to_owned(),
            "INFO" => bulk("# Replication\r\nrole:master\r\n"),
            "CLUSTER" => "-ERR This instance has cluster support disabled\r\n".to_owned(),
            "PING" => "+PONG\r\n".to_owned(),
            "MULTI" => match script.multi {
                Some(refusal) => refusal.to_owned(),
                None => {
                    *tx = Tx {
                        open: true,
                        ..Tx::default()
                    };
                    "+OK\r\n".to_owned()
                }
            },
            "EXEC" => {
                script.execs += 1;
                if !tx.open {
                    "-ERR EXEC without MULTI\r\n".to_owned()
                } else if tx.aborted {
                    tx.open = false;
                    "-EXECABORT Transaction discarded because of previous errors.\r\n".to_owned()
                } else {
                    tx.open = false;
                    script.applied += tx.counts;
                    if script.drop_at_exec {
                        return Act::Close(Vec::new());
                    }
                    // one reply for each queued command
                    format!("*{}\r\n{}", tx.queued, ":1\r\n".repeat(tx.queued))
                }
            }
            "GET" => {
                script.gets += 1;
                script.get.map_or_else(
                    || {
                        script
                            .written
                            .as_deref()
                            .map_or_else(|| "$-1\r\n".to_owned(), bulk)
                    },
                    str::to_owned,
                )
            }
            "SET" if key.ends_with(":retention") => {
                script.notes += 1;
                "+OK\r\n".to_owned()
            }
            _ => {
                let marker = name == "SET";
                let refusal = if marker {
                    script.marker
                } else if name == "HINCRBY" {
                    script.count
                } else {
                    None
                };
                if let Some(refusal) = refusal {
                    tx.aborted = true;
                    refusal.to_owned()
                } else {
                    if marker {
                        script.written = words.get(2).cloned();
                    }
                    if tx.open {
                        tx.counts += usize::from(name == "HINCRBY");
                        tx.queued += 1;
                        "+QUEUED\r\n".to_owned()
                    } else {
                        script.applied += usize::from(name == "HINCRBY");
                        ":1\r\n".to_owned()
                    }
                }
            }
        };
        Act::Send(reply.into_bytes())
    })
}

/// A dial refused with `NOPERM` is no refusal of a write: the counts stay owed and the retentions note stays due, and
/// the flush after the connection is made writes it once (semaphore `announceOnce` runs after a dial that succeeded).
#[test]
fn a_dial_that_is_refused_leaves_the_note_and_the_counts_due() {
    run(|handle, timer| async move {
        // two seeds: with one, a `NOPERM` that names CLUSTER says the server is no cluster and the dial goes on
        let notes = Arc::new(AtomicUsize::new(0));
        let slots = Arc::new(Mutex::new(
            "-NOPERM this user has no permissions to run 'cluster|slots'\r\n".to_owned(),
        ));
        let node = || {
            let (notes, slots) = (Arc::clone(&notes), Arc::clone(&slots));
            Fake::start(&handle, move |_, words| {
                match words.first().map_or("", String::as_str) {
                    "HELLO" => support::send("%1\r\n+proto\r\n:3\r\n"),
                    "CLUSTER" => {
                        support::send(&slots.lock().unwrap_or_else(PoisonError::into_inner))
                    }
                    "SET" if words[1].ends_with(":retention") => {
                        notes.fetch_add(1, Ordering::SeqCst);
                        support::send("+OK\r\n")
                    }
                    _ => support::send("+OK\r\n"),
                }
            })
        };
        let (fake, seed) = (node(), node());
        let options = GlideOptions {
            cluster: true,
            retry_waiter: Some(sr_valkey::RetryWaiter(Arc::new(TimerWaiter::new(
                Arc::clone(&timer),
            )))),
            ..GlideOptions::default()
        };
        let ports = [fake.address.port(), seed.address.port()];
        let store = store_with(&handle, &timer, &ports, TIMEOUTS, &options).await;
        let sink = sink_of(store, &Arc::new(AtomicI64::new(USAGE_NOW)));
        let got = sink.export(&one_use(), 0).await;
        assert_eq!(got, Err(UsageError::Unavailable), "refused at the dial");
        assert_eq!(notes.load(Ordering::SeqCst), 0, "refused at the dial");

        let port = fake.address.port();
        *slots.lock().unwrap_or_else(PoisonError::into_inner) = slots_of(port);
        // the reply to the flush itself is not the matter here: the fake does not answer it as a server does
        let started = std::time::Instant::now();
        while notes.load(Ordering::SeqCst) == 0 {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the note is never written: {:?}",
                sink.export(&one_use(), 0).await
            );
            let _ = sink.export(&one_use(), 0).await;
            sr_rt::yield_now().await;
        }
        let _ = sink.export(&one_use(), 0).await;
        assert_eq!(notes.load(Ordering::SeqCst), 1, "once");
        drop(sink);
        fake.stop().await;
        seed.stop().await;
    });
}

/// semaphore `resolve`: what the read of the delivery marker says about a transaction whose answer was lost. A refusal
/// by the access rules gives the attempt up as not applied; any other error keeps it open.
#[test]
fn a_lost_transaction_is_settled_by_the_reply_to_the_marker_read() {
    struct Row {
        name: &'static str,
        reply: &'static str,
        later: i64,
        want: Settlement,
        open: usize,
    }
    let rows = [
        Row {
            name: "the access rules refuse the read",
            reply: "-NOPERM this user has no permissions to run the 'get' command\r\n",
            later: 0,
            want: Settlement::NotApplied,
            open: 0,
        },
        Row {
            name: "the marker key holds another type",
            reply: WRONG_TYPE,
            later: 0,
            want: Settlement::Unknown,
            open: 1,
        },
        Row {
            name: "the server is loading",
            reply: "-LOADING Valkey is loading the dataset in memory\r\n",
            later: 0,
            want: Settlement::Unknown,
            open: 1,
        },
        Row {
            name: "no marker",
            reply: "$-1\r\n",
            later: 0,
            want: Settlement::NotApplied,
            open: 0,
        },
        Row {
            name: "the marker of another attempt",
            reply: "$5\r\nrow-0\r\n",
            later: 0,
            want: Settlement::NotApplied,
            open: 0,
        },
        Row {
            name: "no marker after its safe age",
            reply: "$-1\r\n",
            later: 86_400,
            want: Settlement::Expired,
            open: 0,
        },
    ];
    for row in rows {
        run(|handle, timer| async move {
            let script = Arc::new(Mutex::new(Usage {
                drop_at_exec: true,
                get: Some(row.reply),
                ..Usage::default()
            }));
            let fake = usage_fake(&handle, &script);
            let store = store(&handle, &timer, &[fake.address.port()], TIMEOUTS, false).await;
            let now = Arc::new(AtomicI64::new(USAGE_NOW));
            let sink = sink_of(Arc::into_inner(store).unwrap(), &now);
            let got = sink.export(&one_use(), 0).await;
            let Err(UsageError::Lost(attempt)) = got else {
                panic!("{}: the answer was not lost: {got:?}", row.name);
            };
            now.fetch_add(row.later, Ordering::SeqCst);
            // until the connection is back the read does not reach the server
            let started = std::time::Instant::now();
            let settled = loop {
                let settled = sink.settle(attempt).await;
                if script.lock().unwrap().gets > 0 {
                    break settled;
                }
                assert!(started.elapsed() < Duration::from_secs(60), "{}", row.name);
                sr_rt::yield_now().await;
            };
            assert_eq!(settled, row.want, "{}", row.name);
            assert_eq!(sink.open_attempts(), row.open, "{}", row.name);
            drop(sink);
            fake.stop().await;
        });
    }
}

/// A batch whose answer was lost and cannot be settled: `onExhausted: drop` gives it up and the sink forgets its
/// attempt, `keep` holds both for the next flush.
#[test]
fn a_lost_batch_given_up_leaves_no_attempt_in_the_sink() {
    struct Row {
        name: &'static str,
        on_exhausted: OnExhausted,
        dropped: i64,
        owed: i64,
        open: usize,
    }
    let rows = [
        Row {
            name: "drop",
            on_exhausted: OnExhausted::Drop,
            dropped: 1,
            owed: 0,
            open: 0,
        },
        Row {
            name: "keep",
            on_exhausted: OnExhausted::Keep,
            dropped: 0,
            owed: 1,
            open: 1,
        },
    ];
    for row in rows {
        let script = Usage {
            drop_at_exec: true,
            get: Some(WRONG_TYPE),
            ..Usage::default()
        };
        flush_once(row.name, script, row.on_exhausted, |flusher, sink, _| {
            assert_eq!(flusher.stats().dropped(), row.dropped, "{}", row.name);
            assert_eq!(flusher.owed_count(), row.owed, "{}", row.name);
            assert_eq!(sink.open_attempts(), row.open, "{}", row.name);
        });
    }
}

/// One flush of one use through the core's flusher, with up to three tries.
fn flush_once(
    name: &'static str,
    script: Usage,
    on_exhausted: OnExhausted,
    check: impl FnOnce(&Flusher, &ValkeyUsageSink, &Usage),
) {
    run(|handle, timer| async move {
        let script = Arc::new(Mutex::new(script));
        let fake = usage_fake(&handle, &script);
        let store = store(&handle, &timer, &[fake.address.port()], TIMEOUTS, false).await;
        let now = Arc::new(AtomicI64::new(USAGE_NOW));
        let sink = sink_of(Arc::into_inner(store).unwrap(), &now);
        let ledger = Arc::new(UsageLedger::new());
        let held = ledger.retain("s", std::iter::once("a"));
        held.count("a", USAGE_NOW);
        let mut settings = FlushSettings::default();
        settings.retry.max_attempts = 3;
        settings.retry.on_exhausted = on_exhausted;
        let flusher = Flusher::new(
            "usage",
            ledger,
            Arc::<ValkeyUsageSink>::clone(&sink) as Arc<dyn UsageSink>,
            settings,
            Arc::clone(&timer),
        );
        let waiter = Gate::new();
        waiter.tick();
        waiter.tick();
        flusher.flush(&*waiter).await;
        check(&flusher, &sink, &script.lock().unwrap());
        assert!(!name.is_empty());
        drop((held, flusher, sink));
        fake.stop().await;
    });
}

/// A transaction is never sent again by the client, and the flusher sends it again only when the store says it was not
/// applied: each use is counted by the server once, in an hourly and in a daily counter.
#[test]
fn a_use_is_never_counted_twice() {
    struct Row {
        name: &'static str,
        script: Usage,
        /// `HINCRBY`s the server applied, and `EXEC`s it got.
        applied: usize,
        execs: usize,
        written: i64,
        dropped: i64,
    }
    let no_perm = |what: &'static str| -> &'static str {
        match what {
            "multi" => "-NOPERM this user has no permissions to run the 'multi' command\r\n",
            "set" => "-NOPERM this user has no permissions to run the 'set' command\r\n",
            _ => "-READONLY You can't write against a read only replica.\r\n",
        }
    };
    let rows = [
        Row {
            name: "the connection is lost after EXEC: the marker says applied",
            script: Usage {
                drop_at_exec: true,
                ..Usage::default()
            },
            applied: 2,
            execs: 1,
            written: 1,
            dropped: 0,
        },
        Row {
            name: "MULTI refused: the commands ran one by one",
            script: Usage {
                multi: Some(no_perm("multi")),
                ..Usage::default()
            },
            applied: 2,
            execs: 1,
            written: 0,
            dropped: 1,
        },
        Row {
            name: "MULTI and SET refused: no send without the marker",
            script: Usage {
                multi: Some(no_perm("multi")),
                marker: Some(no_perm("set")),
                ..Usage::default()
            },
            applied: 2,
            execs: 1,
            written: 0,
            dropped: 1,
        },
        Row {
            name: "SET refused: the aborted transaction goes again without the marker",
            script: Usage {
                marker: Some(no_perm("set")),
                ..Usage::default()
            },
            applied: 2,
            execs: 2,
            written: 1,
            dropped: 0,
        },
    ];
    for row in rows {
        flush_once(
            row.name,
            row.script,
            OnExhausted::Keep,
            |flusher, _, seen| {
                assert_eq!(
                    (
                        seen.applied,
                        seen.execs,
                        flusher.stats().written(),
                        flusher.stats().dropped(),
                        flusher.owed_count()
                    ),
                    (row.applied, row.execs, row.written, row.dropped, 0),
                    "{}",
                    row.name
                );
            },
        );
    }
}

/// A write on a read-only endpoint is the typed error, sent once: no retry loop.
#[test]
fn a_write_on_a_replica_is_the_read_only_error_and_is_not_retried() {
    let script = Usage {
        count: Some("-READONLY You can't write against a read only replica.\r\n"),
        ..Usage::default()
    };
    run(|handle, timer| async move {
        let script = Arc::new(Mutex::new(script));
        let fake = usage_fake(&handle, &script);
        let store = store(&handle, &timer, &[fake.address.port()], TIMEOUTS, false).await;
        let sink = sink_of(
            Arc::into_inner(store).unwrap(),
            &Arc::new(AtomicI64::new(USAGE_NOW)),
        );
        let got = sink.export(&one_use(), 0).await;
        assert_eq!(got, Err(UsageError::ReadOnly));
        assert_eq!(script.lock().unwrap().execs, 1);
        assert_eq!(sink.read_only_refusals(), 1);
        drop(sink);
        fake.stop().await;
    });
}

/// Where lookups go with replica preference (GLIDE): the standalone client sends every pipeline to the primary
/// (`standalone_client.rs` `send_pipeline`), the cluster client sends a pipeline of reads to a replica of the slot.
#[test]
fn replica_preference_moves_the_lookups_of_a_cluster_only() {
    for (name, cluster, atomic) in [
        ("standalone, transaction", false, ""),
        ("standalone, plain", false, ", atomic: false"),
        ("cluster, transaction", true, ""),
        ("cluster, plain", true, ", atomic: false"),
    ] {
        run(|handle, timer| async move {
            let ports = Arc::new(OnceLock::<(u16, u16)>::new());
            let node = |replica: bool| {
                let ports = Arc::clone(&ports);
                let conns: Mutex<BTreeMap<usize, Conn>> = Mutex::default();
                Fake::start(&handle, move |number, words| {
                    let (primary, second) = ports.get().copied().unwrap_or_default();
                    match words.first().map_or("", String::as_str) {
                        "INFO" if replica => support::send(&bulk("# Replication\r\nrole:slave\r\n")),
                        "CLUSTER" if cluster => support::send(&format!(
                            "*1\r\n*4\r\n:0\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:{primary}\r\n*2\r\n$9\r\n127.0.0.1\r\n:{second}\r\n"
                        )),
                        _ => {
                            let mut conns = conns.lock().unwrap_or_else(PoisonError::into_inner);
                            answer(
                                &Script::default(),
                                conns.entry(number).or_default(),
                                words,
                                None,
                            )
                        }
                    }
                })
            };
            let (primary, replica) = (node(false), node(true));
            ports
                .set((primary.address.port(), replica.address.port()))
                .unwrap();
            let options = GlideOptions {
                cluster,
                read_from: Some(ReadFrom::PreferReplica),
                ..GlideOptions::default()
            };
            let both = [primary.address.port(), replica.address.port()];
            let extra = format!("{TIMEOUTS}{atomic}");
            let store = connected(store_with(&handle, &timer, &both, &extra, &options).await).await;
            let got = store.round_trip(&store_support::members("k")).await;
            assert!(got.is_ok(), "{name}: {got:?}");
            let lookups = |fake: &Fake| {
                fake.log
                    .words()
                    .iter()
                    .filter(|w| w.starts_with("SMISMEMBER"))
                    .count()
            };
            assert_eq!(
                (lookups(&primary), lookups(&replica)),
                if cluster { (0, 1) } else { (1, 0) },
                "{name}"
            );
            store.close().await;
            primary.stop().await;
            replica.stop().await;
        });
    }
}
