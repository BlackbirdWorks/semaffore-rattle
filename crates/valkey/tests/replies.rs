//! What a lookup call does with the replies of a server (semaphore `TestProvider_ErrorRepliesAreNeverAnAnswer` and
//! the shape rows of `TestContainsFailures`), against a scripted server that speaks just enough RESP: an error
//! reply fails its own lookups only, never as an answer; a reply of a shape its command does not return fails the
//! whole call.
//!
//! The usage rows of semaffore's file come with the port of `usage.rs`.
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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use sr_config::SegmentsDocument;
use sr_core::poll::{Awaited, TimerWaiter};
use sr_core::segments::{
    CallBound, Command, ConnStates, SegmentSetup, Segments, Store, SystemTicker,
};
use sr_core::trace::Trace;
use sr_json::Value;
use sr_rt::{Handle, ThreadTimer, Timer};
use sr_rules::{SegmentLookup, SegmentState, SegmentStatus};
use sr_valkey::{slot_of, GlideOptions, ValkeyStore};
use store_support::{free_port, store_with};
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
const SILENT_TIMEOUTS: &str = ", lookupTimeout: 1s, timeouts: {connect: 1m, io: 1m}";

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
        let fake = Fake::start(&handle, move |number, words| {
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
        let settings = ", atomic: false, lookupTimeout: 500ms, timeouts: {connect: 1m, io: 1m}";
        let store = store(&handle, &timer, &[fake.address.port()], settings, false).await;
        let commands = store_support::members("k");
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
