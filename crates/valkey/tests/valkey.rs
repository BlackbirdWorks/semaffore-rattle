//! Rows against a real Valkey (semaffore `tests/valkey.rs`). semaffore starts containers of its own; a test here
//! cannot start a process, so the servers are named by variables and a row whose server is not named is skipped:
//!
//! - `SR_VALKEY_ADDR=127.0.0.1:<port>`: a standalone primary the rows may empty;
//! - `SR_VALKEY_REPLICA=127.0.0.1:<port>`: its read-only replica;
//! - `SR_VALKEY_CLUSTER=127.0.0.1:<port>,...`: the primaries of a cluster the rows may empty;
//! - `SR_VALKEY_VICTIM=127.0.0.1:<port>` and `SR_VALKEY_VICTIM_ID`: a standalone server and its container, which the
//!   rows stop and pause;
//! - `SR_VALKEY_CLUSTER_VICTIM_ID`: the container of the second node of the cluster (its node timeout long).
//!
//! The rows share the servers, so one runs at a time and each starts from an empty server with the default user.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use sr_config::{Layout as SetLayout, MissingKey, SegmentsDocument};
use sr_core::flush::{FlushSettings, Flusher, OnExhausted, RetrySettings};
use sr_core::poll::{Check, Class, TimerWaiter, Waiter};
use sr_core::segments::{
    default_key, meta_key, CallBound, Command, ConnStates, MetaRead, ProbePlan, ProbeSegment,
    Reply, SegmentSetup, Segments, SnapshotProbe, Store, SystemTicker,
};
use sr_core::source::BoxFuture;
use sr_core::trace::Trace;
use sr_core::usage::{AttemptId, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink};
use sr_json::Value;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{Handle, ThreadTimer, Timer};
use sr_rules::{SegmentLookup, SegmentState, SegmentStatus};
use sr_valkey::client::{Cluster, ClusterSettings, Connection, Credentials, Pipeline, Settings};
use sr_valkey::usage::{Layout, Retention, ValkeyUsageSink};
use sr_valkey::{slot_of, GlideOptions, ReadFrom, ValkeyStore, WriteError};
use store_support::store_with;

const ADDRESS: &str = "SR_VALKEY_ADDR";
const REPLICA: &str = "SR_VALKEY_REPLICA";
const CLUSTER: &str = "SR_VALKEY_CLUSTER";

/// 2099-12-31T23:59:59Z: far in the future, so no expiry removes a key under a row.
const NOW: i64 = 4_102_444_799;

const TIMEOUTS: &str =
    ", retry: {attempts: 1}, lookupTimeout: 2s, timeouts: {connect: 5s, io: 10s}";

static SERIAL: Mutex<()> = Mutex::new(());

const DEFS: &str = "segments:
  - {name: s, connection: v, mode: lookup}
  - {name: k, connection: v, mode: lookup, layout: keys}
  - {name: gone, connection: v, mode: lookup, missingKey: unknown, onError: unknown}
  - {name: snap, connection: v, mode: snapshot, version: {key: snap-version}}
  - {name: err-member, connection: v, mode: lookup, onError: member}
  - {name: err-unknown, connection: v, mode: lookup, onError: unknown}
";

/// The ports named by the variable, `None` (with a line that says so) when it names none.
fn ports(variable: &str) -> Option<Vec<u16>> {
    let ports = std::env::var(variable).ok().and_then(|list| {
        list.split(',')
            .map(|a| a.strip_prefix("127.0.0.1:")?.parse::<u16>().ok())
            .collect::<Option<Vec<_>>>()
    });
    if ports.is_none() {
        eprintln!("skipped: set {variable}=127.0.0.1:<port> to run against a real Valkey");
    }
    ports
}

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle, Arc<dyn Timer>) -> F) {
    support::run(|handle| body(handle, Arc::new(ThreadTimer::new().unwrap())));
}

/// The row's own connection to one server, in the place of `valkey-cli`.
struct Server {
    handle: Handle,
    timer: Arc<dyn Timer>,
    port: u16,
}

/// A reply as `valkey-cli` prints it.
fn printed(value: &sr_resp::Value) -> String {
    use sr_resp::Value as Resp;
    match value {
        Resp::Simple(bytes) | Resp::Bulk(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Resp::Integer(n) => n.to_string(),
        Resp::Double(n) => n.to_string(),
        Resp::Array(items) | Resp::Set(items) => {
            items.iter().map(printed).collect::<Vec<_>>().join("\n")
        }
        Resp::Verbatim { data, .. } => String::from_utf8_lossy(data).into_owned(),
        Resp::Map(pairs) => pairs
            .iter()
            .flat_map(|(key, value)| [printed(key), printed(value)])
            .collect::<Vec<_>>()
            .join("\n"),
        Resp::Null => String::new(),
        other => format!("{other:?}"),
    }
}

impl Server {
    fn at(handle: &Handle, timer: &Arc<dyn Timer>, port: u16) -> Self {
        Self {
            handle: handle.clone(),
            timer: Arc::clone(timer),
            port,
        }
    }

    /// The server emptied, its counters and its default user as new.
    async fn fresh(handle: &Handle, timer: &Arc<dyn Timer>, port: u16) -> Self {
        let server = Self::at(handle, timer, port);
        server.reset().await;
        server
    }

    async fn reset(&self) {
        let all = [
            "ACL", "SETUSER", "default", "reset", "on", "nopass", "+@all", "~*", "&*",
        ];
        assert_eq!(self.cli(&all).await, "OK");
        assert_eq!(self.cli(&["FLUSHALL"]).await, "OK");
        assert_eq!(self.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
    }

    async fn cli(&self, words: &[&str]) -> String {
        self.session(&[words]).await.join("\n")
    }

    /// The commands on one connection.
    async fn session(&self, commands: &[&[&str]]) -> Vec<String> {
        let settings = Settings::new("127.0.0.1".to_owned(), self.port);
        let connection = Connection::connect(&self.handle, Arc::clone(&self.timer), &settings)
            .await
            .unwrap();
        let mut pipeline = Pipeline::new();
        for words in commands {
            pipeline.cmd(words[0]);
            for word in &words[1..] {
                pipeline.arg(word);
            }
        }
        let replies = connection.send(&pipeline).await.unwrap();
        connection.close().await;
        replies.iter().map(printed).collect()
    }

    /// Calls the server has counted for a command (`INFO commandstats`).
    async fn calls(&self, command: &str) -> u64 {
        let info = self.cli(&["INFO", "commandstats"]).await;
        let prefix = format!("cmdstat_{command}:calls=");
        info.lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .and_then(|rest| rest.split(',').next())
            .and_then(|count| count.parse().ok())
            .unwrap_or(0)
    }

    /// Waits until the replica has a write made now.
    async fn replicated(&self) {
        let replies = self
            .session(&[
                &["SET", "__sr_wait_sync", "1"],
                &["DEL", "__sr_wait_sync"],
                &["WAIT", "1", "9000"],
            ])
            .await;
        assert_eq!(replies, ["OK", "1", "1"], "WAIT barrier");
    }

    async fn store(&self, extra: &str, options: &GlideOptions) -> Arc<ValkeyStore> {
        connect(&self.handle, &self.timer, &[self.port], extra, options).await
    }
}

async fn connect(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    ports: &[u16],
    extra: &str,
    options: &GlideOptions,
) -> Arc<ValkeyStore> {
    let extra = format!("{TIMEOUTS}{extra}");
    let store = store_with(handle, timer, ports, &extra, options).await;
    assert!(store.wait_up(Duration::from_secs(30)).await, "{ports:?}");
    Arc::new(store)
}

fn segments(timer: &Arc<dyn Timer>, store: &Arc<ValkeyStore>, yaml: &str) -> Segments {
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
    let text = format!("apiVersion: semaphore/v1\nkind: Segments\n{yaml}");
    setup.build(&SegmentsDocument::from_yaml(&text).unwrap().segments)
}

async fn state(segments: &Segments, name: &str, id: &str) -> (SegmentState, bool) {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    let subject = Value::String(id.to_owned());
    (
        got.state(name, Some(&subject)),
        got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
    )
}

fn set_key(name: &str) -> String {
    default_key("", name, SetLayout::Set)
}

/// The watcher's clock of a row.
struct Watch(u64);

impl Watch {
    async fn tick(&mut self, segments: &Segments) -> usize {
        let due = segments.watch_due("v", Duration::from_secs(self.0), &mut |_| Duration::ZERO);
        self.0 += 6;
        segments.watch_pass("v", due).await
    }

    async fn pass(&mut self, segments: &Segments) -> usize {
        segments.follow_meta().await + self.tick(segments).await + segments.refresh().await
    }
}

#[test]
fn a_declared_store_looks_up_both_layouts_on_a_real_server() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        for atomic in [", atomic: true", ", atomic: false"] {
            let store = server.store(atomic, &GlideOptions::default()).await;
            let (set, member) = ("sr-smoke:set".to_owned(), "sr-smoke:keys:alice".to_owned());
            let write = [
                vec!["SADD".to_owned(), set.clone(), "alice".to_owned()],
                vec!["SET".to_owned(), member.clone(), "1".to_owned()],
            ];
            assert_eq!(store.transaction(&write).await.unwrap(), vec![None, None]);
            let commands = [
                Command::Members {
                    key: set.clone(),
                    ids: vec!["alice".to_owned(), "nobody".to_owned()],
                },
                Command::Exists { key: set.clone() },
                Command::Exists {
                    key: member.clone(),
                },
                Command::Exists {
                    key: "sr-smoke:keys:nobody".to_owned(),
                },
            ];
            let got = store.round_trip(&commands).await.unwrap();
            let want = [
                Ok(Reply::Flags(vec![true, false])),
                Ok(Reply::Exists(true)),
                Ok(Reply::Exists(true)),
                Ok(Reply::Exists(false)),
            ];
            assert_eq!(got, want, "{atomic}");
            let members = store.members(&set).await.unwrap().unwrap();
            assert_eq!(
                members.into_iter().collect::<Vec<_>>(),
                ["alice"],
                "{atomic}"
            );
            assert_eq!(store.size(&set).await, Ok(Some(1)), "{atomic}");
            assert!(store.version(&member).await.unwrap().is_some(), "{atomic}");
            store.close().await;
        }
    });
}

#[test]
fn lookup_set_keys_and_missing_key() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("s"), "alice"]).await;
        server.cli(&["SET", "semaphore:segment:k:alice", "1"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, DEFS);
        for (name, id, want) in [
            ("s", "alice", SegmentState::Member),
            ("s", "bob", SegmentState::NotMember),
            ("k", "alice", SegmentState::Member),
            ("k", "bob", SegmentState::NotMember),
            // the set `gone` has no key and says missingKey unknown: unknown, healthy
            ("gone", "alice", SegmentState::Unknown),
        ] {
            assert_eq!(
                state(&segments, name, id).await,
                (want, false),
                "{name} {id}"
            );
        }
        store.close().await;
    });
}

#[test]
fn snapshot_loads_and_a_version_bump_reloads() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let key = set_key("snap");
        server.cli(&["SADD", &key, "alice"]).await;
        server.cli(&["SET", "snap-version", "1"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, DEFS);
        let mut watch = Watch(6);
        assert_eq!(segments.follow_meta().await, 0);
        assert_eq!(segments.refresh().await, 0);
        assert_eq!(
            state(&segments, "snap", "alice").await.0,
            SegmentState::Member
        );
        assert_eq!(
            state(&segments, "snap", "bob").await.0,
            SegmentState::NotMember
        );
        server.cli(&["SADD", &key, "bob"]).await;
        // same version: not reloaded
        assert_eq!(watch.tick(&segments).await, 0);
        assert_eq!(
            state(&segments, "snap", "bob").await.0,
            SegmentState::NotMember
        );
        server.cli(&["SET", "snap-version", "2"]).await;
        assert_eq!(watch.tick(&segments).await, 0);
        assert_eq!(
            state(&segments, "snap", "bob").await.0,
            SegmentState::Member
        );
        assert_eq!(segments.stats().snapshot_loads, 2);
        store.close().await;
    });
}

/// A declared `version.key` is read by the watcher in one pipelined call with the metadata, for a snapshot (the set is
/// pulled again) and for a lookup (the cached answers are dropped); a key that is gone is a change once.
#[test]
fn declared_version_keys_are_followed_through_the_watcher_call() {
    const YAML: &str = "segments:
  - {name: snap, connection: v, mode: snapshot, version: {key: snap-version, interval: 1s}}
  - {name: look, connection: v, mode: lookup, lru: {hold: false}, version: {key: look-version, interval: 1s}}
  - {name: plain, connection: v, mode: lookup}
";
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let (snap, look) = (set_key("snap"), set_key("look"));
        server.cli(&["SADD", &snap, "alice"]).await;
        server.cli(&["SADD", &look, "alice"]).await;
        server.cli(&["SET", "snap-version", "1"]).await;
        server.cli(&["SET", "look-version", "1"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, YAML);
        let mut watch = Watch(0);
        assert_eq!(segments.follow_meta().await, 0);
        assert_eq!(segments.refresh().await, 0);
        assert_eq!(watch.tick(&segments).await, 0);
        assert_eq!(
            state(&segments, "snap", "alice").await.0,
            SegmentState::Member
        );
        assert_eq!(
            state(&segments, "look", "alice").await.0,
            SegmentState::Member
        );
        server.cli(&["SREM", &snap, "alice"]).await;
        server.cli(&["SADD", &snap, "bob"]).await;
        server.cli(&["SREM", &look, "alice"]).await;
        server.cli(&["SET", "snap-version", "2"]).await;
        // the lookup answer is cached until its version moves
        assert_eq!(
            state(&segments, "look", "alice").await.0,
            SegmentState::Member
        );
        server.cli(&["SET", "look-version", "2"]).await;
        assert_eq!(watch.tick(&segments).await, 0);
        assert_eq!(
            state(&segments, "snap", "bob").await.0,
            SegmentState::Member
        );
        assert_eq!(
            state(&segments, "snap", "alice").await.0,
            SegmentState::NotMember
        );
        assert_eq!(
            state(&segments, "look", "alice").await.0,
            SegmentState::NotMember
        );
        assert_eq!(segments.stats().snapshot_loads, 2);
        // the version key is deleted: a change, once
        server.cli(&["SADD", &look, "alice"]).await;
        server.cli(&["DEL", "look-version"]).await;
        assert_eq!(watch.tick(&segments).await, 0);
        assert_eq!(
            state(&segments, "look", "alice").await.0,
            SegmentState::Member
        );
        store.close().await;
    });
}

#[test]
fn one_round_trip_for_three_mixed_segments_and_the_server_agrees() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("s"), "alice"]).await;
        server.cli(&["SET", "semaphore:segment:k:alice", "1"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(server.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
        let got = segments
            .prefetch_traced(
                &[("s", "alice"), ("k", "alice"), ("gone", "alice")],
                &Trace::off(),
            )
            .await;
        let subject = Value::String("alice".to_owned());
        assert_eq!(got.state("s", Some(&subject)), SegmentState::Member);
        assert_eq!(got.state("k", Some(&subject)), SegmentState::Member);
        assert_eq!(got.state("gone", Some(&subject)), SegmentState::Unknown);
        let stats = segments.stats();
        assert_eq!(stats.round_trips, 1);
        // SMISMEMBER for `s` and `gone`; EXISTS for `k` and for the key of `gone`
        assert_eq!((stats.members_commands, stats.exists_commands), (2, 2));
        assert_eq!(
            (
                server.calls("smismember").await,
                server.calls("exists").await
            ),
            (2, 2)
        );
        // `atomic` unset is on: the call is ONE MULTI ... EXEC
        assert_eq!(
            (server.calls("multi").await, server.calls("exec").await),
            (1, 1)
        );
        store.close().await;
    });
}

#[test]
fn atomic_false_sends_no_transaction() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("s"), "alice"]).await;
        let store = server
            .store(", atomic: false", &GlideOptions::default())
            .await;
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(state(&segments, "s", "alice").await.0, SegmentState::Member);
        assert_eq!(
            (server.calls("multi").await, server.calls("exec").await),
            (0, 0)
        );
        store.close().await;
    });
}

#[test]
fn write_errors_are_classified_by_the_reply_code_of_a_real_server() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SET", "plain", "x"]).await;
        server.cli(&["ACL", "SETUSER", "default", "-set"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let command = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
        assert_eq!(
            store
                .transaction(&[
                    command(&["HINCRBY", "h", "f", "1"]),
                    command(&["SET", "m", "v"])
                ])
                .await,
            Err(WriteError::Refused {
                code: "NOPERM".to_owned(),
                command: Some("set".to_owned())
            }),
            "the marker command alone"
        );
        assert_eq!(
            server.cli(&["HGET", "h", "f"]).await,
            "",
            "nothing was applied"
        );
        assert_eq!(
            store
                .transaction(&[
                    command(&["HINCRBY", "h", "g", "1"]),
                    command(&["HINCRBY", "plain", "f", "1"]),
                    command(&["HINCRBY", "h", "g", "1"])
                ])
                .await,
            Ok(vec![None, Some("WRONGTYPE".to_owned()), None]),
            "a command refused inside an applied EXEC is its own reply; the others are applied"
        );
        assert_eq!(server.cli(&["HGET", "h", "g"]).await, "2");
        assert_eq!(
            store.transaction(&[command(&["NOSUCHCOMMAND", "x"])]).await,
            Err(WriteError::Refused {
                code: "ERR".to_owned(),
                command: None
            })
        );
        server.cli(&["ACL", "SETUSER", "default", "-get"]).await;
        assert_eq!(
            store.get("plain").await,
            Err(WriteError::Refused {
                code: "NOPERM".to_owned(),
                command: Some("get".to_owned())
            })
        );
        store.close().await;
        server.reset().await;
    });
}

fn usage_sink(store: Arc<ValkeyStore>, retention: Retention) -> ValkeyUsageSink {
    ValkeyUsageSink::new(
        Arc::into_inner(store).unwrap(),
        Layout::new("").unwrap(),
        retention,
        Box::new(|| NOW),
        "row",
    )
}

fn record(set: &str, flag: &str, count: i64, last_used: i64) -> UsageRecord {
    UsageRecord {
        flag_set: set.to_owned(),
        flag: flag.to_owned(),
        count,
        last_used,
    }
}

/// Every key one chunk leaves, byte for byte, with its value and expiry (semaphore `usagekit/layout`, `buildOps`).
#[test]
fn the_keys_of_one_chunk_are_the_layout() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let sink = usage_sink(store, Retention::default());
        assert_eq!(sink.export(&[record("s", "a", 2, NOW)], 0).await, Ok(()));
        let mut keys: Vec<String> = server
            .cli(&["KEYS", "*"])
            .await
            .lines()
            .map(str::to_owned)
            .collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "semaphore:usage:v1:retention",
                "semaphore:usage:v1:{s}:d:2099-12-31",
                "semaphore:usage:v1:{s}:h:2099-12-31T23",
                "semaphore:usage:v1:{s}:last",
                "semaphore:usage:v1:{s}:m:row",
            ]
        );
        assert_eq!(
            server.cli(&["GET", "semaphore:usage:v1:retention"]).await,
            r#"{"updatedAt":"2099-12-31T23:59:59Z","hourlySeconds":604800,"dailySeconds":2592000,"lastUsedSeconds":31536000,"version":1}"#
        );
        assert_eq!(
            server.cli(&["TTL", "semaphore:usage:v1:retention"]).await,
            "-1"
        );
        assert_eq!(
            server.cli(&["GET", "semaphore:usage:v1:{s}:m:row"]).await,
            "row-1"
        );
        let ttl: i64 = server
            .cli(&["TTL", "semaphore:usage:v1:{s}:m:row"])
            .await
            .parse()
            .unwrap();
        assert!((7000..=7200).contains(&ttl), "{ttl}");
        // 2099-12-31T23:00:00Z + 1 h + 168 h, and 2099-12-31 + 1 d + 720 h
        for (key, expires) in [
            ("h:2099-12-31T23", NOW + 1 + 604_800),
            ("d:2099-12-31", NOW + 1 + 2_592_000),
            ("last", NOW + 31_536_000),
        ] {
            let key = format!("semaphore:usage:v1:{{s}}:{key}");
            assert_eq!(
                server.cli(&["EXPIRETIME", &key]).await,
                expires.to_string(),
                "{key}"
            );
        }
        assert_eq!(
            server
                .cli(&["HGETALL", "semaphore:usage:v1:{s}:d:2099-12-31"])
                .await,
            "a\n2"
        );
        drop(sink);
    });
}

#[test]
fn the_usage_sink_passes_the_rows_of_the_port() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let sink = usage_sink(store, Retention::default());
        assert_eq!(sink.kind(), "valkey");
        for batch in [
            vec![
                record("conformance-a", "one", 2, NOW),
                record("conformance-a", "two", 3, NOW),
            ],
            vec![record("conformance-a", "one", 5, NOW)],
            vec![record("conformance-b", "one", 7, NOW)],
        ] {
            assert_eq!(sink.export(&batch, 0).await, Ok(()), "{batch:?}");
        }
        for (set, flag, want) in [
            ("conformance-a", "one", "7"),
            ("conformance-a", "two", "3"),
            ("conformance-b", "one", "7"),
        ] {
            let key = format!("semaphore:usage:v1:{{{set}}}:d:2099-12-31");
            assert_eq!(
                server.cli(&["HGET", &key, flag]).await,
                want,
                "{set} {flag}"
            );
        }
        assert_eq!(sink.export(&[], 0).await, Ok(()));
        drop(sink);
    });
}

/// `ZADD ... GT`: an older record that arrives later never lowers the last use, and still counts in its own buckets.
#[test]
fn an_older_record_arriving_later_never_lowers_the_last_use_and_counts_in_its_own_hour() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let sink = usage_sink(
            server.store("", &GlideOptions::default()).await,
            Retention::default(),
        );
        sink.export(&[record("s", "a", 2, NOW - 100)], 0)
            .await
            .unwrap();
        // 22:36:39, an hour earlier
        sink.export(&[record("s", "a", 3, NOW - 5000)], 0)
            .await
            .unwrap();
        assert_eq!(
            server
                .cli(&["ZSCORE", "semaphore:usage:v1:{s}:last", "a"])
                .await,
            (NOW - 100).to_string()
        );
        for (key, want) in [
            ("semaphore:usage:v1:{s}:h:2099-12-31T23", "2"),
            ("semaphore:usage:v1:{s}:h:2099-12-31T22", "3"),
            ("semaphore:usage:v1:{s}:d:2099-12-31", "5"),
        ] {
            assert_eq!(server.cli(&["HGET", key, "a"]).await, want, "{key}");
        }
        drop(sink);
    });
}

/// Go `buildOps`: `ZREMRANGEBYSCORE` prunes what is older than the retention, `EXPIREAT` of now plus the retention;
/// a last-use retention of zero is `PERSIST` and nothing is pruned; a bucket kind that is off writes no key.
#[test]
fn retention_prunes_persists_and_the_switches_turn_buckets_off() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let year: i64 = 31_536_000;
        let old = NOW - year - 100;
        let sink_of = |retention: Retention| {
            let server = &server;
            async move { usage_sink(server.store("", &GlideOptions::default()).await, retention) }
        };
        let sink = sink_of(Retention::default()).await;
        sink.export(
            &[record("a", "old", 1, old), record("a", "new", 1, NOW - 1)],
            0,
        )
        .await
        .unwrap();
        let last = "semaphore:usage:v1:{a}:last";
        assert_eq!(server.cli(&["ZSCORE", last, "old"]).await, "", "pruned");
        assert_eq!(
            server.cli(&["ZSCORE", last, "new"]).await,
            (NOW - 1).to_string()
        );
        assert_eq!(
            server.cli(&["EXPIRETIME", last]).await,
            (NOW + year).to_string()
        );
        drop(sink);
        let sink = sink_of(Retention {
            last_used: Duration::ZERO,
            ..Retention::default()
        })
        .await;
        sink.export(&[record("a", "old", 1, old)], 0).await.unwrap();
        assert_eq!(server.cli(&["ZSCORE", last, "old"]).await, old.to_string());
        assert_eq!(server.cli(&["TTL", last]).await, "-1", "no expiry");
        drop(sink);
        let hourly_off = sink_of(Retention {
            hourly: Duration::ZERO,
            ..Retention::default()
        })
        .await;
        hourly_off
            .export(&[record("h", "a", 1, NOW)], 0)
            .await
            .unwrap();
        assert_eq!(
            server.cli(&["KEYS", "semaphore:usage:v1:{h}:h:*"]).await,
            ""
        );
        assert_eq!(
            server.cli(&["KEYS", "semaphore:usage:v1:{h}:d:*"]).await,
            "semaphore:usage:v1:{h}:d:2099-12-31"
        );
        drop(hourly_off);
        let daily_off = sink_of(Retention {
            daily: Duration::ZERO,
            ..Retention::default()
        })
        .await;
        daily_off
            .export(&[record("d", "a", 1, NOW)], 0)
            .await
            .unwrap();
        assert_eq!(
            server.cli(&["KEYS", "semaphore:usage:v1:{d}:d:*"]).await,
            ""
        );
        assert_eq!(
            server.cli(&["KEYS", "semaphore:usage:v1:{d}:h:*"]).await,
            "semaphore:usage:v1:{d}:h:2099-12-31T23"
        );
        drop(daily_off);
    });
}

/// A sink that refuses until it is opened, as a store that is down.
struct Shut {
    inner: ValkeyUsageSink,
    open: AtomicBool,
}

impl UsageSink for Shut {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        if self.open.load(Ordering::SeqCst) {
            self.inner.export(records, index)
        } else {
            Box::pin(async { Err(UsageError::Unavailable) })
        }
    }

    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        self.inner.settle(attempt)
    }
}

struct NoWait;

impl Waiter for NoWait {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Go queues one event for each drain: three drains in three hours while the store refuses are three hour buckets
/// with their own counts once it accepts, and one day bucket with the sum.
#[test]
fn counts_owed_over_three_hours_land_in_three_hour_buckets() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let shut = Arc::new(Shut {
            inner: usage_sink(
                server.store("", &GlideOptions::default()).await,
                Retention::default(),
            ),
            open: AtomicBool::new(false),
        });
        let ledger = Arc::new(UsageLedger::new());
        let settings = FlushSettings {
            retry: RetrySettings {
                max_attempts: 1,
                on_exhausted: OnExhausted::Keep,
                ..RetrySettings::default()
            },
            ..FlushSettings::default()
        };
        let flusher = Flusher::new(
            "usage",
            Arc::clone(&ledger),
            Arc::clone(&shut) as Arc<dyn UsageSink>,
            settings,
            Arc::clone(&timer),
        );
        let held = ledger.retain("s", std::iter::once("a"));
        // 21:30:00, 22:30:00 and 23:30:00 of 2099-12-31
        for (at, uses) in [
            (4_102_435_800_i64, 2),
            (4_102_439_400, 1),
            (4_102_443_000, 4),
        ] {
            for _ in 0..uses {
                held.count("a", at);
            }
            flusher.flush(&NoWait).await;
            assert_eq!(
                server.cli(&["KEYS", "semaphore:usage:*"]).await,
                "",
                "refused"
            );
        }
        assert_eq!(flusher.owed_count(), 7);
        shut.open.store(true, Ordering::SeqCst);
        flusher.flush(&NoWait).await;
        assert_eq!(flusher.owed_count(), 0);
        assert_eq!(flusher.stats().dropped(), 0);
        for (hour, want) in [("21", "2"), ("22", "1"), ("23", "4")] {
            let key = format!("semaphore:usage:v1:{{s}}:h:2099-12-31T{hour}");
            assert_eq!(server.cli(&["HGET", &key, "a"]).await, want, "{key}");
        }
        assert_eq!(
            server
                .cli(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"])
                .await,
            "7"
        );
        drop((flusher, shut, held));
    });
}

const META_DEFS: &str = "segments:
  - {name: a, connection: v, mode: snapshot}
  - {name: b, connection: v, mode: snapshot}
  - {name: l, connection: v, mode: lookup, lru: {hold: false}}
";

async fn announce(server: &Server, name: &str, version: &str) {
    server
        .cli(&[
            "HSET",
            &meta_key("", name),
            "version",
            version,
            "updatedAt",
            "2026-12-20T10:00:00Z",
            "layout",
            "set",
            "mode",
            "snapshot",
            "members",
            "1",
        ])
        .await;
}

#[test]
fn the_metadata_of_all_segments_is_one_pipelined_call_and_a_new_version_pulls() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        for name in ["a", "b", "l"] {
            server.cli(&["SADD", &set_key(name), "alice"]).await;
            announce(&server, name, "1").await;
        }
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, META_DEFS);
        assert_eq!(server.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
        let mut watch = Watch(0);
        assert_eq!(segments.follow_meta().await, 0);
        assert_eq!(segments.refresh().await, 0);
        assert_eq!(watch.tick(&segments).await, 0);
        // three keys, ONE call of the relay for each read, two reads; no transaction around them
        assert_eq!(segments.stats().meta_reads, 2);
        assert_eq!(server.calls("hmget").await, 6);
        assert_eq!(server.calls("multi").await, 0);
        assert_eq!(segments.stats().snapshot_loads, 2);
        let status = segments.meta_of("a").unwrap();
        assert_eq!(
            (status.meta.version, status.meta.members),
            (Some(1), Some(1))
        );
        assert!(!status.stale);
        server.cli(&["SADD", &set_key("a"), "bob"]).await;
        assert_eq!(state(&segments, "l", "alice").await.0, SegmentState::Member);
        let trips = segments.stats().round_trips;
        watch.pass(&segments).await;
        assert_eq!(segments.stats().snapshot_loads, 2);
        assert_eq!(state(&segments, "l", "alice").await.0, SegmentState::Member);
        assert_eq!(segments.stats().round_trips, trips);
        assert_eq!(
            state(&segments, "a", "bob").await.0,
            SegmentState::NotMember
        );
        announce(&server, "a", "2").await;
        server.cli(&["SREM", &set_key("l"), "alice"]).await;
        announce(&server, "l", "2").await;
        watch.pass(&segments).await;
        assert_eq!(segments.stats().snapshot_loads, 3);
        assert_eq!(state(&segments, "a", "bob").await.0, SegmentState::Member);
        assert_eq!(
            state(&segments, "l", "alice").await.0,
            SegmentState::NotMember
        );
        assert_eq!(segments.stats().round_trips, trips + 1);
        // a key of another kind is read as no metadata; the snapshot is then read at every refresh
        server.cli(&["DEL", &meta_key("", "b")]).await;
        server.cli(&["SET", &meta_key("", "b"), "x"]).await;
        let loads = segments.stats().snapshot_loads;
        assert_eq!(watch.pass(&segments).await, 0);
        assert_eq!(watch.pass(&segments).await, 0);
        assert_eq!(segments.stats().snapshot_loads, loads + 2);
        assert_eq!(segments.meta_of("b"), None);
        store.close().await;
    });
}

#[test]
fn a_user_without_hmget_turns_the_following_off() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("a"), "alice"]).await;
        announce(&server, "a", "1").await;
        server.cli(&["ACL", "SETUSER", "default", "-hmget"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, META_DEFS);
        let mut watch = Watch(6);
        assert_eq!(watch.pass(&segments).await, 0);
        assert_eq!(segments.stats().meta_reads, 1);
        let loads = segments.stats().snapshot_loads;
        assert_eq!(watch.pass(&segments).await, 0);
        assert_eq!(segments.stats().meta_reads, 1);
        assert_eq!(segments.stats().snapshot_loads, loads + 2);
        assert_eq!(segments.meta_of("a"), None);
        assert_eq!(state(&segments, "a", "alice").await.0, SegmentState::Member);
        store.close().await;
        server.reset().await;
    });
}

#[test]
fn a_refused_transaction_falls_back_to_one_plain_call_and_is_tried_again() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server
            .cli(&["SADD", &set_key("s"), "alice", "bob", "carol"])
            .await;
        server
            .cli(&["ACL", "SETUSER", "default", "-multi", "-exec"])
            .await;
        // the user reaches the keys of the segments only: the try of the transaction must not need any other key
        server
            .cli(&["ACL", "SETUSER", "default", "resetkeys", "~semaphore:*"])
            .await;
        let options = GlideOptions {
            transaction_recheck: Some(Duration::from_millis(50)),
            ..GlideOptions::default()
        };
        let store = server.store("", &options).await;
        assert!(store.transaction_enabled());
        let segments = segments(&timer, &store, DEFS);
        segments.declare_uses();
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Member, false)
        );
        assert!(!store.transaction_enabled());
        let (smis, multi) = (
            server.calls("smismember").await,
            server.calls("multi").await,
        );
        let trips = segments.stats().round_trips;
        assert_eq!(
            state(&segments, "s", "bob").await,
            (SegmentState::Member, false)
        );
        assert_eq!(
            state(&segments, "s", "zed").await,
            (SegmentState::NotMember, false)
        );
        assert_eq!(segments.stats().round_trips, trips + 2);
        assert!(server.calls("smismember").await - smis >= 2);
        assert_eq!(server.calls("multi").await, multi);
        server
            .cli(&["ACL", "SETUSER", "default", "+multi", "+exec"])
            .await;
        let started = Instant::now();
        let mut n = 0_u32;
        while !store.transaction_enabled() {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "the transaction was not restored"
            );
            n += 1;
            assert_eq!(
                state(&segments, "s", &format!("x{n}")).await,
                (SegmentState::NotMember, false)
            );
        }
        assert!(store.transaction_tries() >= 1);
        let (multi, exec) = (server.calls("multi").await, server.calls("exec").await);
        assert_eq!(
            state(&segments, "s", "carol").await,
            (SegmentState::Member, false)
        );
        assert_eq!(
            (
                server.calls("multi").await - multi,
                server.calls("exec").await - exec
            ),
            (1, 1)
        );
        store.close().await;
        server.reset().await;
    });
}

#[test]
fn an_explicit_atomic_never_falls_back() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("s"), "alice"]).await;
        server
            .cli(&["ACL", "SETUSER", "default", "-multi", "-exec"])
            .await;
        let store = server
            .store(", atomic: true", &GlideOptions::default())
            .await;
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::NotMember, true)
        );
        assert!(store.transaction_enabled());
        store.close().await;
        server.reset().await;
    });
}

#[test]
fn a_refused_lookup_command_is_that_lookups_error_and_never_turns_the_transaction_off() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("s"), "alice"]).await;
        server
            .cli(&["ACL", "SETUSER", "default", "-smismember"])
            .await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(server.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
        for _ in 0..2 {
            assert_eq!(
                state(&segments, "s", "alice").await,
                (SegmentState::NotMember, true)
            );
            assert!(store.transaction_enabled());
        }
        assert_eq!(server.calls("multi").await, 2);
        assert_eq!(server.calls("exec").await, 2);
        assert_eq!(store.transaction_tries(), 0);
        store.close().await;
        server.reset().await;
    });
}

#[test]
fn a_replica_only_endpoint_serves_lookups_snapshots_and_one_round_trip() {
    let (Some(ports), Some(replicas)) = (ports(ADDRESS), ports(REPLICA)) else {
        return;
    };
    let _serial = serial();
    run(|handle, timer| async move {
        let primary = Server::fresh(&handle, &timer, ports[0]).await;
        let replica = Server::at(&handle, &timer, replicas[0]);
        primary.cli(&["SADD", &set_key("s"), "alice"]).await;
        primary
            .cli(&["SET", "semaphore:segment:k:alice", "1"])
            .await;
        let snap = set_key("snap");
        primary.cli(&["SADD", &snap, "alice"]).await;
        primary.cli(&["SET", "snap-version", "1"]).await;
        primary.replicated().await;
        let options = GlideOptions {
            read_only_endpoint: true,
            ..GlideOptions::default()
        };
        let store = replica.store("", &options).await;
        let segments = segments(&timer, &store, DEFS);
        for (name, id, want) in [
            ("s", "alice", SegmentState::Member),
            ("s", "bob", SegmentState::NotMember),
            ("k", "alice", SegmentState::Member),
            ("k", "bob", SegmentState::NotMember),
        ] {
            assert_eq!(
                state(&segments, name, id).await,
                (want, false),
                "{name} {id}"
            );
        }
        let mut watch = Watch(0);
        assert_eq!(segments.refresh().await, 0);
        assert_eq!(watch.tick(&segments).await, 0);
        assert_eq!(
            state(&segments, "snap", "bob").await.0,
            SegmentState::NotMember
        );
        primary.cli(&["SADD", &snap, "bob"]).await;
        primary.cli(&["SET", "snap-version", "2"]).await;
        primary.replicated().await;
        watch.tick(&segments).await;
        assert_eq!(
            state(&segments, "snap", "bob").await.0,
            SegmentState::Member
        );
        assert_eq!(replica.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
        assert_eq!(primary.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
        let trips = segments.stats().round_trips;
        let got = segments
            .prefetch_traced(
                &[("s", "carol"), ("k", "carol"), ("gone", "carol")],
                &Trace::off(),
            )
            .await;
        let subject = Value::String("carol".to_owned());
        assert_eq!(got.state("s", Some(&subject)), SegmentState::NotMember);
        assert_eq!(got.state("k", Some(&subject)), SegmentState::NotMember);
        assert_eq!(segments.stats().round_trips - trips, 1);
        assert_eq!(
            (
                replica.calls("smismember").await,
                replica.calls("exists").await,
                replica.calls("multi").await,
                replica.calls("exec").await,
            ),
            (2, 2, 1, 1)
        );
        // the primary served no lookup
        assert_eq!(
            (
                primary.calls("smismember").await,
                primary.calls("exists").await
            ),
            (0, 0)
        );
        store.close().await;
    });
}

#[test]
fn a_write_to_a_replica_is_the_typed_read_only_error_counted_and_not_retried() {
    let (Some(ports), Some(replicas)) = (ports(ADDRESS), ports(REPLICA)) else {
        return;
    };
    let _serial = serial();
    run(|handle, timer| async move {
        let primary = Server::fresh(&handle, &timer, ports[0]).await;
        primary.replicated().await;
        let replica = Server::at(&handle, &timer, replicas[0]);
        let options = GlideOptions {
            read_only_endpoint: true,
            ..GlideOptions::default()
        };
        let store = replica.store("", &options).await;
        for _ in 0..3 {
            let add = ["SADD", "semaphore:segment:s", "dora"]
                .map(str::to_owned)
                .to_vec();
            assert_eq!(store.transaction(&[add]).await, Err(WriteError::ReadOnly));
        }
        assert_eq!(store.read_only_refusals(), 3);
        for server in [&replica, &primary] {
            assert_eq!(
                server
                    .cli(&["SISMEMBER", "semaphore:segment:s", "dora"])
                    .await,
                "0"
            );
        }
        store.close().await;
    });
}

#[test]
fn a_replica_only_address_connects_read_only() {
    let (Some(ports), Some(replicas)) = (ports(ADDRESS), ports(REPLICA)) else {
        return;
    };
    let _serial = serial();
    run(|handle, timer| async move {
        let primary = Server::fresh(&handle, &timer, ports[0]).await;
        primary.cli(&["SADD", &set_key("s"), "alice"]).await;
        primary.replicated().await;
        let replica = Server::at(&handle, &timer, replicas[0]);
        // the plain options: found, read-only, serving
        let store = replica.store("", &GlideOptions::default()).await;
        assert!(store.read_only_endpoint(), "found read-only");
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Member, false)
        );
        let plain = primary.store("", &GlideOptions::default()).await;
        assert!(!plain.read_only_endpoint());
        store.close().await;
        plain.close().await;
    });
}

#[test]
fn a_standalone_client_reads_on_the_primary_and_writes_reach_it() {
    let (Some(ports), Some(replicas)) = (ports(ADDRESS), ports(REPLICA)) else {
        return;
    };
    let _serial = serial();
    run(|handle, timer| async move {
        let primary = Server::fresh(&handle, &timer, ports[0]).await;
        let key = set_key("s");
        primary.cli(&["SADD", &key, "alice"]).await;
        primary.cli(&["SET", "snap-version", "1"]).await;
        primary.cli(&["SADD", &set_key("snap"), "alice"]).await;
        primary.replicated().await;
        let replica = Server::at(&handle, &timer, replicas[0]);
        let options = GlideOptions {
            read_from: Some(ReadFrom::PreferReplica),
            ..GlideOptions::default()
        };
        let both = [ports[0], replicas[0]];
        let store = connect(&handle, &timer, &both, ", atomic: false", &options).await;
        let segments = segments(&timer, &store, DEFS);
        assert_eq!(replica.cli(&["CONFIG", "RESETSTAT"]).await, "OK");
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Member, false)
        );
        assert_eq!(
            state(&segments, "s", "bob").await,
            (SegmentState::NotMember, false)
        );
        assert_eq!(segments.refresh().await, 0);
        assert_eq!(
            state(&segments, "snap", "alice").await.0,
            SegmentState::Member
        );
        // GLIDE sends a batch to the primary also with replica preference
        assert_eq!(replica.calls("smismember").await, 0);
        // a write goes to the primary (never READONLY) and reaches the replica
        let add = ["SADD", &key, "dora"].map(str::to_owned).to_vec();
        assert_eq!(store.transaction(&[add]).await, Ok(vec![None]));
        primary.replicated().await;
        assert_eq!(replica.cli(&["SISMEMBER", &key, "dora"]).await, "1");
        store.close().await;
    });
}

#[test]
fn cluster_keys_in_different_slots_are_answered_in_one_call() {
    let Some(ports) = ports(CLUSTER) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        for port in &ports {
            let node = Server::at(&handle, &timer, *port);
            assert_eq!(node.cli(&["FLUSHALL"]).await, "OK");
        }
        let settings = ClusterSettings {
            seeds: vec![("127.0.0.1".to_owned(), ports[0])],
            node: Settings::new(String::new(), 0),
            lazy: false,
        };
        let writer = Cluster::connect(&handle, Arc::clone(&timer), settings)
            .await
            .unwrap();
        // the default set keys carry the name as hash tag: different names, different slots
        let names = ["alpha", "bravo", "charlie", "delta"];
        let slots: BTreeSet<u16> = names.iter().map(|n| slot_of(&set_key(n))).collect();
        assert!(slots.len() >= 3, "the names must fall in different slots");
        let mut defs = String::from("segments:\n");
        for name in names {
            let key = set_key(name);
            let mut add = Pipeline::new();
            add.cmd("SADD").arg(&key).arg("alice");
            let got = writer.send(slot_of(&key), &add).await.unwrap();
            assert_eq!(got, [sr_resp::Value::Integer(1)], "{name}");
            writeln!(defs, "  - {{name: {name}, connection: v, mode: lookup}}").unwrap();
        }
        writer.close().await;
        for atomic in ["", ", atomic: false"] {
            let options = GlideOptions {
                cluster: true,
                ..GlideOptions::default()
            };
            let store = connect(&handle, &timer, &ports, atomic, &options).await;
            let segments = segments(&timer, &store, &defs);
            let got = segments
                .prefetch_traced(&names.map(|n| (n, "alice")), &Trace::off())
                .await;
            let subject = Value::String("alice".to_owned());
            for name in names {
                assert_eq!(
                    got.state(name, Some(&subject)),
                    SegmentState::Member,
                    "{name}{atomic}"
                );
            }
            assert_eq!(segments.stats().round_trips, 1);
            // the usage keys of one flag set are of one slot: one transaction on the cluster
            drop(segments);
            let sink = usage_sink(store, Retention::default());
            assert_eq!(sink.export(&[record("s", "a", 1, NOW)], 0).await, Ok(()));
            drop(sink);
        }
    });
}

#[test]
fn the_updated_at_of_the_metadata_is_read_as_go_reads_it() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let key = meta_key("", "t");
        for (at, found) in [
            ("2026-12-20T10:00:00Z", true),
            ("2026-12-20T10:00:00.123456789+01:00", true),
            ("2026-12-20 10:00:00Z", false),
            ("2026-12-20t10:00:00Z", false),
            ("2026-12-20T10:00:00z", false),
            ("2026-12-20T10:00:00+0100", false),
            ("2026-12-20T10:00:00", false),
        ] {
            let fields = [
                "HSET",
                &key,
                "version",
                "1",
                "updatedAt",
                at,
                "layout",
                "set",
                "mode",
                "snapshot",
            ];
            server.cli(&fields).await;
            let read = store.metadata(std::slice::from_ref(&key)).await.unwrap();
            assert_eq!(
                matches!(read.first(), Some(MetaRead::Found(_))),
                found,
                "{at}"
            );
        }
        store.close().await;
    });
}

fn probed(name: &str, snapshot: bool, version_key: Option<&str>) -> ProbeSegment {
    ProbeSegment {
        name: name.to_owned(),
        layout: SetLayout::Set,
        key: format!("k:{name}"),
        missing: MissingKey::NotMember,
        snapshot,
        version_key: version_key.map(str::to_owned),
        meta_key: None,
    }
}

const NO_TRANSACTION: &str = "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)";

/// The name, the denied commands, the extra settings, the declared segments and the outcome.
type ProbeRow<'a> = (&'a str, &'a [&'a str], &'a str, &'a [ProbeSegment], Check);

#[test]
fn the_start_check_probes_the_commands_the_declared_segments_need() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::at(&handle, &timer, ports[0]);
        let lookup = probed("lookup", false, None);
        let snapshot = probed("snap", true, Some("k:snap:version"));
        let both = [lookup.clone(), snapshot.clone()];
        let looked = std::slice::from_ref(&lookup);
        let held = std::slice::from_ref(&snapshot);
        let unversioned = [probed("snap", true, None)];
        let passed = Check::Passed;
        let denied = |command| Check::Failed(Class::Permission, command);
        let other = Check::Failed(Class::Other, NO_TRANSACTION);
        let no_multi: &[&str] = &["-multi", "-exec"];
        let rows: [ProbeRow<'_>; 9] = [
            ("all allowed", &[], "", &both, passed),
            (
                "no SMISMEMBER with a set lookup",
                &["-smismember"],
                "",
                looked,
                denied("SMISMEMBER"),
            ),
            (
                "no SSCAN with a snapshot",
                &["-sscan"],
                "",
                held,
                denied("SSCAN"),
            ),
            ("no SSCAN with no snapshot", &["-sscan"], "", looked, passed),
            (
                "no GET with a declared version key",
                &["-get"],
                "",
                held,
                denied("GET"),
            ),
            (
                "no GET with no declared version key",
                &["-get"],
                "",
                &unversioned,
                passed,
            ),
            (
                "explicit atomic, no MULTI, a lookup",
                no_multi,
                ", atomic: true",
                looked,
                other,
            ),
            (
                "unset atomic, no MULTI, a lookup",
                no_multi,
                "",
                looked,
                passed,
            ),
            (
                "explicit atomic, no MULTI, a snapshot",
                no_multi,
                ", atomic: true",
                held,
                other,
            ),
        ];
        for (name, commands, extra, declared, want) in rows {
            server.reset().await;
            for command in commands {
                server.cli(&["ACL", "SETUSER", "default", command]).await;
            }
            let store = server.store(extra, &GlideOptions::default()).await;
            store.declare(&ProbePlan::of(declared));
            assert_eq!(store.probe().await, want, "{name}");
            store.close().await;
        }
        server.reset().await;
    });
}

#[test]
fn the_transaction_probe_runs_only_with_a_lookup_command() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server
            .cli(&["ACL", "SETUSER", "default", "-multi", "-exec"])
            .await;
        let store = server
            .store(", atomic: true", &GlideOptions::default())
            .await;
        store.declare(&ProbePlan {
            snapshots: vec![SnapshotProbe::Scan("k:snap".to_owned())],
            ..ProbePlan::default()
        });
        assert_eq!(store.probe().await, Check::Passed);
        store.declare(&ProbePlan {
            sets: vec![("k:set".to_owned(), false)],
            ..ProbePlan::default()
        });
        assert!(matches!(
            store.probe().await,
            Check::Failed(Class::Other, _)
        ));
        assert!(
            store.transaction_enabled(),
            "an explicit atomic never falls back"
        );
        store.close().await;
        server.reset().await;
    });
}

#[test]
fn the_start_check_turns_the_transaction_off_with_one_warning_when_atomic_is_unset() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server
            .cli(&["ACL", "SETUSER", "default", "-multi", "-exec"])
            .await;
        let lines = Arc::new(Capture::default());
        let options = GlideOptions {
            logger: Some(Logger::new(Format::Text, Level::Info, lines.clone())),
            ..GlideOptions::default()
        };
        let store = server.store("", &options).await;
        store.declare(&ProbePlan::of(&[probed("lookup", false, None)]));
        assert_eq!(store.probe().await, Check::Passed);
        assert_eq!(store.probe().await, Check::Passed);
        assert!(!store.transaction_enabled());
        assert_eq!(lines.lines_with("MULTI or EXEC permission"), 1);
        store.close().await;
        server.reset().await;
    });
}

#[test]
fn a_connection_that_no_segment_uses_is_not_used() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let store = server.store("", &GlideOptions::default()).await;
        assert_eq!(store.probe().await, Check::Failed(Class::NotUsed, ""));
        store.close().await;
    });
}

#[test]
fn the_start_check_classifies_a_refused_login_as_auth() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        // built at run time, never a literal
        let password = format!("auth-{}", std::process::id());
        assert_eq!(
            server
                .cli(&["CONFIG", "SET", "requirepass", &password])
                .await,
            "OK"
        );
        let mut got = Vec::new();
        for (name, sent) in [
            ("wrong password", Some(format!("{password}-wrong"))),
            ("no password", None),
            ("right password", Some(password.clone())),
        ] {
            let extra = match sent {
                Some(_) => ", password: {fromEnv: SR_ROW}",
                None => "",
            };
            let conn = store_support::connection(&ports[..1], &format!("{TIMEOUTS}{extra}"));
            let lookup = move |_: &str| sent.clone();
            let options = GlideOptions::default();
            let store = ValkeyStore::connect_with((&handle, &timer), "v", &conn, &options, &lookup)
                .await
                .unwrap();
            got.push((name, store.probe().await));
            store.close().await;
        }
        // the password is taken away before anything is asserted, so a failed row leaves the server open
        let mut settings = Settings::new("127.0.0.1".to_owned(), ports[0]);
        settings.credentials = Some(Credentials::new(None, password));
        let connection = Connection::connect(&handle, Arc::clone(&timer), &settings)
            .await
            .unwrap();
        let mut open = Pipeline::new();
        open.cmd("CONFIG").arg("SET").arg("requirepass").arg("");
        assert!(connection.send(&open).await.is_ok());
        connection.close().await;
        assert_eq!(
            got,
            [
                ("wrong password", Check::Failed(Class::Auth, "")),
                ("no password", Check::Failed(Class::Auth, "")),
                ("right password", Check::Failed(Class::NotUsed, "")),
            ]
        );
    });
}

#[test]
fn the_start_check_turns_the_metadata_off_when_hmget_is_denied() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        for (name, denied) in [("denied", true), ("allowed", false)] {
            let server = Server::fresh(&handle, &timer, ports[0]).await;
            server.cli(&["SADD", &set_key("a"), "alice"]).await;
            announce(&server, "a", "1").await;
            if denied {
                server.cli(&["ACL", "SETUSER", "default", "-hmget"]).await;
            }
            let store = server.store("", &GlideOptions::default()).await;
            let segments = segments(&timer, &store, META_DEFS);
            segments.declare_uses();
            let before = server.calls("hmget").await;
            assert_eq!(store.probe().await, Check::Passed, "{name}");
            if !denied {
                assert_eq!(server.calls("hmget").await - before, 1);
            }
            assert_eq!(segments.follow_meta().await, 0, "{name}");
            // a denial known at the check: no read of the metadata is sent, and none followed
            assert_eq!(segments.stats().meta_reads, u64::from(!denied), "{name}");
            assert_eq!(segments.meta_of("a").is_some(), !denied, "{name}");
            if denied {
                assert_eq!(segments.refresh().await, 0);
                assert_eq!(state(&segments, "a", "alice").await.0, SegmentState::Member);
            }
            store.close().await;
            server.reset().await;
        }
    });
}

/// Every node of the cluster emptied, its default user as new.
async fn nodes(handle: &Handle, timer: &Arc<dyn Timer>, ports: &[u16]) -> Vec<Server> {
    let mut servers = Vec::new();
    for port in ports {
        servers.push(Server::fresh(handle, timer, *port).await);
    }
    servers
}

/// The slots of the node, from its own line of `CLUSTER NODES`.
async fn slots_served(server: &Server) -> (u16, u16) {
    let text = server.cli(&["CLUSTER", "NODES"]).await;
    text.lines()
        .find(|line| line.contains("myself"))
        .and_then(|line| line.split_whitespace().last())
        .and_then(|range| range.split_once('-'))
        .and_then(|(low, high)| Some((low.parse().ok()?, high.parse().ok()?)))
        .unwrap()
}

#[test]
fn a_failed_slot_group_leaves_only_its_own_lookups_unknown() {
    let Some(ports) = ports(CLUSTER) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let servers = nodes(&handle, &timer, &ports).await;
        let names = ["alpha", "bravo", "charlie", "delta"];
        for name in names {
            let add = ["SADD", &set_key(name), "alice"];
            let mut added = Vec::new();
            for server in &servers {
                added.push(server.cli(&add).await);
            }
            assert!(added.iter().any(|reply| reply == "1"), "{name}: {added:?}");
        }
        for server in &servers {
            server.cli(&["ACL", "SETUSER", "default", "-exists"]).await;
        }
        for (row, unknown, calls) in [
            ("one group fails", &names[..1], true),
            ("all groups fail", &names[..], true),
            ("no group", &names[..0], false),
        ] {
            let mut defs = String::from(
                "segments:\n  - {name: keys, connection: v, mode: lookup, layout: keys}\n",
            );
            for name in names {
                let missing = if unknown.contains(&name) {
                    ", missingKey: unknown"
                } else {
                    ""
                };
                writeln!(
                    defs,
                    "  - {{name: {name}, connection: v, mode: lookup, onError: unknown{missing}}}"
                )
                .unwrap();
            }
            let options = GlideOptions {
                cluster: true,
                ..GlideOptions::default()
            };
            let store = connect(&handle, &timer, &ports, ", atomic: true", &options).await;
            let segments = segments(&timer, &store, &defs);
            let wanted: Vec<(&str, &str)> = if calls {
                names.iter().map(|name| (*name, "alice")).collect()
            } else {
                vec![("keys", "")]
            };
            let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
            for (segment, id) in &wanted {
                let subject = Value::String((*id).to_owned());
                let want = if unknown.contains(segment) {
                    (SegmentState::Unknown, true)
                } else if *segment == "keys" {
                    // an empty id is answered without a command
                    (SegmentState::NotMember, false)
                } else {
                    (SegmentState::Member, false)
                };
                let answered = got.answer(segment, Some(&subject)).status;
                assert_eq!(
                    (
                        got.state(segment, Some(&subject)),
                        answered == SegmentStatus::StoreError
                    ),
                    want,
                    "{row}: {segment}"
                );
            }
            assert_eq!(got.tally().failed, calls, "{row}: the tally");
            assert_eq!(
                segments.stats().round_trips,
                u64::from(calls),
                "{row}: calls"
            );
            drop(segments);
            Arc::into_inner(store).unwrap().close().await;
        }
        for server in &servers {
            server.reset().await;
        }
    });
}

/// Hands a slot and its key from one primary to another.
async fn move_slot(servers: &[Server], from: usize, to: usize, key: &str) {
    let slot = slot_of(key).to_string();
    let (from, to) = (&servers[from], &servers[to]);
    let source = from.cli(&["CLUSTER", "MYID"]).await;
    let target = to.cli(&["CLUSTER", "MYID"]).await;
    let port = to.port.to_string();
    to.cli(&["CLUSTER", "SETSLOT", &slot, "IMPORTING", &source])
        .await;
    from.cli(&["CLUSTER", "SETSLOT", &slot, "MIGRATING", &target])
        .await;
    from.cli(&["MIGRATE", "127.0.0.1", &port, key, "0", "5000"])
        .await;
    for server in [to, from].into_iter().chain(servers) {
        server
            .cli(&["CLUSTER", "SETSLOT", &slot, "NODE", &target])
            .await;
    }
}

#[test]
fn a_slot_that_moved_is_answered_by_its_new_primary() {
    let Some(ports) = ports(CLUSTER) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let servers = nodes(&handle, &timer, &ports).await;
        let (low, high) = slots_served(&servers[0]).await;
        let names: Vec<String> = (0..)
            .map(|n| format!("n{n}"))
            .filter(|n| (low..=high).contains(&slot_of(&set_key(n))))
            .take(2)
            .collect();
        let mut defs = String::from("segments:\n");
        for (name, missing) in names.iter().zip(["", ", missingKey: unknown"]) {
            assert_eq!(
                servers[0].cli(&["SADD", &set_key(name), "alice"]).await,
                "1",
                "{name}"
            );
            writeln!(defs, "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{missing}}}").unwrap();
        }
        let wanted: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "alice")).collect();
        let mut stores = Vec::new();
        for atomic in [", atomic: true", ", atomic: false"] {
            let options = GlideOptions {
                cluster: true,
                ..GlideOptions::default()
            };
            let store = connect(&handle, &timer, &ports, atomic, &options).await;
            stores.push((atomic, segments(&timer, &store, &defs), store));
        }
        for name in &names {
            move_slot(&servers, 0, 1, &set_key(name)).await;
            let there = servers[1]
                .cli(&["SISMEMBER", &set_key(name), "alice"])
                .await;
            assert_eq!(there, "1", "{name}: moved");
        }
        let subject = Value::String("alice".to_owned());
        let mut got = Vec::new();
        for (atomic, segments, _) in &stores {
            for round in 0..2 {
                let answered = segments.prefetch_traced(&wanted, &Trace::off()).await;
                for (segment, _) in &wanted {
                    got.push((
                        *atomic,
                        round,
                        segment.to_string(),
                        answered.state(segment, Some(&subject)),
                    ));
                }
            }
        }
        // the slots go back before anything is asserted, so the cluster is as the other rows expect it
        for name in &names {
            move_slot(&servers, 1, 0, &set_key(name)).await;
        }
        for (atomic, round, segment, state) in got {
            assert_eq!(
                state,
                SegmentState::Member,
                "{atomic}: round {round}: {segment}"
            );
        }
        for (_, segments, store) in stores {
            drop(segments);
            Arc::into_inner(store).unwrap().close().await;
        }
    });
}

/// The named variable's value, `None` (with a line that says so) when it is unset.
fn named(variable: &str) -> Option<String> {
    let value = std::env::var(variable).ok();
    if value.is_none() {
        eprintln!("skipped: set {variable} to run against a server the row may stop");
    }
    value
}

/// A container the row's runner started, stopped or paused while the value lives and brought back on drop, so that a
/// failed row does not leave the next one without its server.
struct Away {
    id: String,
    back: &'static str,
}

fn docker(how: &str, id: &str) {
    let out = std::process::Command::new("docker")
        .args([how, id])
        .output()
        .unwrap();
    assert!(out.status.success(), "docker {how} failed");
}

impl Away {
    fn stop(id: &str) -> Self {
        docker("stop", id);
        Self {
            id: id.to_owned(),
            back: "start",
        }
    }

    fn pause(id: &str) -> Self {
        docker("pause", id);
        Self {
            id: id.to_owned(),
            back: "unpause",
        }
    }
}

impl Drop for Away {
    fn drop(&mut self) {
        docker(self.back, &self.id);
    }
}

/// Retries until the server takes the row's own connection again.
async fn up_again(handle: &Handle, timer: &Arc<dyn Timer>, port: u16) {
    let settings = Settings::new("127.0.0.1".to_owned(), port);
    let start = Instant::now();
    loop {
        let made = Connection::connect(handle, Arc::clone(timer), &settings).await;
        if let Ok(connection) = made {
            connection.close().await;
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "never back");
        sr_rt::yield_now().await;
    }
}

const FAILING: &str = "segments:
  - {name: s, connection: v, mode: lookup, onError: notMember, lru: {enabled: false}}
  - {name: err-member, connection: v, mode: lookup, onError: member, lru: {enabled: false}}
  - {name: err-unknown, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}
";

#[test]
fn store_goes_away_follows_on_error_and_recovers() {
    let (Some(ports), Some(id)) = (ports("SR_VALKEY_VICTIM"), named("SR_VALKEY_VICTIM_ID")) else {
        return;
    };
    let _serial = serial();
    run(|handle, timer| async move {
        for how in ["stop", "pause"] {
            let server = Server::fresh(&handle, &timer, ports[0]).await;
            server.cli(&["SADD", &set_key("s"), "alice"]).await;
            let store = server.store("", &GlideOptions::default()).await;
            let segments = segments(&timer, &store, FAILING);
            let member = (SegmentState::Member, false);
            assert_eq!(state(&segments, "s", "alice").await, member, "{how}");
            let away = if how == "stop" {
                Away::stop(&id)
            } else {
                Away::pause(&id)
            };
            for (name, want) in [
                ("s", SegmentState::NotMember),
                ("err-member", SegmentState::Member),
                ("err-unknown", SegmentState::Unknown),
            ] {
                let got = state(&segments, name, "zed").await;
                assert_eq!(got, (want, true), "{how}: {name}");
            }
            drop(away);
            up_again(&handle, &timer, ports[0]).await;
            server.cli(&["SADD", &set_key("s"), "dora"]).await;
            let start = Instant::now();
            while state(&segments, "s", "dora").await != member {
                assert!(start.elapsed() < Duration::from_secs(60), "{how}: not back");
                sr_rt::yield_now().await;
            }
            store.close().await;
        }
    });
}

/// The second node of the cluster stops or hangs: the lookups of its slots fail, the others' are answered.
#[test]
fn a_node_of_a_real_cluster_that_is_down_or_hung_fails_only_its_own_lookups() {
    let (Some(ports), Some(id)) = (ports(CLUSTER), named("SR_VALKEY_CLUSTER_VICTIM_ID")) else {
        return;
    };
    let _serial = serial();
    run(|handle, timer| async move {
        for how in ["stop", "pause"] {
            let servers = nodes(&handle, &timer, &ports).await;
            let (low, high) = slots_served(&servers[1]).await;
            let on_victim = |name: &String| (low..=high).contains(&slot_of(&set_key(name)));
            let all_names = || (0..).map(|n| format!("n{n}"));
            let victim: Vec<String> = all_names().filter(|n| on_victim(n)).take(2).collect();
            let healthy: Vec<String> = all_names().filter(|n| !on_victim(n)).take(4).collect();
            let mut defs = String::from("segments:\n");
            for name in victim.iter().chain(&healthy) {
                for server in &servers {
                    server.cli(&["SADD", &set_key(name), "alice"]).await;
                }
                writeln!(
                    defs,
                    "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}}}"
                )
                .unwrap();
            }
            let mut stores = Vec::new();
            for atomic in [", atomic: true", ", atomic: false"] {
                let options = GlideOptions {
                    cluster: true,
                    ..GlideOptions::default()
                };
                let store = connect(&handle, &timer, &ports, atomic, &options).await;
                stores.push((atomic, segments(&timer, &store, &defs), store));
            }
            let away = if how == "stop" {
                Away::stop(&id)
            } else {
                Away::pause(&id)
            };
            let all: Vec<(&str, &str)> = victim
                .iter()
                .chain(&healthy)
                .map(|n| (n.as_str(), "alice"))
                .collect();
            for (atomic, segments, _) in &stores {
                for round in 0..3 {
                    let got = segments.prefetch_traced(&all, &Trace::off()).await;
                    for (segment, id) in &all {
                        let subject = Value::String((*id).to_owned());
                        let want = if victim.iter().any(|n| n == segment) {
                            (SegmentState::Unknown, true)
                        } else {
                            (SegmentState::Member, false)
                        };
                        let answer = got.answer(segment, Some(&subject));
                        assert_eq!(
                            (
                                got.state(segment, Some(&subject)),
                                answer.status == SegmentStatus::StoreError
                            ),
                            want,
                            "{how}{atomic}: round {round}: {segment}"
                        );
                    }
                }
            }
            drop(away);
            up_again(&handle, &timer, ports[1]).await;
            for (_, _, store) in stores {
                store.close().await;
            }
        }
    });
}

#[test]
fn one_segment_answers_an_error_on_a_real_server() {
    const YAML: &str = "segments:
  - {name: s, connection: v, mode: lookup}
  - {name: w, connection: v, mode: lookup, onError: unknown}
";
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        for atomic in ["", ", atomic: false"] {
            let server = Server::fresh(&handle, &timer, ports[0]).await;
            server.cli(&["SADD", &set_key("s"), "alice"]).await;
            server.cli(&["SET", &set_key("w"), "x"]).await;
            let store = server.store(atomic, &GlideOptions::default()).await;
            let segments = segments(&timer, &store, YAML);
            let got = segments
                .prefetch_traced(
                    &[("s", "alice"), ("w", "alice"), ("w", "zed")],
                    &Trace::off(),
                )
                .await;
            for (name, id, want) in [
                ("s", "alice", (SegmentState::Member, false)),
                ("w", "alice", (SegmentState::Unknown, true)),
                ("w", "zed", (SegmentState::Unknown, true)),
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
            store.close().await;
        }
    });
}

#[test]
fn the_key_check_and_exec_refused_by_a_real_server() {
    const YAML: &str = "segments:
  - {name: gone, connection: v, mode: lookup, missingKey: unknown, onError: unknown}
";
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("gone"), "alice"]).await;
        server.cli(&["ACL", "SETUSER", "default", "-exists"]).await;
        let store = server
            .store(", atomic: false", &GlideOptions::default())
            .await;
        let checked = segments(&timer, &store, YAML);
        let got = checked
            .prefetch_traced(&[("gone", "alice"), ("gone", "zed")], &Trace::off())
            .await;
        for (id, want) in [
            ("alice", (SegmentState::Member, false)),
            ("zed", (SegmentState::Unknown, true)),
        ] {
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
        store.close().await;

        server.reset().await;
        server.cli(&["SADD", &set_key("s"), "alice"]).await;
        server.cli(&["ACL", "SETUSER", "default", "-exec"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let plain = segments(&timer, &store, DEFS);
        assert_eq!(
            state(&plain, "s", "alice").await,
            (SegmentState::Member, false)
        );
        assert!(!store.transaction_enabled());
        store.close().await;
    });
}

#[test]
fn the_start_check_sends_the_metadata_read_and_follows_when_it_is_allowed() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        server.cli(&["SADD", &set_key("a"), "alice"]).await;
        announce(&server, "a", "1").await;
        let store = server.store("", &GlideOptions::default()).await;
        let segments = segments(&timer, &store, META_DEFS);
        segments.declare_uses();
        let before = server.calls("hmget").await;
        assert_eq!(store.probe().await, Check::Passed);
        assert_eq!(server.calls("hmget").await - before, 1);
        assert_eq!(segments.follow_meta().await, 0);
        assert_eq!(segments.stats().meta_reads, 1);
        assert!(segments.meta_of("a").is_some());
        store.close().await;
    });
}

/// The rows of the port `Store` (semaffore `testhelpers::conformance::store`).
#[test]
fn the_valkey_store_passes_the_store_rows() {
    let Some(ports) = ports(ADDRESS) else { return };
    let _serial = serial();
    run(|handle, timer| async move {
        let server = Server::fresh(&handle, &timer, ports[0]).await;
        let (set, plain, version, missing) = (
            "conformance:set",
            "conformance:key",
            "conformance:version",
            "conformance:missing",
        );
        server.cli(&["SADD", set, "ann", "bob"]).await;
        server.cli(&["SET", plain, "1"]).await;
        server.cli(&["SET", version, "7"]).await;
        let store = server.store("", &GlideOptions::default()).await;
        let ids = |ids: &[&str]| ids.iter().map(|id| (*id).to_owned()).collect();
        let exists = |key: &str| Command::Exists {
            key: key.to_owned(),
        };
        let commands = [
            Command::Members {
                key: set.to_owned(),
                ids: ids(&["ann", "zed", "bob"]),
            },
            exists(set),
            exists(missing),
            Command::Members {
                key: missing.to_owned(),
                ids: ids(&["ann"]),
            },
            exists(plain),
        ];
        assert_eq!(
            store.round_trip(&commands).await,
            Ok(vec![
                Ok(Reply::Flags(vec![true, false, true])),
                Ok(Reply::Exists(true)),
                Ok(Reply::Exists(false)),
                Ok(Reply::Flags(vec![false])),
                Ok(Reply::Exists(true)),
            ])
        );
        let members = store.members(set).await.unwrap().unwrap();
        assert_eq!(
            members.into_iter().collect::<BTreeSet<_>>(),
            BTreeSet::from(["ann".to_owned(), "bob".to_owned()])
        );
        assert_eq!(store.members(missing).await, Ok(None));
        let size = store.size(set).await;
        assert!(matches!(size, Ok(None | Some(2))), "size: {size:?}");
        let size = store.size(missing).await;
        assert!(matches!(size, Ok(None | Some(0))), "size: {size:?}");
        let value = store.version(version).await;
        assert!(matches!(value, Ok(Some(_))), "{value:?}");
        assert_eq!(store.version(version).await, value);
        assert_eq!(store.version(missing).await, Ok(None));
        let keys = [version.to_owned(), missing.to_owned()];
        let watched = store.watch(&keys, &[missing.to_owned()]).await;
        assert_eq!(
            watched.map(|read| (read.versions, read.meta)),
            Ok((vec![value, Ok(None)], vec![MetaRead::Absent]))
        );
        store.close().await;
    });
}
