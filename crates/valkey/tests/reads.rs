//! The background reads of the store (snapshot, size, version, metadata, watch), the start check, the writes and the
//! settings it refuses, against a scripted server.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_config::{Layout, MissingKey};
use sr_core::poll::{Awaited, Check, Class};
use sr_core::segments::{
    DialState, InitError, MetaRead, ProbePlan, ProbeSegment, SdkMeta, Store, StoreError,
};
use sr_rt::{Handle, ThreadTimer, Timer};
use sr_valkey::{GlideOptions, ReadFrom, RetryWaiter, ValkeyBuildError, ValkeyStore, WriteError};
use store_support::{connection, store_with, Gate};
use support::{bulk, until, Act, Fake};

const TIMEOUTS: &str = ", lookupTimeout: 1m, timeouts: {connect: 1m, io: 1m}";
const DENIED: &str = "-NOPERM this user has no permissions to run the 'smismember' command\r\n";
const NO_EXEC: &str = "-NOPERM this user has no permissions to run the 'exec' command\r\n";

fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle, Arc<dyn Timer>) -> F) {
    support::run(|handle| body(handle, Arc::new(ThreadTimer::new().unwrap())));
}

fn array(items: &[&str]) -> String {
    format!("*{}\r\n{}", items.len(), items.concat())
}

type Replies = dyn Fn(&[String]) -> Option<String> + Send + Sync;

/// A primary whose answers to the commands are those of `replies`; inside `MULTI` they are held for `EXEC`, and a
/// reply to `EXEC` itself stands for the whole answer.
fn server(
    handle: &Handle,
    replies: impl Fn(&[String]) -> Option<String> + Send + Sync + 'static,
) -> Fake {
    let replies: Box<Replies> = Box::new(replies);
    let queued: Mutex<Vec<(usize, Vec<String>)>> = Mutex::default();
    Fake::start(handle, move |number, words| {
        let mut queued = queued.lock().unwrap_or_else(PoisonError::into_inner);
        let name = words[0].as_str();
        let open = queued.iter().position(|(of, _)| *of == number);
        let reply = match (name, open) {
            ("HELLO", _) => "%1\r\n+proto\r\n:3\r\n".to_owned(),
            ("INFO", _) => bulk("role:master\r\n"),
            ("CLUSTER", _) => "-ERR This instance has cluster support disabled\r\n".to_owned(),
            ("MULTI", _) => {
                queued.push((number, Vec::new()));
                "+OK\r\n".to_owned()
            }
            ("EXEC", Some(at)) => {
                let items = queued.remove(at).1;
                replies(words).unwrap_or_else(|| format!("*{}\r\n{}", items.len(), items.concat()))
            }
            (_, open) => {
                let reply = replies(words).unwrap_or_else(|| "+OK\r\n".to_owned());
                if let Some(at) = open {
                    queued[at].1.push(reply);
                    "+QUEUED\r\n".to_owned()
                } else {
                    reply
                }
            }
        };
        Act::Send(reply.into_bytes())
    })
}

/// A connected store on a server that answers `replies`.
async fn on(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    extra: &str,
    options: &GlideOptions,
    replies: impl Fn(&[String]) -> Option<String> + Send + Sync + 'static,
) -> (Fake, ValkeyStore) {
    let fake = server(handle, replies);
    let extra = format!("{TIMEOUTS}{extra}");
    let store = store_with(handle, timer, &[fake.address.port()], &extra, options).await;
    until("connected", || store.dial_state() == DialState::Connected).await;
    (fake, store)
}

async fn shut(fake: Fake, store: ValkeyStore) {
    store.close().await;
    fake.stop().await;
}

#[test]
fn a_snapshot_is_read_by_pages() {
    run(|handle, timer| async move {
        let options = GlideOptions::default();
        let (fake, store) = on(&handle, &timer, "", &options, |words| {
            let page = |next: &str, items: &[&str]| {
                let items: Vec<String> = items.iter().map(|item| bulk(item)).collect();
                let items: Vec<&str> = items.iter().map(String::as_str).collect();
                Some(array(&[&bulk(next), &array(&items)]))
            };
            match (words[0].as_str(), words.get(1).map(String::as_str)) {
                ("SSCAN", Some("two")) if words[2] == "0" => page("5", &["a"]),
                ("SSCAN", Some("two")) => page("0", &["b"]),
                ("SSCAN", Some("missing")) => page("0", &[]),
                ("SSCAN", Some("stuck")) => page("5", &["a"]),
                ("SSCAN", Some("odd")) => Some(":1\r\n".to_owned()),
                ("SSCAN", Some("kind")) => Some("-WRONGTYPE no\r\n".to_owned()),
                _ => None,
            }
        })
        .await;
        let read = |key: &'static str| {
            let store = &store;
            async move {
                store.members(key).await.map(|members| {
                    members.map(|members| {
                        let mut members: Vec<String> = members.into_iter().collect();
                        members.sort();
                        members
                    })
                })
            }
        };
        let both = Some(vec!["a".to_owned(), "b".to_owned()]);
        assert_eq!(read("two").await, Ok(both), "two pages");
        assert_eq!(read("missing").await, Ok(None), "no such key");
        assert_eq!(read("stuck").await, Err(StoreError::Protocol), "stuck");
        assert_eq!(read("odd").await, Err(StoreError::Protocol), "odd");
        assert_eq!(read("kind").await, Err(StoreError::WrongType), "kind");
        assert!(fake
            .log
            .words()
            .contains(&"SSCAN two 5 COUNT 1000".to_owned()));
        shut(fake, store).await;
    });
}

#[test]
fn a_size_and_a_version_are_read_by_their_shape() {
    run(|handle, timer| async move {
        let options = GlideOptions::default();
        let (fake, store) = on(&handle, &timer, "", &options, |words| {
            match (words[0].as_str(), words.get(1).map(String::as_str)) {
                ("SCARD", Some("three")) => Some(":3\r\n".to_owned()),
                ("SCARD", Some("less")) => Some(":-1\r\n".to_owned()),
                ("GET", Some("set")) => Some(bulk("7")),
                ("GET", Some("none")) => Some("_\r\n".to_owned()),
                ("GET", Some("odd")) => Some(":1\r\n".to_owned()),
                _ => None,
            }
        })
        .await;
        assert_eq!(store.size("three").await, Ok(Some(3)));
        assert_eq!(store.size("less").await, Err(StoreError::Protocol));
        assert_eq!(store.size("odd").await, Err(StoreError::Protocol));
        assert_eq!(store.version("set").await, Ok(Some("v:7".to_owned())));
        assert_eq!(store.version("none").await, Ok(None));
        assert_eq!(store.version("odd").await, Err(StoreError::Protocol));
        shut(fake, store).await;
    });
}

/// The `HMGET` reply of the six metadata fields, `None` for a field that is not there.
fn hash(fields: [Option<&str>; 6]) -> String {
    let items: Vec<String> = fields
        .iter()
        .map(|field| field.map_or_else(|| "_\r\n".to_owned(), bulk))
        .collect();
    format!("*6\r\n{}", items.concat())
}

#[test]
fn metadata_and_versions_are_read_in_one_call() {
    let at = "2026-12-20T10:00:00Z";
    let full = |version: &'static str, updated: &'static str, members: &'static str| {
        hash([
            Some(version),
            Some(updated),
            Some(members),
            Some("set"),
            Some("lookup"),
            None,
        ])
    };
    let found = MetaRead::Found(SdkMeta {
        version: Some(3),
        updated_at: Some(at.to_owned()),
        members: Some(42),
        pending: false,
    });
    let pending = MetaRead::Found(SdkMeta {
        version: None,
        updated_at: None,
        members: None,
        pending: true,
    });
    let rows: Vec<(&str, String, MetaRead)> = vec![
        ("full", full("3", at, "42"), found),
        ("absent", hash([None; 6]), MetaRead::Absent),
        (
            "only pending",
            hash([None, None, None, None, None, Some("1")]),
            pending,
        ),
        ("bad version", full("x", at, "1"), MetaRead::Bad),
        (
            "no T",
            full("3", "2026-12-20 10:00:00Z", "1"),
            MetaRead::Bad,
        ),
        (
            "offset without colon",
            full("3", "2026-12-20T10:00:00+0100", "1"),
            MetaRead::Bad,
        ),
        ("bad count", full("3", at, "many"), MetaRead::Bad),
        (
            "no layout",
            hash([Some("3"), Some(at), None, None, Some("lookup"), None]),
            MetaRead::Bad,
        ),
        (
            "another kind",
            "-WRONGTYPE no\r\n".to_owned(),
            MetaRead::Bad,
        ),
        ("denied", DENIED.to_owned(), MetaRead::Denied),
        (
            "no such command",
            "-ERR unknown command 'HMGET'\r\n".to_owned(),
            MetaRead::Denied,
        ),
        ("loading", "-LOADING x\r\n".to_owned(), MetaRead::Failed),
        ("short", "*1\r\n_\r\n".to_owned(), MetaRead::Bad),
    ];
    run(|handle, timer| async move {
        let replies: Vec<(String, String)> = rows
            .iter()
            .map(|(name, reply, _)| ((*name).to_owned(), reply.clone()))
            .collect();
        let options = GlideOptions::default();
        let (fake, store) = on(&handle, &timer, "", &options, move |words| {
            match words[0].as_str() {
                "HMGET" => replies
                    .iter()
                    .find(|(name, _)| *name == words[1])
                    .map(|(_, reply)| reply.clone()),
                "GET" if words[1] == "gone" => Some("-LOADING x\r\n".to_owned()),
                "GET" => Some(bulk("1")),
                _ => None,
            }
        })
        .await;
        let keys: Vec<String> = rows.iter().map(|(name, ..)| (*name).to_owned()).collect();
        let got = store.metadata(&keys).await.unwrap();
        for ((name, _, want), got) in rows.iter().zip(&got) {
            assert_eq!(got, want, "{name}");
        }
        let versions = ["here".to_owned(), "gone".to_owned()];
        let read = store.watch(&versions, &keys[..2]).await.unwrap();
        assert_eq!(
            read.versions,
            [Ok(Some("v:1".to_owned())), Err(StoreError::Unavailable)]
        );
        assert_eq!(read.meta, got[..2]);
        assert_eq!(store.metadata(&[]).await, Ok(Vec::new()));
        let empty = store.watch(&[], &[]).await.unwrap();
        assert_eq!((empty.versions.len(), empty.meta.len()), (0, 0));
        shut(fake, store).await;
    });
}

fn plan() -> ProbePlan {
    ProbePlan::of(&[ProbeSegment {
        name: "vip".to_owned(),
        layout: Layout::Set,
        key: "seg:vip".to_owned(),
        missing: MissingKey::Unknown,
        snapshot: false,
        version_key: None,
        meta_key: Some("seg:vip:meta".to_owned()),
    }])
}

#[test]
fn the_start_check_names_what_the_user_may_not_run() {
    struct Row {
        name: &'static str,
        extra: &'static str,
        refused: &'static str,
        reply: &'static str,
        check: Check,
        init: Result<(), InitError>,
        transaction: bool,
        meta_denied: bool,
    }
    let passed = |name, refused, reply| Row {
        name,
        extra: "",
        refused,
        reply,
        check: Check::Passed,
        init: Ok(()),
        transaction: true,
        meta_denied: false,
    };
    let text = "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)";
    let rows = [
        passed("all allowed", "", ""),
        passed("ping refused", "PING", DENIED),
        passed("metadata of another kind", "HMGET", "-WRONGTYPE no\r\n"),
        Row {
            meta_denied: true,
            ..passed("metadata refused", "HMGET", DENIED)
        },
        Row {
            check: Check::Failed(Class::Permission, "SMISMEMBER"),
            init: Err(InitError::Command("SMISMEMBER")),
            ..passed("lookup refused", "SMISMEMBER", DENIED)
        },
        Row {
            check: Check::Failed(Class::Other, ""),
            init: Err(InitError::Unanswered),
            ..passed("metadata fails", "HMGET", "-LOADING x\r\n")
        },
        Row {
            transaction: false,
            ..passed("transaction refused, atomic unset", "EXEC", NO_EXEC)
        },
        Row {
            extra: ", atomic: true",
            check: Check::Failed(Class::Other, text),
            init: Err(InitError::Transaction(text)),
            ..passed("transaction refused, atomic set", "EXEC", NO_EXEC)
        },
    ];
    for row in rows {
        run(|handle, timer| async move {
            let options = GlideOptions::default();
            let (refused, reply) = (row.refused, row.reply);
            let (fake, store) = on(&handle, &timer, row.extra, &options, move |words| {
                (words[0] == refused).then(|| reply.to_owned())
            })
            .await;
            assert_eq!(
                store.probe().await,
                Check::Failed(Class::NotUsed, ""),
                "{}: no use declared",
                row.name
            );
            store.declare(&plan());
            assert_eq!(store.check().await, row.check, "{}", row.name);
            assert_eq!(store.init(&plan()).await, Some(row.init), "{}", row.name);
            assert_eq!(store.transaction_enabled(), row.transaction, "{}", row.name);
            assert_eq!(store.take_meta_denial(), row.meta_denied, "{}", row.name);
            assert!(!store.take_meta_denial(), "{}: told once", row.name);
            assert!(store.checks_after_start(), "{}", row.name);
            shut(fake, store).await;
        });
    }
}

/// A connection that writes `startup` ends its check with the dial.
#[test]
fn an_eager_connection_is_checked_by_its_dial() {
    run(|handle, timer| async move {
        let options = GlideOptions::default();
        let (fake, store) = on(&handle, &timer, ", startup: wait", &options, |_| None).await;
        assert_eq!(store.check().await, Check::Passed);
        assert_eq!(store.kind(), "valkey");
        assert_eq!(store.dial_state(), DialState::Connected);
        assert_eq!(store.target().kind, "valkey");
        assert_eq!(store.target().endpoint, fake.address.to_string());
        assert_eq!(store.reconnects(), 0);
        assert!(!store.read_only());
        assert_eq!(format!("{store:?}"), "ValkeyStore { name: \"v\", .. }");
        shut(fake, store).await;
    });
}

#[test]
fn a_refused_transaction_is_tried_again_and_taken_back() {
    run(|handle, timer| async move {
        let options = GlideOptions {
            transaction_recheck: Some(Duration::ZERO),
            ..GlideOptions::default()
        };
        let refusals = Arc::new(std::sync::atomic::AtomicUsize::new(1));
        let left = Arc::clone(&refusals);
        let (fake, store) = on(&handle, &timer, "", &options, move |words| {
            use std::sync::atomic::Ordering::SeqCst;
            match words[0].as_str() {
                "EXEC" => (left.swap(0, SeqCst) == 1).then(|| NO_EXEC.to_owned()),
                "SMISMEMBER" => Some(array(&[":1\r\n"])),
                "EXISTS" => Some(":1\r\n".to_owned()),
                _ => None,
            }
        })
        .await;
        store.declare(&plan());
        let commands = store_support::members("seg:vip");
        assert!(store.round_trip(&commands).await.is_ok(), "falls back");
        assert!(!store.transaction_enabled());
        assert_eq!(store.lookup_sends(), 2);
        assert!(store.round_trip(&commands).await.is_ok());
        until("the try ended", || store.transaction_tries() == 1).await;
        until("the transaction is back", || store.transaction_enabled()).await;
        shut(fake, store).await;
    });
}

#[test]
fn writes_and_single_reads_tell_the_code_of_the_reply() {
    run(|handle, timer| async move {
        let options = GlideOptions::default();
        let (fake, store) = on(&handle, &timer, "", &options, |words| {
            match (words[0].as_str(), words.get(1).map(String::as_str)) {
                ("GET", Some("here")) => Some(bulk("x")),
                ("GET", Some("gone")) => Some("_\r\n".to_owned()),
                ("GET", _) => Some("-LOADING x\r\n".to_owned()),
                ("SET", Some("kind")) => Some("-WRONGTYPE no\r\n".to_owned()),
                _ => None,
            }
        })
        .await;
        assert_eq!(store.get("here").await, Ok(Some("x".to_owned())));
        assert_eq!(store.get("gone").await, Ok(None));
        assert_eq!(store.get("busy").await, Err(WriteError::Owed));
        let set = |key: &str| vec!["SET".to_owned(), key.to_owned(), "1".to_owned()];
        assert_eq!(
            store.transaction(&[set("a"), set("kind")]).await,
            Ok(vec![None, Some("WRONGTYPE".to_owned())])
        );
        assert_eq!(
            store.transaction(&[Vec::new()]).await,
            Err(WriteError::Owed)
        );
        shut(fake, store).await;
    });
}

#[test]
fn a_read_only_endpoint_refuses_writes_and_counts_them() {
    run(|handle, timer| async move {
        let options = GlideOptions::default();
        let (fake, store) = on(&handle, &timer, "", &options, |words| {
            (words[0] == "EXEC").then(|| "-READONLY You can't write\r\n".to_owned())
        })
        .await;
        let write = [vec!["SET".to_owned(), "k".to_owned(), "1".to_owned()]];
        for _ in 0..2 {
            assert_eq!(store.transaction(&write).await, Err(WriteError::ReadOnly));
        }
        assert_eq!(store.read_only_refusals(), 2);
        shut(fake, store).await;
    });
}

/// One address whose node is a replica: the client in the static way is the connection.
#[test]
fn an_endpoint_with_no_primary_is_served_read_only() {
    run(|handle, timer| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "HELLO" => support::send("%1\r\n+proto\r\n:3\r\n"),
            "INFO" => support::send(&bulk("role:slave\r\n")),
            "CLUSTER" => support::send("-ERR This instance has cluster support disabled\r\n"),
            _ => support::send("+PONG\r\n"),
        });
        for read_from in [None, Some(ReadFrom::PreferReplica)] {
            let options = GlideOptions {
                read_from,
                ..GlideOptions::default()
            };
            let store =
                store_with(&handle, &timer, &[fake.address.port()], TIMEOUTS, &options).await;
            assert!(store.wait_up(Duration::from_secs(60)).await);
            assert!(store.read_only_endpoint(), "{read_from:?}");
            store.close().await;
        }
        fake.stop().await;
    });
}

/// A node that is down when the connection is made is found once it answers, as GLIDE's background reconnect finds it.
#[test]
fn a_node_down_at_the_connect_is_found_later() {
    for (name, role, read_only) in [
        ("primary", "role:master\r\n", false),
        ("replica-only endpoint", "role:slave\r\n", true),
    ] {
        run(|handle, timer| async move {
            let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let is_up = Arc::clone(&up);
            let fake = Fake::start(&handle, move |_, words| {
                if !is_up.load(std::sync::atomic::Ordering::SeqCst) {
                    return Act::Close(Vec::new());
                }
                match words[0].as_str() {
                    "HELLO" => support::send("%1\r\n+proto\r\n:3\r\n"),
                    "INFO" => support::send(&bulk(role)),
                    "CLUSTER" => {
                        support::send("-ERR This instance has cluster support disabled\r\n")
                    }
                    _ => support::send("+PONG\r\n"),
                }
            });
            let gate = Gate::new();
            let options = GlideOptions {
                retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&gate))),
                ..GlideOptions::default()
            };
            let store =
                store_with(&handle, &timer, &[fake.address.port()], TIMEOUTS, &options).await;
            until("the first try failed", || gate.waits() == 1).await;
            assert_ne!(store.dial_state(), DialState::Connected, "{name}");
            up.store(true, std::sync::atomic::Ordering::SeqCst);
            gate.tick();
            assert!(store.wait_up(Duration::from_secs(60)).await, "{name}");
            assert_eq!(store.read_only_endpoint(), read_only, "{name}");
            shut(fake, store).await;
        });
    }
}

#[test]
fn settings_that_cannot_be_used_are_refused() {
    run(|handle, timer| async move {
        let cluster_read_only = GlideOptions {
            cluster: true,
            read_only_endpoint: true,
            ..GlideOptions::default()
        };
        let plain = GlideOptions::default();
        let rows = [
            (
                "read-only cluster",
                "",
                &cluster_read_only,
                "connection \"v\": a read-only endpoint in cluster mode (the cluster client reads replicas through readFrom) is not supported yet",
            ),
            (
                "secret",
                ", password: {fromEnv: SR_NOT_SET}",
                &plain,
                "connection \"v\": a secret could not be read",
            ),
            (
                "bundle",
                ", tls: {enable: true, caBundleFile: /nonexistent/sr}",
                &plain,
                "connection \"v\": the CA bundle file could not be read",
            ),
        ];
        for (name, extra, options, want) in rows {
            let conn = connection(&[1], extra);
            let got =
                ValkeyStore::connect_with((&handle, &timer), "v", &conn, options, &|_| None).await;
            assert_eq!(got.err().unwrap().to_string(), want, "{name}");
        }
        let texts = [
            (
                ValkeyBuildError::NoAddress("v".to_owned()),
                "connection \"v\": a valkey connection needs an address",
            ),
            (
                ValkeyBuildError::Address("v".to_owned()),
                "connection \"v\": the address is not host:port",
            ),
            (
                ValkeyBuildError::Client("v".to_owned()),
                "connection \"v\": the client could not be made",
            ),
        ];
        for (error, want) in texts {
            assert_eq!(error.to_string(), want);
        }
    });
}
