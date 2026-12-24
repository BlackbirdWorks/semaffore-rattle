//! The usage export on a real Valkey: the whole relay (bootstrap, wiring, loader, routes, flusher) counts over OFREP and
//! writes the keys of semaphore's layout. Needs `SR_VALKEY_ADDR` and, for the replica row, `SR_VALKEY_REPLICA` (see
//! `common/valkey.rs`).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

#[path = "common/mod.rs"]
mod common;
#[path = "common/manual.rs"]
mod manual;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/valkey.rs"]
mod valkey;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt as _;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use sr_core::flush::Flusher;
use sr_json::Value;
use sr_rt::Handle;

use common::{free_port, run, until, Collector, TempDir, BOUND};
use manual::ManualWaiter;
use valkey::{eventually, port, NoWait, Relay, Server, Setup, ADDRESS, REPLICA};

/// The API key of the flag set, base64 so that no secret-looking literal is in the file.
const TENANT: &str = "dGVuYW50LWtleQ==";
const FLAGS: &str = "alpha:\n  variations: {a: A, b: B}\n  defaultRule: {name: default, variation: a}\nbeta:\n  variations: {a: A, b: B}\n  defaultRule: {name: default, variation: b}\n";

/// The instant of the answers: 2099-12-31T23:59:59Z, the last second of an hour and of a day (so a wrong bucket edge
/// shows), far in the future (so no expiry removes a key under the test). The keys and expiry times below are literals.
const AT: i64 = 4_102_444_799;
const HOUR_KEY: &str = "semaphore:usage:v1:{tenant}:h:2099-12-31T23";
const DAY_KEY: &str = "semaphore:usage:v1:{tenant}:d:2099-12-31";
const LAST_KEY: &str = "semaphore:usage:v1:{tenant}:last";
/// The keys of the public flag set: `{@public}`, the name semaphore gives it.
const PUBLIC_HOUR_KEY: &str = "semaphore:usage:v1:{@public}:h:2099-12-31T23";
const PUBLIC_DAY_KEY: &str = "semaphore:usage:v1:{@public}:d:2099-12-31";
const PUBLIC_LAST_KEY: &str = "semaphore:usage:v1:{@public}:last";
/// 2100-01-01T00:00:00Z plus 168 hours, and the same plus 720 hours: the end of the bucket plus its retention.
const HOUR_EXPIRES: &str = "4103049600";
const DAY_EXPIRES: &str = "4105036800";

fn key_header() -> String {
    format!("X-API-Key: {}\r\n", rig::decode(TENANT))
}

/// The relay with the exporter on `port`, over the flags and the flag set file given.
async fn with_set(handle: &Handle, port: u16, flags: &str, set: String) -> Relay {
    Relay::start(
        handle,
        Setup {
            files: vec![
                ("flagsets/tenant.yaml", set),
                ("flags.yaml", flags.to_owned()),
            ],
            connections: format!(
                "w: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], timeouts: {{io: 5s}}}}"
            ),
            more: "exporters:\n  usage: {kind: valkey, connection: w, eventType: usage}\n"
                .to_owned(),
            at: AT,
        },
    )
    .await
}

async fn with(handle: &Handle, port: u16, flags: &str) -> Relay {
    let set = format!(
        "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags.yaml\n",
        rig::decode(TENANT)
    );
    with_set(handle, port, flags, set).await
}

async fn start(handle: &Handle, port: u16) -> Relay {
    with(handle, port, FLAGS).await
}

/// Two single answers of `alpha`, one bulk of both flags, and the same bulk again as a 304.
fn evaluate(relay: &Relay) {
    let context = r#"{"context":{"targetingKey":"someone"}}"#;
    for _ in 0..2 {
        let answer = relay.post("/ofrep/v1/evaluate/flags/alpha", &key_header(), context);
        assert_eq!(answer.status, 200);
    }
    let bulk = relay.post("/ofrep/v1/evaluate/flags", &key_header(), context);
    assert_eq!(bulk.status, 200);
    let tag = bulk.header("etag").unwrap();
    let headers = format!("{}If-None-Match: {tag}\r\n", key_header());
    let again = relay.post("/ofrep/v1/evaluate/flags", &headers, context);
    assert_eq!(again.status, 304);
}

fn flusher(relay: &Relay) -> Arc<Flusher> {
    relay.flusher.clone().unwrap()
}

/// Calls of every command that writes usage keys.
async fn writes(server: &Server) -> u64 {
    let mut total = 0;
    for command in [
        "multi",
        "exec",
        "hincrby",
        "expireat",
        "zadd",
        "zremrangebyscore",
        "set",
        "persist",
    ] {
        total += server.calls(command).await;
    }
    total
}

async fn count(server: &Server, key: &str, flag: &str) -> String {
    server.cli(&["HGET", key, flag]).await
}

/// The four counts of the two buckets.
async fn assert_counted(server: &Server, name: &str) {
    for (key, field, want) in [
        (HOUR_KEY, "alpha", "4"),
        (HOUR_KEY, "beta", "2"),
        (DAY_KEY, "alpha", "4"),
        (DAY_KEY, "beta", "2"),
    ] {
        assert_eq!(
            count(server, key, field).await,
            want,
            "{name}: {key} {field}"
        );
    }
}

async fn markers(server: &Server) -> Vec<String> {
    server
        .cli(&["KEYS", "semaphore:usage:v1:{tenant}:m:*"])
        .await
        .lines()
        .map(str::to_owned)
        .collect()
}

fn unix_now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(since.as_secs()).unwrap()
}

#[test]
fn evaluations_are_written_as_semaphores_keys_and_the_request_path_writes_nothing() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let server = Server::fresh(&handle, port).await;
        let relay = start(&handle, port).await;
        evaluate(&relay);
        // (c) after the evaluations and before a tick: no write command on the server
        assert_eq!(writes(&server).await, 0, "the request path writes nothing");
        // the server keeps every command from here on with its arguments
        server
            .cli(&["CONFIG", "SET", "slowlog-log-slower-than", "0"])
            .await;
        let flusher = flusher(&relay);
        let waiter = ManualWaiter::new();
        flusher.flush(&*waiter).await;
        assert_eq!(
            (
                flusher.stats().chunks(),
                flusher.stats().dropped(),
                flusher.owed_count()
            ),
            (1, 0, 0)
        );
        // (d) one flag set, one transaction: one MULTI and one EXEC
        assert_eq!(server.calls("multi").await, 1);
        assert_eq!(server.calls("exec").await, 1);
        // (a) alpha: 2 single + bulk + 304; beta: bulk + 304; the answers were at 23:59:59, so the hour is 23 and the
        // day is the 31st
        assert_counted(&server, "after one flush").await;
        for flag in ["alpha", "beta"] {
            assert_eq!(
                server.cli(&["ZSCORE", LAST_KEY, flag]).await,
                AT.to_string()
            );
        }
        // the expiry of a bucket is its end plus the retention: 168 h hourly, 720 h daily
        assert_eq!(server.cli(&["EXPIRETIME", HOUR_KEY]).await, HOUR_EXPIRES);
        assert_eq!(server.cli(&["EXPIRETIME", DAY_KEY]).await, DAY_EXPIRES);
        // the stored date, not `TTL`, for the reason given for the marker below; a year from the flush, to the hour
        let last_expires: i64 = server.cli(&["EXPIRETIME", LAST_KEY]).await.parse().unwrap();
        let year_on = unix_now() + 31_536_000;
        assert!(
            (year_on - 3_600..=year_on + 3_600).contains(&last_expires),
            "the last-use set expires: {last_expires}"
        );
        let held = markers(&server).await;
        assert_eq!(held.len(), 1, "one delivery marker");
        // The life of the marker is read from the command that set it: `TTL` is the server's wall clock against a
        // stored date, so a clock that was stepped back between the two answers more than the life given.
        let marker = &held[0];
        let marker_ttl: i64 = server.cli(&["TTL", marker]).await.parse().unwrap();
        assert!(marker_ttl > 0, "the marker expires: {marker_ttl}");
        let sent = server.cli(&["SLOWLOG", "GET", "-1"]).await;
        let sent: Vec<&str> = sent.lines().collect();
        assert!(
            sent.windows(5).any(|w| matches!(
                w,
                ["SET", key, _, "EX", "7200"] if *key == marker.as_str()
            )),
            "the marker was set with a life of 7200 s: {sent:?}"
        );
        // a second flush with nothing counted is no transaction
        flusher.flush(&*waiter).await;
        assert_eq!(server.calls("multi").await, 1);
        relay.stop().await;
    });
}

/// Every key with its type and whether it expires, sorted; the id of a delivery marker, random in both relays, is
/// `<id>`.
async fn key_list(server: &Server) -> Vec<String> {
    let scanned = server.cli(&["SCAN", "0", "COUNT", "1000"]).await;
    let mut lines = scanned.lines();
    assert_eq!(lines.next(), Some("0"), "one pass");
    let mut list = Vec::new();
    for key in lines {
        let kind = server.cli(&["TYPE", key]).await;
        let life = if server.cli(&["TTL", key]).await == "-1" {
            "kept"
        } else {
            "expires"
        };
        let name = key
            .split_once(":m:")
            .map_or_else(|| key.to_owned(), |(head, _)| format!("{head}:m:<id>"));
        list.push(format!("{name} {kind} {life}"));
    }
    list.sort();
    list
}

/// The list semaphore leaves after the same traffic (its relay binary on a Valkey 9.1, `SCAN`, `TYPE`, `TTL`), with the
/// retentions note of Go `announce`: written once for a connection, with no expiry.
#[test]
fn the_keys_are_semaphores_keys_and_the_retentions_note_is_written_once() {
    const NOTE_KEY: &str = "semaphore:usage:v1:retention";
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let server = Server::fresh(&handle, port).await;
        let relay = start(&handle, port).await;
        evaluate(&relay);
        flusher(&relay).flush(&NoWait).await;
        assert_eq!(
            key_list(&server).await,
            [
                "semaphore:usage:v1:retention string kept",
                "semaphore:usage:v1:{tenant}:d:2099-12-31 hash expires",
                "semaphore:usage:v1:{tenant}:h:2099-12-31T23 hash expires",
                "semaphore:usage:v1:{tenant}:last zset expires",
                "semaphore:usage:v1:{tenant}:m:<id> string expires",
            ]
        );
        let note = server.cli(&["GET", NOTE_KEY]).await;
        let (head, tail) = note.split_once("\",").unwrap();
        assert!(head.starts_with("{\"updatedAt\":\""), "{note}");
        assert!(head.ends_with('Z'), "UTC: {note}");
        assert_eq!(
            tail,
            "\"hourlySeconds\":604800,\"dailySeconds\":2592000,\"lastUsedSeconds\":31536000,\"version\":1}"
        );
        assert_eq!(server.cli(&["DEL", NOTE_KEY]).await, "1");
        evaluate(&relay);
        flusher(&relay).flush(&NoWait).await;
        assert_eq!(server.cli(&["EXISTS", NOTE_KEY]).await, "0", "once");
        relay.stop().await;
    });
}

/// semaphore names the merged public flag set `@public` (`flagruntime.PublicName`; its usage layout writes the name
/// into the hash tag as it is, `{@public}`), so a request without an API key is counted under that tag.
#[test]
fn an_evaluation_without_a_key_is_counted_under_the_public_flag_set() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let server = Server::fresh(&handle, port).await;
        let set = "name: tenant\nflags:\n  - key: flags.yaml\n".to_owned();
        let relay = with_set(&handle, port, FLAGS, set).await;
        for _ in 0..2 {
            let answer = relay.post(
                "/ofrep/v1/evaluate/flags/alpha",
                "",
                r#"{"context":{"targetingKey":"someone"}}"#,
            );
            assert_eq!(answer.status, 200);
        }
        flusher(&relay).flush(&*ManualWaiter::new()).await;
        assert_eq!(count(&server, PUBLIC_DAY_KEY, "alpha").await, "2");
        assert_eq!(count(&server, PUBLIC_HOUR_KEY, "alpha").await, "2");
        assert_eq!(
            server.cli(&["ZSCORE", PUBLIC_LAST_KEY, "alpha"]).await,
            AT.to_string()
        );
        assert_eq!(
            server.cli(&["KEYS", "semaphore:usage:v1:{public}:*"]).await,
            "",
            "the old name is not written"
        );
        relay.stop().await;
    });
}

#[test]
fn an_exporter_connection_on_a_replica_is_refused_told_once_and_the_relay_keeps_answering() {
    let (Some(primary), Some(replica)) = (port(ADDRESS), port(REPLICA)) else {
        return;
    };
    run(|handle| async move {
        let primary = Server::fresh(&handle, primary).await;
        let copy = Server::at(&handle, replica);
        let synced = eventually(|| async {
            copy.cli(&["INFO", "replication"])
                .await
                .contains("master_link_status:up")
        })
        .await;
        assert!(synced, "replica did not sync");
        let relay = start(&handle, replica).await;
        evaluate(&relay);
        let waiter = ManualWaiter::new();
        let flusher = flusher(&relay);
        for round in 1..=3_u64 {
            flusher.flush(&*waiter).await;
            assert_eq!(flusher.stats().read_only(), round, "counted");
            assert_eq!(waiter.waits(), 0, "no retry loop");
            assert_eq!(flusher.owed_count(), 6, "the counts are kept");
            // told once: the flusher's warning and the store's error each appear one time however many flushes refuse
            for line in [
                "points at a read-only endpoint",
                "the valkey endpoint is read-only",
            ] {
                assert_eq!(
                    relay.log.lines_with(line),
                    1,
                    "round {round}: {}",
                    relay.log.text()
                );
            }
        }
        assert_eq!(flusher.stats().written(), 0);
        assert_eq!(relay.log.lines_with("cannot write its retentions note"), 1);
        // the relay stays ready and keeps answering
        assert_eq!(relay.main.send("GET", "/readyz", "", "").status, 200);
        let answer = relay.post(
            "/ofrep/v1/evaluate/flags/alpha",
            &key_header(),
            r#"{"context":{"targetingKey":"x"}}"#,
        );
        assert_eq!(answer.status, 200);
        assert_eq!(
            primary.cli(&["KEYS", "semaphore:usage:*"]).await,
            "",
            "nothing was written"
        );
        relay.stop().await;
    });
}

/// Go `resendUnmarked`, `markerDue`, `noteMarker`: a user that may run everything but `SET` still has its counts
/// written, with no marker, and the refusal is told once and not tried again at the next flush.
#[test]
fn a_user_without_set_has_its_counts_written_without_markers_told_once() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let server = Server::fresh(&handle, port).await;
        assert_eq!(
            server.cli(&["ACL", "SETUSER", "default", "-set"]).await,
            "OK"
        );
        let relay = start(&handle, port).await;
        evaluate(&relay);
        let flusher = flusher(&relay);
        flusher.flush(&NoWait).await;
        let stats = flusher.stats();
        assert_eq!(
            (stats.chunks(), stats.written(), stats.dropped()),
            (1, 6, 0)
        );
        assert_eq!(flusher.owed_count(), 0);
        assert_counted(&server, "without SET").await;
        assert!(markers(&server).await.is_empty(), "no marker");
        assert_eq!(
            server.rejected("set").await,
            2,
            "the retentions note and the marker were tried once each"
        );
        assert_eq!(relay.log.lines_with("cannot write its retentions note"), 1);
        assert_eq!(relay.log.lines_with("runs without delivery markers"), 1);
        // the next flush does not try the marker again (it is due again in ten minutes)
        evaluate(&relay);
        flusher.flush(&NoWait).await;
        assert_eq!(count(&server, HOUR_KEY, "alpha").await, "8");
        assert_eq!(count(&server, DAY_KEY, "beta").await, "4");
        assert_eq!(server.rejected("set").await, 2, "neither was tried again");
        assert_eq!(relay.log.lines_with("runs without delivery markers"), 1);
        assert_eq!(flusher.stats().dropped(), 0);
        relay.stop().await;
    });
}

/// What the proxy does to the next transaction.
#[derive(Clone, Copy)]
enum Fault {
    /// Let the server run the `EXEC`, read its answer, drop the connection before the client sees it.
    DropAnswer,
    /// Drop the connection when the `EXEC` arrives, before it reaches the server.
    DropRequest,
}

const NO_FAULT: u8 = 0;

const fn code(fault: Fault) -> u8 {
    match fault {
        Fault::DropAnswer => 1,
        Fault::DropRequest => 2,
    }
}

const EXEC: &[u8] = b"$4\r\nEXEC\r\n";

fn has(window: &[u8], needle: &[u8]) -> bool {
    window.windows(needle.len()).any(|w| w == needle)
}

#[derive(Default)]
struct Shared {
    fault: AtomicU8,
    fired: AtomicUsize,
    stop: AtomicBool,
    /// Both ends of every connection, to close them at the end.
    streams: Mutex<Vec<TcpStream>>,
}

/// A TCP proxy between the exporter's client and Valkey that applies one fault once.
struct Proxy {
    port: u16,
    shared: Arc<Shared>,
    task: Option<JoinHandle<()>>,
}

impl Proxy {
    fn start(target: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(Shared::default());
        let seen = Arc::clone(&shared);
        let task = std::thread::spawn(move || {
            let mut pumps = Vec::new();
            for client in listener.incoming() {
                if seen.stop.load(Ordering::SeqCst) {
                    break;
                }
                let client = client.unwrap();
                let server = TcpStream::connect(("127.0.0.1", target)).unwrap();
                seen.streams
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend([client.try_clone().unwrap(), server.try_clone().unwrap()]);
                let waiting = Arc::new(AtomicBool::new(false));
                let up = (client.try_clone().unwrap(), server.try_clone().unwrap());
                let (shared, held) = (Arc::clone(&seen), Arc::clone(&waiting));
                pumps.push(std::thread::spawn(move || requests(up, &shared, &held)));
                let shared = Arc::clone(&seen);
                pumps.push(std::thread::spawn(move || {
                    replies((server, client), &shared, &waiting);
                }));
            }
            for pump in pumps {
                pump.join().unwrap();
            }
        });
        Self {
            port,
            shared,
            task: Some(task),
        }
    }

    fn arm(&self, fault: Fault) {
        self.shared.fault.store(code(fault), Ordering::SeqCst);
    }

    fn fired(&self) -> usize {
        self.shared.fired.load(Ordering::SeqCst)
    }
}

fn close(one: &TcpStream, other: &TcpStream) {
    let _ = one.shutdown(Shutdown::Both);
    let _ = other.shutdown(Shutdown::Both);
}

fn requests((mut from, mut to): (TcpStream, TcpStream), shared: &Shared, waiting: &AtomicBool) {
    let mut chunk = vec![0_u8; 1 << 16];
    let mut tail: Vec<u8> = Vec::new();
    while let Ok(n @ 1..) = from.read(&mut chunk) {
        let mut window = std::mem::take(&mut tail);
        window.extend_from_slice(&chunk[..n]);
        // one byte short of the needle, so that a command seen is not seen again in the next chunk
        tail = window[window.len().saturating_sub(EXEC.len() - 1)..].to_vec();
        if has(&window, EXEC) {
            let armed = shared.fault.swap(NO_FAULT, Ordering::SeqCst);
            if armed == code(Fault::DropRequest) {
                shared.fired.fetch_add(1, Ordering::SeqCst);
                break;
            }
            // never cleared: whatever is sent after the `EXEC` must not let its answer through
            if armed == code(Fault::DropAnswer) {
                waiting.store(true, Ordering::SeqCst);
            }
        }
        if to.write_all(&chunk[..n]).is_err() {
            break;
        }
    }
    close(&from, &to);
}

fn replies((mut from, mut to): (TcpStream, TcpStream), shared: &Shared, waiting: &AtomicBool) {
    let mut chunk = vec![0_u8; 1 << 16];
    while let Ok(n @ 1..) = from.read(&mut chunk) {
        if waiting.load(Ordering::SeqCst) {
            // the answer of EXEC is the first array after the +QUEUED lines: the server has applied it
            if chunk[0] == b'*' || has(&chunk[..n], b"\r\n*") {
                shared.fired.fetch_add(1, Ordering::SeqCst);
                break;
            }
            continue;
        }
        if to.write_all(&chunk[..n]).is_err() {
            break;
        }
    }
    close(&from, &to);
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        for stream in self
            .shared
            .streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
        {
            let _ = stream.shutdown(Shutdown::Both);
        }
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

/// Go `resolve`, `settleEarlier`: the server applied the transaction and the client never got the answer; the flusher
/// asks for the marker, finds it and does not send the counts again. The mirror: the request never reached the server,
/// the marker is not there, the counts are sent once.
#[test]
fn a_lost_answer_is_settled_by_the_marker_and_never_counted_twice() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    for (fault, name) in [
        (Fault::DropAnswer, "applied, answer lost"),
        (Fault::DropRequest, "request lost"),
    ] {
        run(|handle| async move {
            let server = Server::fresh(&handle, port).await;
            let proxy = Proxy::start(server.port);
            let relay = start(&handle, proxy.port).await;
            evaluate(&relay);
            proxy.arm(fault);
            let flusher = flusher(&relay);
            flusher.flush(&NoWait).await;
            assert_eq!(proxy.fired(), 1, "{name}: the fault happened");
            let stats = flusher.stats();
            assert_eq!(
                (stats.chunks(), stats.written(), stats.dropped()),
                (1, 6, 0),
                "{name}"
            );
            assert_eq!(flusher.owed_count(), 0, "{name}");
            // the counts in the server are the true counts, read through a second connection
            assert_counted(&server, name).await;
            // one EXEC ran on the server in both cases: not sent again when applied, sent once when it never arrived
            assert_eq!(server.calls("exec").await, 1, "{name}");
            assert!(
                server.calls("get").await >= 1,
                "{name}: the marker was asked for"
            );
            assert_eq!(
                markers(&server).await.len(),
                1,
                "{name}: the marker is there"
            );
            relay.stop().await;
        });
    }
}

/// A command refused inside an applied `EXEC`: the other commands are applied and only the refused counts are told
/// as dropped (Go `judgeCommitted`, `lostUses`).
#[test]
fn a_command_refused_inside_an_applied_transaction_drops_only_its_own_counts() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    // (what to break, hour alpha, day alpha, last use present, written, dropped)
    for (broken, hour, day, last, written, dropped) in [
        // the last-use set is a string: ZADD is refused, every count is in
        (LAST_KEY, "4", "4", false, 6, 0),
        // the hourly bucket is a string: its counts are refused, the daily ones are in; the hourly series loses 6
        // uses (Go counts the refused counters only)
        (HOUR_KEY, "", "4", true, 0, 6),
    ] {
        run(|handle| async move {
            let server = Server::fresh(&handle, port).await;
            assert_eq!(server.cli(&["SET", broken, "x"]).await, "OK");
            let relay = start(&handle, port).await;
            evaluate(&relay);
            let flusher = flusher(&relay);
            flusher.flush(&NoWait).await;
            let stats = flusher.stats();
            assert_eq!(
                (stats.written(), stats.dropped(), flusher.owed_count()),
                (written, dropped, 0),
                "{broken}"
            );
            if broken != HOUR_KEY {
                assert_eq!(count(&server, HOUR_KEY, "alpha").await, hour, "{broken}");
            }
            assert_eq!(count(&server, DAY_KEY, "alpha").await, day, "{broken}");
            assert_eq!(count(&server, DAY_KEY, "beta").await, "2", "{broken}");
            assert_eq!(
                server.cli(&["ZSCORE", LAST_KEY, "alpha"]).await == AT.to_string(),
                last,
                "{broken}"
            );
            assert_eq!(
                server.calls("exec").await,
                1,
                "{broken}: nothing is sent again"
            );
            assert_eq!(relay.log.lines_with("refused some of its commands"), 1);
            relay.stop().await;
        });
    }
}

/// `FlagsPerTransaction`: a flag set of 501 flags is two transactions with a marker each, at the names of Go
/// `newMarker` (`<instance>` and `<instance>-1`).
#[test]
fn more_than_500_flags_of_one_set_are_two_transactions_with_two_markers() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let flags: String = (0..501)
            .map(|n| {
                format!("f{n:04}:\n  variations: {{a: A}}\n  defaultRule: {{name: default, variation: a}}\n")
            })
            .collect();
        let server = Server::fresh(&handle, port).await;
        let relay = with(&handle, port, &flags).await;
        let answer = relay.post(
            "/ofrep/v1/evaluate/flags",
            &key_header(),
            r#"{"context":{"targetingKey":"someone"}}"#,
        );
        assert_eq!(answer.status, 200);
        let flusher = flusher(&relay);
        flusher.flush(&NoWait).await;
        let taken = flusher.stats();
        assert_eq!(
            (taken.chunks(), taken.written(), taken.dropped()),
            (2, 501, 0)
        );
        assert_eq!(server.calls("exec").await, 2);
        assert_eq!(server.cli(&["HLEN", HOUR_KEY]).await, "501");
        assert_eq!(server.cli(&["HLEN", DAY_KEY]).await, "501");
        assert_eq!(server.cli(&["ZCARD", LAST_KEY]).await, "501");
        let held = markers(&server).await;
        assert_eq!(held.len(), 2, "{held:?}");
        let prefix = "semaphore:usage:v1:{tenant}:m:";
        let mut names: Vec<&str> = held.iter().filter_map(|k| k.strip_prefix(prefix)).collect();
        names.sort_by_key(|n| n.len());
        assert_eq!(names[1], format!("{}-1", names[0]));
        relay.stop().await;
    });
}

/// The fields of `/info` that tell of the segments, the exporter and the unknown fields.
fn segment_fields(info: &Value) -> Vec<(&'static str, Value)> {
    let config = info.at("config");
    let mut got: Vec<(&str, Value)> = [
        "segmentStores",
        "segmentBindings",
        "exporters",
        "unknownFields",
    ]
    .map(|field| (field, config.at(field).clone()))
    .to_vec();
    let states = config
        .at("flagSets")
        .as_array()
        .and_then(|sets| sets.first())
        .map(|set| set.at("segments").at("dynamicStates").clone());
    got.extend(states.map(|states| ("dynamicStates", states)));
    got
}

/// The same fields of a fixture, which holds them at its top.
fn wanted_fields(want: &Value) -> Vec<(&'static str, Value)> {
    [
        "segmentStores",
        "segmentBindings",
        "exporters",
        "unknownFields",
        "dynamicStates",
    ]
    .map(|field| (field, want.at(field).clone()))
    .to_vec()
}

const SNAP_SET: &str = "semaphore:segment:{snap}";
const ALWAYS_SET: &str = "semaphore:segment:{always}";
const ALWAYS_META: &str = "semaphore:segment:{always}:meta";

/// The version key of one set, and the members and the writer's metadata of another.
async fn seed_the_sets(server: &Server) {
    server
        .cli(&["SET", "semaphore:segment:snap:version", "1"])
        .await;
    server.cli(&["SADD", ALWAYS_SET, "z"]).await;
    server
        .cli(&[
            "HSET",
            ALWAYS_META,
            "version",
            "4",
            "updatedAt",
            "2026-12-20T10:00:00.5+02:00",
            "members",
            "7",
            "layout",
            "set",
            "mode",
            "snapshot",
        ])
        .await;
}

/// The flag file, the segments file and the flag set files of the rows; a second flag set of the same segments file, so
/// one binding serves both.
fn segment_files() -> TempDir {
    let dir = TempDir::new();
    let second = format!(
        "name: t\napiKeys: [{}]\nflags: [{{key: f.yaml}}]\nsegments: [{{key: segs.yaml}}]\n",
        rig::decode(TENANT)
    );
    for (file, text) in [
        (
            "f.yaml",
            "f:\n  colour: blue\n  variations: {on: true, off: false}\n  targeting:\n    - query: targetingKey in segment(\"look\")\n      variation: on\n    - query: targetingKey in segment(\"snap\")\n      variation: on\n    - query: targetingKey in segment(\"always\")\n      variation: on\n  defaultRule: {variation: off}\n",
        ),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nflavour: x\nsegments:\n  - {name: snap, connection: v, mode: snapshot, key: \"semaphore:segment:{snap}\", version: {key: \"semaphore:segment:snap:version\", interval: 1s}}\n  - {name: always, connection: v, mode: snapshot, key: \"semaphore:segment:{always}\"}\n  - {name: look, connection: v, mode: lookup, key: \"semaphore:segment:{look}\", version: {key: \"semaphore:segment:look:version\", interval: 1s}}\n",
        ),
        (
            "flagsets/s.yaml",
            "name: s\nflags: [{key: f.yaml}]\nsegments: [{key: segs.yaml}]\n",
        ),
        ("flagsets/t.yaml", second.as_str()),
    ] {
        rig::write(&dir, file, text);
    }
    dir
}

/// The names of spans and commands that no export holds yet.
fn not_exported(collector: &Collector) -> Vec<&'static str> {
    [
        "segments snapshot refresh",
        "segments version check",
        "segments hold refresh",
        "SSCAN",
        "HMGET",
    ]
    .into_iter()
    .filter(|name| !collector.holds(name))
    .collect()
}

/// The body of `GET /info`, none while the listener is not there.
fn info(ops: u16) -> Option<Value> {
    let mut stream = TcpStream::connect(("127.0.0.1", ops)).ok()?;
    stream.set_read_timeout(Some(BOUND)).ok()?;
    stream
        .write_all(b"GET /info HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n\r\n")
        .ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    let (_, body) = answer.split_once("\r\n\r\n")?;
    sr_json::parse(body.as_bytes()).ok()
}

/// The `part` of `GET /info` once it is `want`, or the last one seen: the first pulls run beside the start.
fn info_when<T: PartialEq + Default>(ops: u16, part: impl Fn(&Value) -> T, want: &T) -> T {
    let mut got = T::default();
    until(|| {
        if let Some(answer) = info(ops) {
            got = part(&answer);
        }
        got == *want
    });
    got
}

fn relay_process(dir: &TempDir) -> common::Relay {
    let config = dir.path().join("bootstrap.yaml");
    common::Relay::start(
        dir.path(),
        &[],
        &[
            ("SEMAPHORE_CONFIG", config.to_str().unwrap()),
            ("OTEL_BSP_SCHEDULE_DELAY", "100"),
        ],
    )
}

struct Case {
    name: &'static str,
    break_the_set: bool,
    /// Restart while the flag set files cannot be listed: what is served comes from `cacheDir`.
    restart: bool,
    want: &'static str,
}

// the `want` of each row is what semaphore served for the same files and the same store
#[test]
fn info_tells_of_segments_exporters_and_unknown_fields_as_semaphore_does() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    let cases = [
        Case {
            name: "every set held",
            break_the_set: false,
            restart: false,
            want: include_str!("fixtures/info_config/segments.json"),
        },
        Case {
            name: "a set of the wrong type",
            break_the_set: true,
            restart: false,
            want: include_str!("fixtures/info_config/segments_broken.json"),
        },
        Case {
            name: "restored from cacheDir",
            break_the_set: false,
            restart: true,
            want: include_str!("fixtures/info_config/segments.json"),
        },
    ];
    for case in cases {
        run(|handle| async move {
            let server = Server::fresh(&handle, port).await;
            if case.break_the_set {
                server.cli(&["SET", SNAP_SET, "text"]).await;
            } else {
                server.cli(&["SADD", SNAP_SET, "a", "b", "c"]).await;
            }
            seed_the_sets(&server).await;
            let dir = segment_files();
            let (api, ops, gone) = (free_port(), free_port(), free_port());
            let collector = Collector::start("");
            let valkey = |port: u16| format!("{{type: valkey, addresses: [\"127.0.0.1:{port}\"]}}");
            let yaml = format!(
                "version: 2\nconnections:\n  v: {v}\n  spare: {v}\n  gone: {other}\n  control: {{type: file, path: {path}}}\nexporters:\n  counts: {{kind: valkey, eventType: usage, connection: v, flushInterval: 1h}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, address: \"127.0.0.1:{ops}\", role: ops}}\nobservability:\n  tracing: {{otlpEndpoint: \"{otlp}\"}}\ncacheDir: {path}/cache\n",
                v = valkey(port),
                other = valkey(gone),
                path = dir.path().display(),
                otlp = collector.url(),
            );
            rig::write(&dir, "bootstrap.yaml", &yaml);
            let mut running = relay_process(&dir);
            let want = sr_json::parse(case.want.as_bytes()).unwrap();
            let got = info_when(ops, segment_fields, &wanted_fields(&want));
            assert_eq!(
                got,
                wanted_fields(&want),
                "{}: {}",
                case.name,
                running.output()
            );
            // the background work of the segments is traced by the running relay, not only by its parts
            until(|| not_exported(&collector).is_empty());
            assert_eq!(
                not_exported(&collector),
                Vec::<&str>::new(),
                "{}",
                case.name
            );
            if case.restart {
                // SIGTERM: the copy is written by the time the relay is gone
                running.signal("TERM");
                assert_eq!(running.code(), Some(0), "{}", case.name);
                let flagsets = dir.path().join("flagsets");
                std::fs::set_permissions(&flagsets, std::fs::Permissions::from_mode(0o000))
                    .unwrap();
                let listed = std::fs::read_dir(&flagsets).is_ok();
                let restarted = relay_process(&dir);
                let bindings = |info: &Value| info.at("config").at("segmentBindings").clone();
                let kept = want.at("segmentBindings").clone();
                let mut got = None;
                until(|| {
                    got = info(ops).map(|answer| bindings(&answer));
                    got.as_ref() == Some(&kept)
                });
                drop(restarted);
                std::fs::set_permissions(&flagsets, std::fs::Permissions::from_mode(0o700))
                    .unwrap();
                assert!(!listed, "{}: the modes are not enforced", case.name);
                assert_eq!(got, Some(kept), "{}", case.name);
            }
        });
    }
}
