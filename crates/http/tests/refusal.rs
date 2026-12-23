//! The refusal of a wrong or missing API key: its answer, and everything it must not reach (the body, the log, the
//! segment store, the usage ledger). The public surface is the router of the main port and its listener.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::type_complexity
)]

#[path = "../../core/tests/seg_support/mod.rs"]
mod seg_support;
mod support;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use seg_support::{bound, ManualTicker, MemoryStore};
use sr_config::{ApiKey, Flags, SegmentsDocument};
use sr_core::segments::{ConnStates, SegmentSetup, Store};
use sr_core::state::{FlagSetState, Registry, SegmentsHandle, Snapshot, Status};
use sr_core::usage::UsageLedger;
use sr_eval::Queries;
use sr_http::auth::Refusal;
use sr_http::listen::{serve, Env, Limits, Server, Stats};
use sr_http::ofrep::{evaluate_bulk, evaluate_one};
use sr_http::server::{router, AppState, MainRoute, MainService, Settings};
use sr_http::service::{Response, Service};
use sr_log::Logger;
use sr_rt::net::TcpListener;
use sr_rt::{oneshot, Handle, ManualTimer};
use support::{at, logger, request, run, Chunks};

/// The key of the one flag set.
const KEY: &str = "cmVmdXNhbC1rZXk=";
/// A key that no flag set has, of the same length.
const WRONG: &str = "cmVmdXNhbC1ub3A=";
const ONE: &str = "/ofrep/v1/evaluate/flags/gated";
const BULK: &str = "/ofrep/v1/evaluate/flags";
const CONTEXT: &str = r#"{"context":{"targetingKey":"user-7"}}"#;
const BODY_KEY: &str = "{\"message\":\"Unauthorized\"}\n";
const BODY_BEARER: &str =
    "{\"message\":\"authenticating the API key: code=401, message=invalid key\"}\n";
const BODY_MISSING: &str = "{\"message\":\"missing value in request header\"}\n";
const BODY_INVALID: &str = "{\"message\":\"invalid value in request header\"}\n";

fn decoded(key: &str) -> String {
    String::from_utf8(sr_crypto::base64::Encoding::Standard.decode(key).unwrap()).unwrap()
}

struct Relay {
    app: MainService,
    state: AppState,
    store: Arc<MemoryStore>,
    ledger: Arc<UsageLedger>,
}

/// One keyed flag set whose flag asks a segment store, with a usage ledger.
fn relay() -> Relay {
    logged_relay(Logger::disabled())
}

/// [`relay`] with everything of it that can log writing to `log`.
fn logged_relay(log: Logger) -> Relay {
    let store = Arc::new(MemoryStore::new());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        call: bound(),
        states: ConnStates::logged(log.clone()),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    };
    let document = SegmentsDocument::from_yaml(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n",
    )
    .unwrap();
    let flags = Flags::from_yaml(
        "gated:\n  variations: {on: true, off: false}\n  targeting:\n    - name: beta\n      query: 'targetingKey in segment(\"beta\")'\n      variation: on\n  defaultRule: {variation: off}\n",
    )
    .unwrap()
    .0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .collect();
    let set = FlagSetState::new(
        "keyed".to_owned(),
        vec![ApiKey::from(decoded(KEY))],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
    .with_segments(
        terms,
        Some(SegmentsHandle(Arc::new(setup.build(&document.segments)))),
    );
    let registry = Arc::new(Registry::new().with_logger(log));
    registry.store(Snapshot::new(vec![set]));
    let ledger = Arc::new(UsageLedger::new());
    let state = AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: at(0),
        settings: Arc::new(Settings {
            usage: Some(Arc::clone(&ledger)),
            ..Settings::default()
        }),
    };
    Relay {
        app: router(state.clone()),
        state,
        store,
        ledger,
    }
}

async fn send(app: &MainService, method: &str, path: &str, lines: &[(&str, &[u8])]) -> Response {
    let mut all: Vec<(&str, &[u8])> = vec![("content-type", b"application/json")];
    all.extend_from_slice(lines);
    let mut body = Chunks::of(CONTEXT.as_bytes());
    app.call(request(method, path, &all, &mut body)).await
}

fn text(response: &Response) -> String {
    String::from_utf8_lossy(&response.body).into_owned()
}

#[test]
fn the_refusals_are_the_bytes_of_semaphore() {
    run(|_| async {
        let relay = relay();
        let wrong = decoded(WRONG);
        let bearer = format!("Bearer {wrong}");
        let rows: [(&str, Vec<(&str, &[u8])>, &str, Refusal); 4] = [
            (
                "wrong x-api-key",
                vec![("x-api-key", wrong.as_bytes())],
                BODY_KEY,
                Refusal::Key,
            ),
            (
                "wrong bearer",
                vec![("authorization", bearer.as_bytes())],
                BODY_BEARER,
                Refusal::Bearer,
            ),
            ("no key", vec![], BODY_MISSING, Refusal::Missing),
            (
                "no scheme",
                vec![("authorization", wrong.as_bytes())],
                BODY_INVALID,
                Refusal::Invalid,
            ),
        ];
        for (name, lines, body, refusal) in rows {
            assert_eq!(refusal.body(), body, "{name}");
            for path in [ONE, BULK] {
                let response = send(&relay.app, "POST", path, &lines).await;
                assert_eq!(response.status, 401, "{name} {path}");
                for (header, value) in [
                    ("content-type", "application/json"),
                    ("cache-control", "private, no-store"),
                    ("vary", "Authorization, X-API-Key, Origin"),
                    ("x-content-type-options", "nosniff"),
                ] {
                    assert_eq!(
                        response.headers.get(header),
                        Some(value.as_bytes()),
                        "{name} {path}"
                    );
                }
                assert_eq!(text(&response), body, "{name} {path}");
            }
        }
    });
}

/// The early refusal covers the evaluation routes and nothing else.
#[test]
fn what_is_no_evaluation_route_is_not_refused() {
    run(|_| async {
        let relay = relay();
        let wrong = decoded(WRONG);
        for (method, path) in [
            ("POST", "/ofrep/v1/evaluate/flags/"),
            ("POST", "/ofrep/v1/evaluate/flags/a/b"),
            ("POST", "//ofrep/v1/evaluate/flags"),
            ("POST", "/ofrep/v1/evaluate"),
            ("GET", BULK),
            ("GET", ONE),
        ] {
            let lines = [("x-api-key", wrong.as_bytes())];
            let response = send(&relay.app, method, path, &lines).await;
            assert_eq!(response.status, 404, "{method} {path}");
        }
    });
}

#[test]
fn the_body_of_a_refused_request_is_never_asked_for() {
    run(|_| async {
        let relay = relay();
        for path in [ONE, BULK] {
            let mut body = Chunks::of(CONTEXT.as_bytes());
            let asked = Arc::clone(&body.asked);
            let lines = [("x-api-key", decoded(WRONG))];
            let response = relay
                .app
                .call(request("POST", path, &lines, &mut body))
                .await;
            assert_eq!(response.status, 401, "{path}");
            assert!(!asked.load(Ordering::SeqCst), "{path}");
        }
    });
}

/// A relay behind a real listener on loopback, stopped by the body of the test.
fn listening(
    handle: &Handle,
    body: impl FnOnce(std::net::SocketAddr),
) -> (oneshot::Sender<()>, sr_rt::JoinHandle<()>) {
    let socket = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 16).unwrap();
    let address = socket.local_addr().unwrap();
    let env = Env {
        handle: handle.clone(),
        timer: Arc::new(ManualTimer::new()),
        log: logger().0,
        stats: Arc::new(Stats::default()),
    };
    let server = Server {
        socket,
        service: Arc::new(relay().app),
        tls: None,
        limits: Limits::api(true, std::time::Duration::ZERO),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let served = handle.spawn(serve(server, env, async move {
        let _ = stopped.await;
    }));
    body(address);
    (stop, served)
}

/// HTTP/1.1: the client has sent its head and none of its body. It reads the 401, no `100 Continue` before it, and the
/// connection ends.
#[test]
fn http1_answers_before_the_body_and_closes() {
    run(|handle| async move {
        let (stop, served) = listening(&handle, |address| {
            let wrong = decoded(WRONG);
            for (name, expect) in [("plain", ""), ("expect", "Expect: 100-continue\r\n")] {
                let mut stream = TcpStream::connect(address).unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(60)))
                    .unwrap();
                let head = format!(
                    "POST {ONE} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {wrong}\r\nContent-Type: application/json\r\nContent-Length: 1000000\r\n{expect}\r\n"
                );
                stream.write_all(head.as_bytes()).unwrap();
                let mut seen = Vec::new();
                stream.read_to_end(&mut seen).unwrap();
                let seen = String::from_utf8_lossy(&seen);
                assert!(seen.starts_with("HTTP/1.1 401 "), "{name}: {seen}");
                assert!(seen.contains("\r\nconnection: close\r\n"), "{name}: {seen}");
                assert!(seen.ends_with(BODY_KEY), "{name}: {seen}");
            }
        });
        let _ = stop.send(());
        served.await.unwrap();
    });
}

/// A flood of refusals writes no log line at any level, from the routes or from the listener in front of them.
#[test]
fn refusals_write_no_log_line() {
    run(|handle| async move {
        let (log, capture) = logger();
        let relay = logged_relay(log.clone());
        let socket = TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let address = socket.local_addr().unwrap();
        let env = Env {
            handle: handle.clone(),
            timer: Arc::new(ManualTimer::new()),
            log,
            stats: Arc::new(Stats::default()),
        };
        let server = Server {
            socket,
            service: Arc::new(relay.app),
            tls: None,
            limits: Limits::api(true, std::time::Duration::ZERO),
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let served = handle.spawn(serve(server, env, async move {
            let _ = stopped.await;
        }));
        let wrong = decoded(WRONG);
        for round in 0..50 {
            for path in [ONE, BULK] {
                let mut stream = TcpStream::connect(address).unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(60)))
                    .unwrap();
                let head = format!(
                    "POST {path} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {wrong}\r\nContent-Length: 2\r\n\r\n{{}}"
                );
                stream.write_all(head.as_bytes()).unwrap();
                let mut seen = Vec::new();
                let _ = stream.read_to_end(&mut seen);
                assert!(seen.starts_with(b"HTTP/1.1 401 "), "{round} {path}");
            }
        }
        // read before the stop: the listener tells how it closed, which is no line about a refusal
        let written = capture.text();
        let _ = stop.send(());
        served.await.unwrap();
        assert_eq!(written, "");
    });
}

/// The accepted key reaches both doubles, so their silence under refusals says something.
#[test]
fn the_accepted_key_reaches_the_store_and_the_ledger() {
    run(|_| async {
        let relay = relay();
        let key = decoded(KEY);
        let lines = [("x-api-key", key.as_bytes())];
        let response = send(&relay.app, "POST", ONE, &lines).await;
        assert_eq!(response.status, 200);
        assert!(relay.store.calls() > 0);
        assert_eq!(relay.ledger.drain().len(), 1);
    });
}

/// Every route the router serves, without a key and with a wrong one: a 401, or an answer that holds no flag and
/// reaches neither the segment store nor the ledger. The routes are the list the router is built from.
#[test]
fn no_route_of_the_main_port_gives_a_flag_without_a_key() {
    run(|_| async {
        let relay = relay();
        let wrong = decoded(WRONG);
        for route in MainRoute::ALL {
            let path = route.path().replace("{flagKey}", "gated");
            for method in ["GET", "POST", "PUT", "DELETE", "HEAD", "PATCH"] {
                for credential in [None, Some(wrong.as_bytes())] {
                    let lines: Vec<(&str, &[u8])> = credential
                        .map(|key| ("x-api-key", key))
                        .into_iter()
                        .collect();
                    let response = send(&relay.app, method, &path, &lines).await;
                    let body = text(&response);
                    assert!(
                        response.status == 401 || !body.contains("gated"),
                        "{method} {path}: {} {body}",
                        response.status
                    );
                }
            }
        }
        assert_eq!(relay.store.calls(), 0);
        assert_eq!(relay.ledger.drain().len(), 0);
    });
}

/// A handler that is reached without the main service around it checks the key itself.
#[test]
fn a_handler_on_its_own_refuses_too() {
    run(|_| async {
        let relay = relay();
        let lines = [("x-api-key", decoded(WRONG))];
        let mut body = Chunks::of(CONTEXT.as_bytes());
        let one = evaluate_one(&relay.state, None, request("POST", ONE, &lines, &mut body)).await;
        let mut body = Chunks::of(CONTEXT.as_bytes());
        let bulk =
            evaluate_bulk(&relay.state, None, request("POST", BULK, &lines, &mut body)).await;
        assert_eq!(one.status, 401);
        assert_eq!(bulk.status, 401);
        assert_eq!(relay.store.calls(), 0);
    });
}

/// The key of an accepted request is looked up once, in one snapshot: a reload that lands after the check and before
/// the handler runs does not change the answer of this request, and the next request sees it.
#[test]
fn an_accepted_request_is_answered_from_the_snapshot_that_accepted_it() {
    run(|_| async {
        let lines = [
            ("x-api-key", decoded(KEY)),
            ("content-type", "application/json".to_owned()),
        ];
        for path in [ONE, BULK] {
            let relay = relay();
            let mut body = Chunks::of(CONTEXT.as_bytes());
            let pending = relay.app.call(request("POST", path, &lines, &mut body));
            relay.state.registry.store(Snapshot::new(Vec::new()));
            let response = pending.await;
            assert_eq!(response.status, 200, "{path}");
            assert!(text(&response).contains("gated"), "{path}");
            let mut body = Chunks::of(CONTEXT.as_bytes());
            let next = relay
                .app
                .call(request("POST", path, &lines, &mut body))
                .await;
            assert_eq!(next.status, 401, "{path}");
        }
    });
}

/// Seeded stand-in for the property test: no request without the key reaches evaluation, the store or the ledger.
#[test]
fn a_refused_request_reaches_nothing() {
    run(|_| async {
        let key = decoded(KEY);
        let wrong = decoded(WRONG);
        let pieces: [Vec<u8>; 9] = [
            format!("Bearer {wrong}").into_bytes(),
            format!("Basic {wrong}").into_bytes(),
            format!("bearer {wrong}").into_bytes(),
            key.as_bytes()[1..].to_vec(),
            format!("{key}x").into_bytes(),
            format!("Bearer  {key}").into_bytes(),
            b"Bearer ".to_vec(),
            b" \t".to_vec(),
            Vec::new(),
        ];
        let seed = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
        let next = |bound: u64| {
            let mut x = seed.load(Ordering::Relaxed);
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            seed.store(x, Ordering::Relaxed);
            x % bound
        };
        let relay = relay();
        for round in 0..512 {
            let lines: Vec<(&str, Vec<u8>)> = (0..next(4))
                .map(|_| {
                    let name = ["x-api-key", "authorization"][next(2) as usize];
                    let value = if next(2) == 0 {
                        pieces[next(pieces.len() as u64) as usize].clone()
                    } else {
                        (0..next(80))
                            .map(|_| {
                                let byte = next(0xE1) as u8;
                                match byte {
                                    0 => b'\t',
                                    1..=0x5F => byte + 0x1F,
                                    _ => byte + 0x1F,
                                }
                            })
                            .filter(|&b| b != 0x7F)
                            .collect()
                    };
                    (name, value)
                })
                .collect();
            let path = [ONE, BULK, "/ofrep/v1/evaluate/flags/%2F%ff"][next(3) as usize];
            let mut body = Chunks::of(CONTEXT.as_bytes());
            let response = relay
                .app
                .call(request("POST", path, &lines, &mut body))
                .await;
            assert_eq!(response.status, 401, "round {round} {path} {lines:?}");
            assert!(
                [BODY_KEY, BODY_BEARER, BODY_MISSING, BODY_INVALID]
                    .contains(&text(&response).as_str()),
                "round {round}"
            );
        }
        assert_eq!(relay.store.calls(), 0);
        assert_eq!(relay.ledger.drain().len(), 0);
    });
}

/// HTTP/2: the answer comes while the request stream is open with no data, and the connection serves the next request.
#[test]
fn http2_answers_before_the_data_and_keeps_the_connection() {
    run(|handle| async move {
        let (stop, served) = listening(&handle, |address| {
            let wrong = decoded(WRONG);
            let stream = TcpStream::connect(address).unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(60)))
                .unwrap();
            let mut client = support::h2::H2::start(stream, &[]);
            for stream in [1, 3] {
                let headers = [("x-api-key", wrong.as_str()), ("content-length", "1000000")];
                let head = client.head(stream, "POST", ONE, &headers, false);
                client.send(&head);
                assert_eq!(client.status_of(stream), "401", "{stream}");
            }
        });
        let _ = stop.send(());
        served.await.unwrap();
    });
}
