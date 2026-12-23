//! Byte parity with semaffore: requests and the answers its release build of the pinned commit gave to them, over a
//! file source holding `fixtures/wire/flags.yaml`. Only the `date` header is masked. `{KEY}` stands for the API key.
//! `fixtures/wire/h2` holds what `curl --http2-prior-knowledge -i --raw` printed for the same requests.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{Registry, Status};
use sr_h2::hpack::Decoder;
use sr_http::listen::{serve, Env, Limits, Server, Stats};
use sr_http::server::{ops_router, router, AppState, Settings};
use sr_http::service::Service;
use sr_rt::net::TcpListener;
use sr_rt::{oneshot, Handle, ManualTimer};
use support::{at, logger, run};

/// `wire-parity-key`.
const KEY: &str = "d2lyZS1wYXJpdHkta2V5";
const FLAGS: &str = include_str!("fixtures/wire/flags.yaml");
/// The rows recorded.
const ROWS: usize = 53;

struct Files(BTreeMap<String, String>);

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok(self
                .0
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(body.clone()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.0.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(body.clone()),
                body: body.clone().into_bytes(),
            })
        })
    }
}

fn key() -> String {
    String::from_utf8(sr_crypto::base64::Encoding::Standard.decode(KEY).unwrap()).unwrap()
}

/// The state of the relay the answers were recorded from.
async fn state(handle: &Handle) -> AppState {
    let files = Files(BTreeMap::from([
        ("flags/f.yaml".to_owned(), FLAGS.to_owned()),
        (
            "sets/main.yaml".to_owned(),
            format!(
                "name: main\napiKeys: [{}]\nflags:\n  - {{key: flags/f.yaml}}\n",
                key()
            ),
        ),
    ]));
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "fs".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(files);
    let mut loader = Loader::new(
        handle,
        config,
        BTreeMap::from([("fs".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    loader.pass().await;
    AppState {
        registry,
        status,
        clock: at(1_800_000_000),
        settings: Arc::new(Settings {
            version: "v0.1.0".to_owned(),
            ..Settings::default()
        }),
    }
}

fn answer(address: SocketAddr, request: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).unwrap();
    // a ceiling for a test that would hang; no test waits it out
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    stream.write_all(request).unwrap();
    let mut out = Vec::new();
    if let Err(error) = stream.read_to_end(&mut out) {
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    }
    out
}

fn masked(answer: &[u8]) -> String {
    String::from_utf8_lossy(answer)
        .split("\r\n")
        .map(|line| {
            if line.starts_with("date: ") {
                "date: <date>"
            } else {
                line
            }
        })
        .collect::<Vec<_>>()
        .join("\r\n")
}

fn fill(request: &[u8]) -> Vec<u8> {
    String::from_utf8(request.to_vec())
        .unwrap()
        .replace("{KEY}", &key())
        .into_bytes()
}

type Served = (SocketAddr, oneshot::Sender<()>, sr_rt::JoinHandle<()>);

fn listening(handle: &Handle, service: Arc<dyn Service>) -> Served {
    let socket = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 64).unwrap();
    let address = socket.local_addr().unwrap();
    let env = Env {
        handle: handle.clone(),
        timer: Arc::new(ManualTimer::new()),
        log: logger().0,
        stats: Arc::new(Stats::default()),
    };
    let server = Server {
        socket,
        service,
        tls: None,
        limits: Limits::api(true, Duration::ZERO),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let served = handle.spawn(serve(server, env, async move {
        let _ = stopped.await;
    }));
    (address, stop, served)
}

#[test]
fn the_answers_are_the_bytes_of_semaffore() {
    run(|handle| async move {
        let state = state(&handle).await;
        let api = listening(&handle, Arc::new(router(state.clone())));
        let ops = listening(&handle, Arc::new(ops_router(state)));
        let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/wire");
        let mut rows: Vec<String> = std::fs::read_dir(folder)
            .unwrap()
            .filter_map(|entry| entry.unwrap().file_name().into_string().ok())
            .filter_map(|name| name.strip_suffix(".req").map(str::to_owned))
            .collect();
        rows.sort();
        assert_eq!(rows.len(), ROWS);
        let mut failures = Vec::new();
        for row in &rows {
            let request = std::fs::read(format!("{folder}/{row}.req")).unwrap();
            let want = std::fs::read(format!("{folder}/{row}.res")).unwrap();
            let address = if row.contains("-ops-") { ops.0 } else { api.0 };
            let got = masked(&answer(address, &fill(&request)));
            let want = masked(&want);
            if got != want {
                failures.push(format!("{row}\n--- semaffore\n{want:?}\n--- port\n{got:?}"));
            }
        }
        for (_, stop, served) in [api, ops] {
            let _ = stop.send(());
            served.await.unwrap();
        }
        assert!(
            failures.is_empty(),
            "{} of {ROWS} rows differ:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// The same routes over HTTP/2 with prior knowledge: a probe and a refusal.
#[test]
fn http2_reaches_the_routes() {
    run(|handle| async move {
        let state = state(&handle).await;
        let api = listening(&handle, Arc::new(router(state)));
        let stream = TcpStream::connect(api.0).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        let mut client = support::h2::H2::start(stream, &[]);
        client.get(1, "/health");
        client.request(3, "POST", "/ofrep/v1/evaluate/flags", true);
        let answers = client.answers(2);
        let cases = [
            (1, "200", "{\"initialized\":true}\n", "vary", "Origin"),
            (
                3,
                "401",
                "{\"message\":\"missing value in request header\"}\n",
                "cache-control",
                "private, no-store",
            ),
        ];
        for (stream, status, body, header, value) in cases {
            let answer = &answers[&stream];
            assert_eq!(answer.status, status, "{stream}");
            assert_eq!(answer.body, body.as_bytes(), "{stream}");
            assert_eq!(answer.headers[header], value, "{stream}");
            assert_eq!(
                answer.headers["content-length"],
                body.len().to_string(),
                "{stream}"
            );
            assert!(!answer.headers.contains_key("connection"), "{stream}");
        }
        drop(client);
        let _ = api.1.send(());
        api.2.await.unwrap();
    });
}

/// The answer of one recorded request sent over HTTP/2, written as `curl -i --raw` prints it.
fn answer_h2(address: SocketAddr, request: &str) -> String {
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap().split(' ');
    let (method, target) = (first.next().unwrap(), first.next().unwrap());
    let mut headers = vec![(":authority", "relay")];
    let mut declared = None;
    for line in lines {
        let (name, value) = line.split_once(": ").unwrap();
        match name {
            "host" | "connection" => {}
            "content-length" => {
                declared = Some(value.parse::<usize>().unwrap());
                headers.push((name, value));
            }
            _ => headers.push((name, value)),
        }
    }
    // the row of a body over the limit declares what it does not send over HTTP/1.1
    let body = match declared {
        Some(length) if length != body.len() => "x".repeat(length),
        _ => body.to_owned(),
    };
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    let mut client = support::h2::H2::start(stream, &[]);
    let block = client.head(1, method, target, &headers, body.is_empty());
    client.send(&block);
    let parts = body.as_bytes().chunks(16_384);
    let last = parts.len().saturating_sub(1);
    for (at, part) in parts.enumerate() {
        client.data(1, part, at == last);
    }
    let mut decoder = Decoder::new(4096, 1 << 22);
    let mut out = String::new();
    let mut ended = false;
    while !ended {
        let (frame, payload) = client.frame().expect("an answer");
        if frame.stream != 1 {
            continue;
        }
        match frame.kind {
            support::h2::HEADERS => {
                for field in decoder.decode(&payload).unwrap().fields {
                    let name = String::from_utf8(field.name).unwrap();
                    let value = String::from_utf8(field.value).unwrap();
                    match name.as_str() {
                        ":status" => out.push_str(&format!("HTTP/2 {value} \r\n")),
                        "date" => out.push_str("date: <date>\r\n"),
                        _ => out.push_str(&format!("{name}: {value}\r\n")),
                    }
                }
                out.push_str("\r\n");
                ended = frame.flags & 1 == 1;
            }
            support::h2::DATA => {
                out.push_str(&String::from_utf8_lossy(&payload));
                ended = frame.flags & 1 == 1;
            }
            _ => {}
        }
    }
    out
}

/// Differences from semaffore that are open (the change is in `src/h2.rs`); a row that starts to match fails the test
/// through its expected bytes. A 401: semaffore writes `content-length` after `date`, this relay before it. The refused
/// preflight: an empty 403 has no `content-length` from semaffore, this relay writes `0`, as Go does.
const REFUSED_PREFLIGHT: &str = "27-api-preflight-refused";

/// `recorded` as this relay answers `row`: it follows Go where an answer with no content has no `content-length`
/// (semaffore writes `0` on a 304 and on an empty answer to `HEAD`), and the open differences above.
fn as_ported(row: &str, request: &str, recorded: &str) -> String {
    let mut want = recorded.to_owned();
    if request.starts_with("HEAD ") || recorded.starts_with("HTTP/2 304 ") {
        want = want.replace("content-length: 0\r\n", "");
    }
    if recorded.starts_with("HTTP/2 401 ") {
        let start = want.find("content-length: ").unwrap();
        let end = start + want[start..].find("\r\n").unwrap() + 2;
        let line: String = want.drain(start..end).collect();
        let date = want.find("date: ").unwrap();
        want.insert_str(date, &line);
    }
    if row == REFUSED_PREFLIGHT {
        want = want.replace("date: <date>", "content-length: 0\r\ndate: <date>");
    }
    want
}

/// The recorded requests replayed over HTTP/2 with prior knowledge, against what `curl` printed for semaffore.
#[test]
fn the_answers_over_http2_are_those_of_semaffore() {
    run(|handle| async move {
        let state = state(&handle).await;
        let api = listening(&handle, Arc::new(router(state.clone())));
        let ops = listening(&handle, Arc::new(ops_router(state)));
        let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/wire");
        let mut rows: Vec<String> = std::fs::read_dir(format!("{folder}/h2"))
            .unwrap()
            .filter_map(|entry| entry.unwrap().file_name().into_string().ok())
            .filter_map(|name| name.strip_suffix(".res").map(str::to_owned))
            .collect();
        rows.sort();
        assert_eq!(rows.len(), ROWS);
        let mut failures = Vec::new();
        for row in &rows {
            let request = std::fs::read(format!("{folder}/{row}.req")).unwrap();
            let request = String::from_utf8(fill(&request)).unwrap();
            let want = std::fs::read(format!("{folder}/h2/{row}.res")).unwrap();
            let want = as_ported(row, &request, &String::from_utf8(want).unwrap());
            let address = if row.contains("-ops-") { ops.0 } else { api.0 };
            let got = answer_h2(address, &request);
            if got != want {
                failures.push(format!("{row}\n--- semaffore\n{want:?}\n--- port\n{got:?}"));
            }
        }
        for (_, stop, served) in [api, ops] {
            let _ = stop.send(());
            served.await.unwrap();
        }
        assert!(
            failures.is_empty(),
            "{} of {ROWS} rows differ:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
