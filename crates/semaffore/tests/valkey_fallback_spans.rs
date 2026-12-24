//! The client spans of a lookup whose transaction the server refuses: the call that was refused and the plain call
//! that follows are two round trips, each with its own client span. The original runs these against a container; here
//! the server is scripted to answer as Valkey 9.1 does, so the rows need none.

#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)]

#[path = "common/mod.rs"]
mod common;
#[path = "common/fake_valkey.rs"]
mod fake_valkey;
#[path = "common/manual.rs"]
mod manual;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_config::{Bootstrap, Connection, ValkeyConnection};
use sr_core::poll::Class;
use sr_core::segments::{Command, Store};
use sr_core::trace::{Component, PassTrace, SharedTracer};
use sr_otel::{InMemorySpanExporter, OtelTracer, Settings, SpanData, Variables};
use sr_otlp::trace::{SpanKind, Status};
use sr_rt::{race2, Handle, Race2};
use sr_valkey::{DialTracer, GlideOptions, RetryWaiter, ValkeyStore};

use common::{free_port, run, tracer_env, wiring};
use fake_valkey::Fake;
use manual::{became, ManualWaiter};

/// How a server answers the commands of a row.
#[derive(Clone, Copy, Default)]
struct Behaviour {
    /// The default user may not run `MULTI` or `EXEC`.
    refuse: bool,
    /// The key of the lookups holds a string.
    wrong_type: bool,
}

/// A scripted server; once `paused` it holds every command.
struct Server {
    fake: Fake,
    paused: Arc<AtomicBool>,
}

impl Server {
    fn start(handle: &Handle, behaviour: Behaviour) -> Self {
        let paused = Arc::new(AtomicBool::new(false));
        let held = Arc::clone(&paused);
        // the queued replies of each open transaction
        let queued: Mutex<Vec<(usize, Vec<String>)>> = Mutex::default();
        let fake = Fake::start(handle, move |number, words| {
            if held.load(Ordering::SeqCst) {
                return None;
            }
            let mut queued = queued.lock().unwrap_or_else(PoisonError::into_inner);
            let open = queued.iter().position(|(of, _)| *of == number);
            let name = words[0].as_str();
            let denied = || {
                format!(
                    "-NOPERM this user has no permissions to run the '{}' command\r\n",
                    name.to_ascii_lowercase()
                )
            };
            let reply = match name {
                "HELLO" => "%1\r\n+proto\r\n:3\r\n".to_owned(),
                "INFO" => bulk("role:master\r\n"),
                "CLUSTER" => "-ERR This instance has cluster support disabled\r\n".to_owned(),
                "MULTI" | "EXEC" if behaviour.refuse => denied(),
                "MULTI" => {
                    queued.push((number, Vec::new()));
                    "+OK\r\n".to_owned()
                }
                "EXEC" => {
                    let items = open.map(|at| queued.remove(at).1).unwrap_or_default();
                    format!("*{}\r\n{}", items.len(), items.concat())
                }
                _ => {
                    let reply = answer(words, behaviour);
                    match open {
                        Some(at) => {
                            queued[at].1.push(reply);
                            "+QUEUED\r\n".to_owned()
                        }
                        None => reply,
                    }
                }
            };
            Some(reply)
        });
        Self { fake, paused }
    }

    fn port(&self) -> u16 {
        self.fake.address.port()
    }
}

fn bulk(text: &str) -> String {
    format!("${}\r\n{text}\r\n", text.len())
}

fn answer(words: &[String], behaviour: Behaviour) -> String {
    match words[0].as_str() {
        "SMISMEMBER" if behaviour.wrong_type => {
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_owned()
        }
        "SMISMEMBER" => {
            let ids = words.len().saturating_sub(2);
            format!("*{ids}\r\n{}", ":0\r\n".repeat(ids))
        }
        "SSCAN" => "*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n".to_owned(),
        "GET" => "$-1\r\n".to_owned(),
        "SCARD" => ":1\r\n".to_owned(),
        "HMGET" => {
            let fields = words.len().saturating_sub(2);
            format!("*{fields}\r\n{}", "$-1\r\n".repeat(fields))
        }
        "PING" => "+PONG\r\n".to_owned(),
        _ => "+OK\r\n".to_owned(),
    }
}

fn connection(port: u16) -> ValkeyConnection {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], retry: {{attempts: 1}}, lookupTimeout: 2s}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n",
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

async fn store_of(handle: &Handle, port: u16, options: &GlideOptions) -> ValkeyStore {
    let timer = wiring(handle).timer;
    ValkeyStore::connect_with((handle, &timer), "v", &connection(port), options, &|_| None)
        .await
        .unwrap()
}

fn recording(handle: &Handle) -> (SharedTracer, Arc<InMemorySpanExporter>) {
    let exporter = Arc::new(InMemorySpanExporter::default());
    let settings = Settings::from_bootstrap(None, "test", Variables::default());
    let tracer = OtelTracer::with_simple_exporter(
        &settings,
        &tracer_env(handle),
        Arc::<InMemorySpanExporter>::clone(&exporter),
    );
    (Arc::new(tracer), exporter)
}

fn clients(exporter: &InMemorySpanExporter) -> Vec<SpanData> {
    let mut spans = exporter.finished_spans();
    spans.retain(|span| matches!(span.kind, SpanKind::Client));
    spans
}

fn attributes(span: &SpanData) -> Vec<(String, String)> {
    span.attributes
        .iter()
        .map(|pair| {
            let value = match pair.value() {
                sr_otlp::common::Value::String(text) => text.clone(),
                sr_otlp::common::Value::Int(number) => number.to_string(),
                other => format!("{other:?}"),
            };
            (pair.key().to_owned(), value)
        })
        .collect()
}

fn members() -> [Command; 1] {
    [Command::Members {
        key: "k".to_owned(),
        ids: vec!["a".to_owned()],
    }]
}

#[test]
fn a_refused_transaction_and_the_plain_call_after_it_each_have_a_client_span() {
    run(|handle| async move {
        let refuse = Behaviour {
            refuse: true,
            ..Behaviour::default()
        };
        let server = Server::start(&handle, refuse);
        let store = store_of(&handle, server.port(), &GlideOptions::default()).await;
        assert!(store.wait_up(common::BOUND).await);
        let (tracer, exporter) = recording(&handle);
        let root = tracer.background(Component::FlagSource, "lookup");
        let commands = members();
        let answered = store.round_trip_traced(&commands, &root.trace()).await;
        assert!(answered.is_ok(), "the plain call after the refusal answers");
        drop(root);
        let mut spans = clients(&exporter);
        spans.sort_by_key(|span| span.start);
        let names: Vec<&str> = spans.iter().map(|span| span.name.as_str()).collect();
        assert_eq!(names, ["MULTI SMISMEMBER EXEC", "SMISMEMBER"]);
        assert!(
            matches!(spans[0].status, Status::Error(_)),
            "the refused call is an error"
        );
        assert_eq!(spans[1].status, Status::Ok, "the plain call is ok");
        store.close().await;
        server.fake.stop().await;
    });
}

/// A call that its caller gives up (the lookup bound of the core) is an error with an exception event.
#[test]
fn a_cut_call_fails_the_client_span() {
    run(|handle| async move {
        let server = Server::start(&handle, Behaviour::default());
        let store = store_of(&handle, server.port(), &GlideOptions::default()).await;
        assert!(store.wait_up(common::BOUND).await);
        let (tracer, exporter) = recording(&handle);
        let commands = members();
        assert!(store.round_trip(&commands).await.is_ok(), "connected");
        // the server holds every command, so the caller's bound is what ends the call
        server.paused.store(true, Ordering::SeqCst);
        let sent = server.fake.commands().len();
        let root = tracer.background(Component::FlagSource, "lookup");
        let trace = root.trace();
        let cut = race2(
            store.round_trip_traced(&commands, &trace),
            became(|| server.fake.commands().len() > sent),
        )
        .await;
        assert!(
            matches!(cut, Race2::Second(true)),
            "the paused server answered"
        );
        drop(root);
        let spans = clients(&exporter);
        assert_eq!(spans.len(), 1);
        assert!(
            matches!(spans[0].status, Status::Error(_)),
            "the cut call is an error"
        );
        let events: Vec<&str> = spans[0].events.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(events, ["exception"]);
        store.close().await;
        server.fake.stop().await;
    });
}

/// An error reply of a command arrives inside the answer: the client span is an error, with a fixed text.
#[test]
fn an_error_reply_in_the_answer_fails_the_client_span() {
    run(|handle| async move {
        let wrong_type = Behaviour {
            wrong_type: true,
            ..Behaviour::default()
        };
        let server = Server::start(&handle, wrong_type);
        let store = store_of(&handle, server.port(), &GlideOptions::default()).await;
        assert!(store.wait_up(common::BOUND).await);
        let (tracer, exporter) = recording(&handle);
        let root = tracer.background(Component::FlagSource, "lookup");
        let commands = members();
        let answered = store.round_trip_traced(&commands, &root.trace()).await;
        assert!(answered.is_ok(), "an error reply fails its own lookup only");
        drop(root);
        let spans = clients(&exporter);
        assert_eq!(spans.len(), 1);
        assert_eq!(
            spans[0].status,
            Status::Error("a command answered with an error".to_owned())
        );
        store.close().await;
        server.fake.stop().await;
    });
}

// semaphore `traceUnreached`: a lookup that finds no connection has the client span of a call, named after the kind,
// with the class of the failure, and the evaluation is told the same class
#[test]
fn a_lookup_on_a_store_that_never_connected_has_a_span_with_its_class() {
    run(|handle| async move {
        let store = store_of(&handle, free_port(), &GlideOptions::default()).await;
        let (tracer, exporter) = recording(&handle);
        let root = tracer.background(Component::FlagSource, "lookup");
        let commands = members();
        let answered = store.round_trip_traced(&commands, &root.trace()).await;
        assert_eq!(answered.unwrap_err().class(), Class::Refused);
        drop(root);
        let spans = clients(&exporter);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "valkey lookup");
        assert_eq!(spans[0].status, Status::Error("refused".to_owned()));
        let got = attributes(&spans[0]);
        for (key, value) in [("db.system.name", "valkey"), ("error.type", "refused")] {
            let want = (key.to_owned(), value.to_owned());
            assert!(got.contains(&want), "{got:?}");
        }
        store.close().await;
    });
}

/// Semaphore's client traces each dial it makes (`valkeyotel` `trackDialing`): a client span `valkey.dial` of the server
/// address, a root when the dial is background work. The class of a failure stands where semaphore has the error text.
#[test]
fn each_try_of_the_background_dial_has_a_root_span_of_its_own() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            port: u16,
            status: Status,
            class: Option<&'static str>,
        }
        let server = Server::start(&handle, Behaviour::default());
        let cases = [
            Case {
                name: "a store that answers",
                port: server.port(),
                status: Status::Ok,
                class: None,
            },
            Case {
                name: "nothing listens",
                port: free_port(),
                status: Status::Error("refused".to_owned()),
                class: Some("refused"),
            },
        ];
        for case in cases {
            let (tracer, exporter) = recording(&handle);
            // no wait is ever let end: one try
            let options = GlideOptions {
                dial_tracer: Some(DialTracer(tracer)),
                retry_waiter: Some(RetryWaiter(ManualWaiter::new())),
                ..GlideOptions::default()
            };
            let store = store_of(&handle, case.port, &options).await;
            assert!(
                became(|| !exporter.finished_spans().is_empty()).await,
                "{}",
                case.name
            );
            let spans = exporter.finished_spans();
            let dial = &spans[0];
            assert_eq!(dial.name, "valkey.dial", "{}", case.name);
            assert!(matches!(dial.kind, SpanKind::Client), "{}", case.name);
            assert!(dial.parent.is_none(), "{}", case.name);
            assert_eq!(dial.status, case.status, "{}", case.name);
            let port = case.port.to_string();
            let mut want = vec![
                ("db.system", "valkey"),
                ("server.address", "127.0.0.1"),
                ("server.port", port.as_str()),
            ];
            want.extend(case.class.map(|class| ("error.type", class)));
            let want: Vec<(String, String)> = want
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect();
            assert_eq!(attributes(dial), want, "{}", case.name);
            store.close().await;
        }
        server.fake.stop().await;
    });
}

/// Semaphore `startRetryTx`: the try of a refused transaction is background work, a root span of its own and never a
/// child of the request whose lookup started it.
#[test]
fn the_recheck_of_a_refused_transaction_has_a_root_span_of_its_own() {
    run(|handle| async move {
        let refuse = Behaviour {
            refuse: true,
            ..Behaviour::default()
        };
        let server = Server::start(&handle, refuse);
        let (tracer, exporter) = recording(&handle);
        let options = GlideOptions {
            dial_tracer: Some(DialTracer(tracer)),
            transaction_recheck: Some(Duration::ZERO),
            ..GlideOptions::default()
        };
        let store = store_of(&handle, server.port(), &options).await;
        assert!(store.wait_up(common::BOUND).await);
        let commands = members();
        let rechecked = || {
            let spans = exporter.finished_spans();
            spans
                .into_iter()
                .find(|span| span.name == "segments transaction recheck")
        };
        let began = std::time::Instant::now();
        while rechecked().is_none() {
            assert!(began.elapsed() < common::BOUND, "no recheck");
            assert!(store.round_trip(&commands).await.is_ok());
            sr_rt::yield_now().await;
        }
        let span = rechecked().unwrap();
        assert!(matches!(span.kind, SpanKind::Internal));
        assert!(span.parent.is_none());
        store.close().await;
        server.fake.stop().await;
    });
}

// the names and sizes are those of the client spans of semaphore for the same keys
#[test]
fn each_read_of_the_background_work_has_a_client_span_under_its_pass() {
    run(|handle| async move {
        let server = Server::start(&handle, Behaviour::default());
        let set = "semaphore:segment:{snap}";
        let pass = PassTrace::default();
        let options = GlideOptions {
            pass_trace: pass.clone(),
            ..GlideOptions::default()
        };
        let store = store_of(&handle, server.port(), &options).await;
        assert!(store.wait_up(common::BOUND).await);
        let (inner, exporter) = recording(&handle);
        let tracer = pass.follow(inner);
        let root = tracer.background(Component::Segments, "snapshot refresh");
        let meta = ["semaphore:segment:{always}:meta".to_owned()];
        store.members(set).await.unwrap();
        store
            .version("semaphore:segment:snap:version")
            .await
            .unwrap();
        store.size(set).await.unwrap();
        store.metadata(&meta).await.unwrap();
        drop(root);
        // outside a pass nothing is traced
        store.size(set).await.unwrap();
        let spans = exporter.finished_spans();
        let root = spans
            .iter()
            .find(|span| span.name == "segments snapshot refresh")
            .unwrap();
        let got: Vec<(String, bool, Option<String>)> = clients(&exporter)
            .iter()
            .map(|span| {
                let size = attributes(span)
                    .into_iter()
                    .find(|(key, _)| key == "db.stmt_size")
                    .map(|(_, value)| value);
                let under = span.parent.map(|(id, _)| id) == Some(root.context.span_id());
                (span.name.clone(), under, size)
            })
            .collect();
        let want = [
            ("SSCAN", "39"),
            ("GET", "33"),
            ("SCARD", "29"),
            ("HMGET", "76"),
        ]
        .map(|(name, size)| (name.to_owned(), true, Some(size.to_owned())));
        assert_eq!(got, want);
        store.close().await;
        server.fake.stop().await;
    });
}
