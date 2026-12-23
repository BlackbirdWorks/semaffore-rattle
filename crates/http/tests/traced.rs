//! The server span of the main port (`traced.rs` of semaffore) and what goes on the spans below it, read from a
//! recording tracer. The attribute rows are those of semaffore's `relay/spans.rs`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::BTreeMap;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::source::{
    BoxFuture, Object, ObjectInfo, Source, SourceError, Version as ObjectVersion,
};
use sr_core::state::{Registry, Status};
use sr_core::trace::{
    Attr, Component, Parent, ServerStart, Span, SpanEnd, SpanKind, Trace, Tracer,
};
use sr_http::listen::{serve, Env, Limits, Server, Stats};
use sr_http::server::{router, AppState, Settings};
use sr_http::service::{Body, BodyError, Head, Request, Response, Service, Version};
use sr_http::spanattr::SpanEntries;
use sr_http::traced::Traced;
use sr_rt::net::TcpListener;
use sr_rt::{oneshot, Handle, ManualTimer};
use support::at;

/// `wire-parity-key`.
const KEY: &str = "d2lyZS1wYXJpdHkta2V5";
/// `target-42`, which must never reach a span.
const TARGETING: &str = "dGFyZ2V0LTQy";
const FLAGS: &str = "tagged:
  variations: {a: A}
  defaultRule: {name: default, variation: a}
  metadata: {team: core, weight: 2, ratio: 0.5, live: true, list: [a]}
  spanAttributes:
    requestHeaders: [x-own, X-Internal]
    flagMetadata: [weight, ratio, live, list, absent, team]
";

/// One span as the fake kept it.
#[derive(Debug, Clone, Default)]
struct Recorded {
    name: String,
    parent: Option<usize>,
    attrs: BTreeMap<String, Attr>,
    start: Option<Started>,
    end: Option<SpanEnd>,
    dropped: bool,
}

/// [`ServerStart`], owned.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Started {
    method: String,
    route: Option<String>,
    path: String,
    host: String,
    peer: Option<String>,
    client: Option<String>,
    user_agent: Option<String>,
    http_version: String,
    traceparent: Option<String>,
    tracestate: Option<String>,
}

type Spans = Arc<Mutex<Vec<Recorded>>>;

struct Recorder {
    spans: Spans,
    trusted: bool,
}

struct Open {
    spans: Spans,
    at: usize,
}

fn open(spans: &Spans, recorded: Recorded) -> Box<dyn Span> {
    let mut all = spans.lock().unwrap();
    all.push(recorded);
    Box::new(Open {
        spans: Arc::clone(spans),
        at: all.len() - 1,
    })
}

impl Open {
    fn with(&self, change: impl FnOnce(&mut Recorded)) {
        change(&mut self.spans.lock().unwrap()[self.at]);
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.with(|span| span.dropped = true);
    }
}

struct Under {
    spans: Spans,
    at: usize,
}

impl Parent for Under {
    fn child(&self, name: &str, _kind: SpanKind) -> Box<dyn Span> {
        open(
            &self.spans,
            Recorded {
                name: name.to_owned(),
                parent: Some(self.at),
                ..Recorded::default()
            },
        )
    }
}

impl Span for Open {
    fn finish(&mut self, end: SpanEnd) {
        self.with(|span| span.end = Some(end));
    }

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(Under {
            spans: Arc::clone(&self.spans),
            at: self.at,
        }))
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.with(|span| {
            span.attrs.insert(key.to_owned(), value);
        });
    }

    fn set_named(&mut self, key: &str, value: Attr) {
        self.with(|span| {
            span.attrs.insert(key.to_owned(), value);
        });
    }

    fn fail(&mut self, _description: &str) {}

    fn ok(&mut self) {}
}

impl Tracer for Recorder {
    fn trusted_caller(&self) -> bool {
        self.trusted
    }

    fn skips(&self, path: &str) -> bool {
        path == "/skipped" || path.starts_with("/quiet/")
    }

    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        let own = |text: Option<&str>| text.map(str::to_owned);
        open(
            &self.spans,
            Recorded {
                name: "server".to_owned(),
                start: Some(Started {
                    method: start.method.to_owned(),
                    route: own(start.route),
                    path: start.path.to_owned(),
                    host: start.host.to_owned(),
                    peer: start.peer.map(|peer| peer.to_string()),
                    client: own(start.client),
                    user_agent: own(start.user_agent),
                    http_version: start.http_version.to_owned(),
                    traceparent: own(start.traceparent),
                    tracestate: own(start.tracestate),
                }),
                ..Recorded::default()
            },
        )
    }

    fn background(&self, _component: Component, _operation: &str) -> Box<dyn Span> {
        open(&self.spans, Recorded::default())
    }
}

struct Files;

fn decode(text: &str) -> String {
    String::from_utf8(sr_crypto::base64::Encoding::Standard.decode(text).unwrap()).unwrap()
}

fn files() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("flags.yaml".to_owned(), FLAGS.to_owned()),
        (
            "sets/s.yaml".to_owned(),
            format!(
                "name: s\napiKeys: [{}]\nflags:\n  - key: flags.yaml\n",
                decode(KEY)
            ),
        ),
    ])
}

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok(files()
                .into_iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    size: u64::try_from(body.len()).ok(),
                    key,
                    version: ObjectVersion::new(body),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = files().remove(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: ObjectVersion::new(body.clone()),
                body: body.into_bytes(),
            })
        })
    }
}

async fn state(handle: &Handle) -> AppState {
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
    let source: Arc<dyn Source> = Arc::new(Files);
    let mut loader = Loader::new(
        handle,
        config,
        BTreeMap::from([("fs".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    loader.pass().await;
    let entries = SpanEntries {
        request_headers: vec!["X-Tenant".to_owned(), "cookie".to_owned()],
        flag_metadata: vec!["team".to_owned()],
        refused_headers: vec!["x-internal".to_owned()],
    };
    AppState {
        registry,
        status,
        clock: at(1_800_000_000),
        settings: Arc::new(Settings {
            span_entries: Arc::new(entries),
            ..Settings::default()
        }),
    }
}

struct Parts(Vec<Vec<u8>>);

impl Body for Parts {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        let next = (!self.0.is_empty()).then(|| self.0.remove(0));
        Box::pin(async move { Ok(next) })
    }
}

/// A request as a listener would hand it over.
struct Sent {
    method: &'static str,
    target: String,
    version: Version,
    headers: Vec<(&'static str, Vec<u8>)>,
    body: Vec<&'static str>,
}

impl Sent {
    fn new(method: &'static str, target: &str) -> Self {
        Self {
            method,
            target: target.to_owned(),
            version: Version::Http11,
            headers: vec![("host", b"relay.local".to_vec())],
            body: Vec::new(),
        }
    }

    fn header(mut self, name: &'static str, value: &[u8]) -> Self {
        self.headers.push((name, value.to_vec()));
        self
    }

    /// An evaluation with the key, its body in two parts.
    fn evaluation(target: &str) -> Self {
        let mut sent = Self::new("POST", target)
            .header("content-type", b"application/json")
            .header("x-api-key", decode(KEY).as_bytes());
        sent.body = vec!["{\"context\":{\"targetingKey\":\"", "target-42\"}}"];
        sent
    }

    async fn to(self, service: &dyn Service) -> Response {
        let mut headers = sr_http1::HeaderMap::new();
        for (name, value) in &self.headers {
            headers.append(name, value.as_slice()).unwrap();
        }
        let mut body = Parts(
            self.body
                .iter()
                .map(|part| part.as_bytes().to_vec())
                .collect(),
        );
        let head = Head {
            method: self.method.to_owned(),
            target: self.target,
            version: self.version,
            headers,
            authority: None,
            peer: "127.0.0.1:4000".parse().unwrap(),
            no_delay: true,
        };
        service
            .call(Request {
                head,
                body: &mut body,
            })
            .await
    }
}

async fn traced(handle: &Handle, trusted: bool, sent: Sent) -> (Response, Vec<Recorded>) {
    let spans = Spans::default();
    let recorder = Recorder {
        spans: Arc::clone(&spans),
        trusted,
    };
    let service = Traced::new(router(state(handle).await), Arc::new(recorder));
    let response = sent.to(&service).await;
    let spans = spans.lock().unwrap().clone();
    (response, spans)
}

fn started(path: &str, route: Option<&str>) -> Started {
    Started {
        method: "POST".to_owned(),
        route: route.map(str::to_owned),
        path: path.to_owned(),
        host: "relay.local".to_owned(),
        peer: Some("127.0.0.1:4000".to_owned()),
        http_version: "1.1".to_owned(),
        ..Started::default()
    }
}

#[test]
fn the_server_span_starts_with_what_the_request_said() {
    const ONE: &str = "/ofrep/v1/evaluate/flags/tagged";
    const TEMPLATE: &str = "/ofrep/v1/evaluate/flags/{flagKey}";
    support::run(|handle| async move {
        let parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let caller = |target: &str| {
            Sent::evaluation(target)
                .header("traceparent", parent.as_bytes())
                .header("tracestate", b"a=b")
                .header("user-agent", b"sdk/1")
                .header("x-forwarded-for", b"10.0.0.9")
                .header("x-forwarded-for", b"10.0.0.1, 192.0.2.7:80")
        };
        let full = Started {
            user_agent: Some("sdk/1".to_owned()),
            traceparent: Some(parent.to_owned()),
            tracestate: Some("a=b".to_owned()),
            ..started(ONE, Some(TEMPLATE))
        };
        let long = format!("/{}", "é".repeat(1200));
        let cut = format!("/{}...[cut: 2401 bytes]", "é".repeat(1023));
        let forwarded = |value: &[u8]| Sent::new("POST", "/nope").header("x-forwarded-for", value);
        let client = |client: Option<&str>| Started {
            client: client.map(str::to_owned),
            ..started("/nope", None)
        };
        let mut h2 = Sent::new("PUT", "/nope?secret=1");
        h2.version = Version::H2;
        h2.headers.clear();
        let mut old = Sent::new("GET", "http://other.example/nope");
        old.version = Version::Http10;
        let cases = [
            (
                "a caller that is not trusted",
                false,
                caller(ONE),
                full.clone(),
            ),
            (
                "a trusted caller is named by the last entry of the last line",
                true,
                caller(ONE),
                Started {
                    client: Some("192.0.2.7".to_owned()),
                    ..full
                },
            ),
            (
                "an address in brackets",
                true,
                forwarded(b"[2001:db8::1]"),
                client(Some("2001:db8::1")),
            ),
            ("not an address", true, forwarded(b"proxy"), client(None)),
            ("not text", true, forwarded(b"10.0.0.1\xff"), client(None)),
            (
                "HTTP/2 without a host, and no query",
                false,
                h2,
                Started {
                    method: "PUT".to_owned(),
                    host: String::new(),
                    http_version: "2.0".to_owned(),
                    ..started("/nope", None)
                },
            ),
            (
                "the absolute form",
                false,
                old,
                Started {
                    method: "GET".to_owned(),
                    http_version: "1.0".to_owned(),
                    ..started("/nope", None)
                },
            ),
            (
                "a long path is cut on a character",
                false,
                Sent::new("POST", &long),
                started(&cut, None),
            ),
            (
                "an agent that is not text is left out",
                false,
                Sent::new("POST", "/ofrep/v1/evaluate/flags").header("user-agent", b"\xc3\xa9"),
                started("/ofrep/v1/evaluate/flags", Some("/ofrep/v1/evaluate/flags")),
            ),
        ];
        for (name, trusted, sent, want) in cases {
            let (_, spans) = traced(&handle, trusted, sent).await;
            assert_eq!(spans[0].start.as_ref(), Some(&want), "{name}");
        }
    });
}

#[test]
fn probes_and_skipped_paths_start_no_span() {
    support::run(|handle| async move {
        let cases = [
            ("/health", 0),
            ("/livez", 0),
            ("/readyz?x=1", 0),
            ("/startupz", 0),
            ("//health", 0),
            ("/a/../livez", 0),
            ("/./%68ealth", 0),
            ("/skipped", 0),
            ("/quiet/x", 0),
            ("/quiet/", 0),
            ("/health/", 1),
            ("/quiet%2Fx", 1),
            ("/a%2F..%2Fhealth", 1),
            ("/%zz/../skipped", 0),
            ("/skippedx", 1),
        ];
        for (path, want) in cases {
            let (_, spans) = traced(&handle, false, Sent::new("GET", path)).await;
            assert_eq!(spans.len(), want, "{path}");
        }
    });
}

#[test]
fn the_server_span_ends_with_the_status_and_the_bytes() {
    support::run(|handle| async move {
        let mut refused = Sent::evaluation("/ofrep/v1/evaluate/flags");
        refused.headers.retain(|(name, _)| *name != "x-api-key");
        let cases = [
            (
                "an evaluation",
                Sent::evaluation("/ofrep/v1/evaluate/flags/tagged"),
                200,
                40,
            ),
            ("a refused key reads nothing", refused, 401, 0),
            ("no route", Sent::new("GET", "/nope"), 404, 0),
        ];
        for (name, sent, status, read) in cases {
            let (response, spans) = traced(&handle, false, sent).await;
            assert_eq!(response.status, status, "{name}");
            let want = SpanEnd {
                status: Some(status),
                failed: false,
                request_body: read,
                response_body: u64::try_from(response.body.len()).unwrap(),
            };
            assert_eq!(spans[0].end, Some(want), "{name}");
            assert!(spans.iter().all(|span| span.dropped), "{name}");
        }
    });
}

/// The `http.request.header.*` and `flagEvaluation.metadata.*` attributes of one span.
fn chosen(span: &Recorded) -> Vec<(&str, &Attr)> {
    span.attrs
        .iter()
        .filter(|(key, _)| {
            key.starts_with("http.request.header.") || key.starts_with("flagEvaluation.metadata.")
        })
        .map(|(key, value)| (key.as_str(), value))
        .collect()
}

#[test]
fn span_attributes_of_the_bootstrap_and_the_flag() {
    support::run(|handle| async move {
        let text = |value: &str| Attr::Str(value.to_owned());
        let list = |values: &[&str]| Attr::Strs(values.iter().map(|v| (*v).to_owned()).collect());
        let tenant = list(&["acme", "other"]);
        let cases = [
            (
                "one flag: bootstrap and flag, each once, refused names left out",
                "/ofrep/v1/evaluate/flags/tagged",
                "flagEvaluation",
                vec![
                    ("flagEvaluation.metadata.live", Attr::Bool(true)),
                    (
                        "flagEvaluation.metadata.ratio",
                        Attr::Float(0.5_f64.to_bits()),
                    ),
                    ("flagEvaluation.metadata.team", text("core")),
                    ("flagEvaluation.metadata.weight", Attr::Int(2)),
                    ("http.request.header.x-own", list(&["mine"])),
                    ("http.request.header.x-tenant", tenant.clone()),
                ],
            ),
            (
                "a flag that is not there: the headers of the bootstrap",
                "/ofrep/v1/evaluate/flags/none",
                "flagEvaluation",
                vec![("http.request.header.x-tenant", tenant.clone())],
            ),
            (
                "all flags: the headers of the bootstrap",
                "/ofrep/v1/evaluate/flags",
                "AllFlagsState",
                vec![("http.request.header.x-tenant", tenant.clone())],
            ),
        ];
        for (name, path, span, want) in cases {
            let sent = Sent::evaluation(path)
                .header("x-tenant", b"acme")
                .header("x-tenant", b"other")
                .header("x-own", b"mine")
                .header("x-internal", b"hidden")
                .header("cookie", b"hidden");
            let (_, spans) = traced(&handle, false, sent).await;
            let found = spans.iter().find(|s| s.name == span).expect(name);
            assert_eq!(found.parent, Some(0), "{name}");
            let want: Vec<(&str, &Attr)> = want.iter().map(|(k, v)| (*k, v)).collect();
            assert_eq!(chosen(found), want, "{name}");
            let all = format!("{spans:?}");
            for secret in [decode(KEY), decode(TARGETING), "hidden".to_owned()] {
                assert!(!all.contains(&secret), "{name}");
            }
        }
    });
}

/// The bytes of a long value of a header and of many values are bounded.
#[test]
fn a_header_on_a_span_is_bounded() {
    support::run(|handle| async move {
        let mut sent = Sent::evaluation("/ofrep/v1/evaluate/flags");
        let long = "é".repeat(200);
        for _ in 0..10 {
            sent = sent.header("x-tenant", long.as_bytes());
        }
        let (_, spans) = traced(&handle, false, sent).await;
        let bulk = spans
            .iter()
            .find(|s| s.name == "AllFlagsState")
            .expect("span");
        assert_eq!(
            bulk.attrs["http.request.header.x-tenant"],
            Attr::Strs(vec!["é".repeat(128); 8])
        );
    });
}

type Fields = [(&'static str, &'static str)];

/// A request of HTTP/2 names its host in `:authority`; semaffore puts that on the span when there is no `host`.
#[test]
fn the_server_span_of_an_http2_request_names_its_authority() {
    let cases: [(&str, &Fields, &str); 3] = [
        (
            "the authority",
            &[(":authority", "relay.example:8080")],
            "relay.example:8080",
        ),
        (
            "a host field wins",
            &[(":authority", "relay.example"), ("host", "named.example")],
            "named.example",
        ),
        ("neither", &[], ""),
    ];
    support::run(move |handle| async move {
        for (name, fields, host) in cases {
            let spans = Spans::default();
            let recorder = Recorder {
                spans: Arc::clone(&spans),
                trusted: false,
            };
            let service = Traced::new(router(state(&handle).await), Arc::new(recorder));
            let socket = TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 4).unwrap();
            let address = socket.local_addr().unwrap();
            let env = Env {
                handle: handle.clone(),
                timer: Arc::new(ManualTimer::new()),
                log: support::logger().0,
                stats: Arc::new(Stats::default()),
            };
            let server = Server {
                socket,
                service: Arc::new(service),
                tls: None,
                limits: Limits::api(true, Duration::ZERO),
            };
            let (stop, stopped) = oneshot::channel::<()>();
            let served = handle.spawn(serve(server, env, async move {
                let _ = stopped.await;
            }));
            let stream = TcpStream::connect(address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(60)))
                .unwrap();
            let mut client = support::h2::H2::start(stream, &[]);
            let block = client.head(1, "GET", "/nope", fields, true);
            client.send(&block);
            client.answers(1);
            drop(client);
            let _ = stop.send(());
            served.await.unwrap();
            let got = spans.lock().unwrap()[0].start.clone().unwrap().host;
            assert_eq!(got, host, "{name}");
        }
    });
}
