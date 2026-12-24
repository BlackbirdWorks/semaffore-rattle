//! The server span and the background root span, read from an in-memory exporter behind the tracing port, with the
//! routes of the relay over flag files served on a port of the kernel's choice.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/seg_store.rs"]
mod seg_store;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_config::SegmentsDocument;
use sr_core::loader::Loader;
use sr_core::poll::{TimerWaiter, Waiter};
use sr_core::segments::{
    meta_key, CallBound, Command, ConnStates, Due, MetaRead, PassLines, Reply, SegmentSetup,
    Segments, Store, StoreError, Ticker,
};
use sr_core::source::{Object, ObjectInfo, Source, SourceError};
use sr_core::state::{Registry, Status as Readiness};

use sr_config::Sampler;
use sr_core::source::BoxFuture;
use sr_core::trace::{Component, SharedTracer, SpanEnd};
use sr_http::server::router;
use sr_http::service::{Body, BodyError, Head, Request, Service as _, Version};
use sr_http::traced::Traced;
use sr_log::Logger;
use sr_otel::{Env, InMemorySpanExporter, OtelTracer, Settings, SpanData, Variables};
use sr_otlp::common::Value;
use sr_otlp::trace::{SpanKind, Status};
use sr_rt::{oneshot, race2, Handle, ManualTimer};

use common::{exchange, free_port, parts, run, tracer_env, wiring, TempDir};
use rig::{decode, prepare, standard_files, Served, TENANT};
use seg_store::MemoryStore;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";
const ROUTE: &str = "/ofrep/v1/evaluate/flags/{flagKey}";
const FLAG: &str = "/ofrep/v1/evaluate/flags/bool-flag";
const CONTEXT: &str = r#"{"context":{"targetingKey":"u"}}"#;

fn settings(trusted: bool, skip: &[&str]) -> Settings {
    let mut settings = Settings::from_bootstrap(None, "test", Variables::default());
    settings.skip_paths = skip.iter().map(|path| (*path).to_owned()).collect();
    settings.trusted_caller = trusted;
    settings
}

struct App {
    service: Arc<Traced>,
    served: Served,
    exporter: Arc<InMemorySpanExporter>,
    tracer: SharedTracer,
}

impl App {
    async fn start(handle: &Handle, config: Settings) -> Self {
        let mut prepared = prepare(handle, &standard_files(), "").await;
        prepared.loader.pass().await;
        let exporter = Arc::new(InMemorySpanExporter::default());
        let env = Env {
            handle: handle.clone(),
            timer: wiring(handle).timer,
            log: Logger::disabled(),
        };
        let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
            &config,
            &env,
            Arc::<InMemorySpanExporter>::clone(&exporter),
        ));
        let service = Arc::new(Traced::new(router(prepared.state()), Arc::clone(&tracer)));
        Self {
            served: Served::start(handle, Arc::<Traced>::clone(&service)),
            service,
            exporter,
            tracer,
        }
    }

    /// The status of one request with the tenant's key, `headers` and, for a `POST`, a context.
    fn call(&self, method: &str, path: &str, headers: &[(&str, &str)]) -> u16 {
        let given = |name: &str| {
            headers
                .iter()
                .any(|(header, _)| header.eq_ignore_ascii_case(name))
        };
        let mut lines = String::new();
        if !given("x-api-key") {
            lines.push_str(&format!("x-api-key: {}\r\n", decode(TENANT)));
        }
        if !given("host") {
            lines.push_str("host: relay.local\r\n");
        }
        for (name, value) in headers {
            lines.push_str(&format!("{name}: {value}\r\n"));
        }
        let body = if method == "POST" {
            lines.push_str(&format!(
                "content-type: application/json\r\ncontent-length: {}\r\n",
                CONTEXT.len()
            ));
            CONTEXT
        } else {
            ""
        };
        let request = format!("{method} {path} HTTP/1.1\r\nconnection: close\r\n{lines}\r\n{body}");
        exchange(&self.served.address, &request)
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap()
    }

    /// The server spans; the spans of the evaluation below them are not of these rows.
    fn server_spans(&self) -> Vec<SpanData> {
        let mut spans = self.exporter.finished_spans();
        spans.retain(|span| matches!(span.kind, SpanKind::Server));
        spans
    }
}

fn attr(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|pair| pair.key() == key)
        .map(|pair| match pair.value() {
            Value::String(text) => text.clone(),
            Value::Int(number) => number.to_string(),
            other => format!("{other:?}"),
        })
}

fn trace_of(span: &SpanData) -> String {
    span.context.trace_id().to_string()
}

/// The original row of a route that answers 500 has no place here: the span wraps the relay's own routes only.
#[test]
fn server_span_name_kind_attributes_and_status() {
    run(|handle| async move {
        struct Row {
            path: &'static str,
            name: String,
            route: Option<&'static str>,
            status: (u16, &'static str),
        }
        let rows = [
            Row {
                path: FLAG,
                name: format!("POST {ROUTE}"),
                route: Some(ROUTE),
                status: (200, "200"),
            },
            Row {
                path: "/nothing",
                name: "POST".to_owned(),
                route: None,
                status: (404, "404"),
            },
        ];
        for row in rows {
            let app = App::start(&handle, settings(false, &[])).await;
            let status = app.call("POST", row.path, &[("user-agent", "agent/1")]);
            assert_eq!(status, row.status.0, "{}", row.path);
            let spans = app.server_spans();
            assert_eq!(spans.len(), 1, "{}", row.path);
            let span = &spans[0];
            assert_eq!(span.name, row.name);
            assert_eq!(attr(span, "http.route").as_deref(), row.route);
            let got = [
                "semaphore.work",
                "http.response.status_code",
                "http.request.method",
                "user_agent.original",
                "server.address",
            ]
            .map(|key| attr(span, key));
            let want = ["request", row.status.1, "POST", "agent/1", "relay.local"]
                .map(|value| Some(value.to_owned()));
            assert_eq!(got, want, "{}", row.path);
            assert!(!matches!(span.status, Status::Error(_)), "{}", row.path);
            app.served.stop().await;
        }
    });
}

#[test]
fn health_probes_and_skipped_paths_start_no_span() {
    run(|handle| async move {
        let app = App::start(&handle, settings(false, &["/internal/*"])).await;
        let header = format!("00-{TRACE}-{PARENT}-01");
        for path in ["/health", "/internal/x"] {
            app.call("GET", path, &[("traceparent", &header)]);
        }
        assert_eq!(app.exporter.finished_spans().len(), 0);
        app.served.stop().await;
    });
}

#[test]
fn trusted_caller_decides_what_a_traceparent_does() {
    run(|handle| async move {
        let header = format!("00-{TRACE}-{PARENT}-01");
        for trusted in [false, true] {
            let app = App::start(&handle, settings(trusted, &[])).await;
            app.call(
                "POST",
                FLAG,
                &[
                    ("traceparent", &header),
                    ("x-forwarded-for", "9.9.9.9, 203.0.113.7"),
                ],
            );
            let spans = app.server_spans();
            let span = &spans[0];
            let parent = span.parent.map(|(id, _)| id.to_string());
            let links: Vec<String> = span
                .links
                .iter()
                .map(|link| link.trace_id().to_string())
                .collect();
            let client = attr(span, "client.address");
            if trusted {
                assert_eq!(trace_of(span), TRACE);
                assert_eq!(parent.as_deref(), Some(PARENT));
                assert_eq!(links, Vec::<String>::new());
                assert_eq!(client.as_deref(), Some("203.0.113.7"));
            } else {
                assert_ne!(trace_of(span), TRACE);
                assert_eq!(parent, None);
                assert_eq!(links, [TRACE]);
                assert_ne!(client.as_deref(), Some("203.0.113.7"));
            }
            app.served.stop().await;
        }
    });
}

#[test]
fn no_key_targeting_key_or_query_is_exported() {
    run(|handle| async move {
        let api_key = decode("c2tfdGVzdF9rZXlfdmFsdWU=");
        let targeting = decode("dGFyZ2V0aW5nLXVzZXItNDI=");
        let app = App::start(&handle, settings(true, &[])).await;
        let path = format!("{FLAG}?apikey={api_key}&targetingKey={targeting}");
        app.call(
            "POST",
            &path,
            &[
                ("x-api-key", &api_key),
                ("authorization", &format!("Bearer {api_key}")),
                ("baggage", &format!("user={targeting}")),
            ],
        );
        assert_eq!(app.server_spans().len(), 1);
        let everything = format!("{:?}", app.exporter.finished_spans());
        assert!(!everything.contains(&api_key), "{everything}");
        assert!(!everything.contains(&targeting), "{everything}");
        app.served.stop().await;
    });
}

#[test]
fn background_span_is_a_new_root_with_its_component() {
    run(|handle| async move {
        let app = App::start(&handle, settings(true, &[])).await;
        let mut span = app.tracer.background(Component::Exporter, "flush");
        span.finish(SpanEnd {
            status: None,
            failed: true,
            ..SpanEnd::default()
        });
        drop(span);
        let spans = app.exporter.finished_spans();
        assert_eq!(spans.len(), 1);
        let span = &spans[0];
        assert_eq!(span.name, "exporter flush");
        assert!(matches!(span.kind, SpanKind::Internal));
        assert!(span.parent.is_none());
        assert_eq!(attr(span, "semaphore.work").as_deref(), Some("background"));
        assert_eq!(
            attr(span, "semaphore.component").as_deref(),
            Some("exporter")
        );
        assert!(matches!(span.status, Status::Error(_)));
        app.served.stop().await;
    });
}

#[test]
fn an_untrusted_caller_cannot_steer_sampling() {
    run(|handle| async move {
        let rows = [
            // the remote "sampled" flag does not force a span when the sampler says off
            (Sampler::ParentbasedAlwaysOff, "01", 0),
            // the remote "not sampled" flag does not drop a span when the sampler says on
            (Sampler::ParentbasedAlwaysOn, "00", 1),
        ];
        for (sampler, flags, want) in rows {
            let mut config = settings(false, &[]);
            config.sampler = Some(sampler);
            let app = App::start(&handle, config).await;
            let header = format!("00-{TRACE}-{PARENT}-{flags}");
            app.call("POST", FLAG, &[("traceparent", &header)]);
            assert_eq!(app.server_spans().len(), want, "{flags}");
            app.served.stop().await;
        }
    });
}

#[test]
fn malformed_trace_headers_are_no_parent_and_no_link() {
    run(|handle| async move {
        let long = "a".repeat(5000);
        let rows: [(&str, &str); 5] = [
            ("garbage", ""),
            (
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
                "",
            ),
            (
                "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                "",
            ),
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
                "a=b",
            ),
            ("", long.as_str()),
        ];
        for trusted in [false, true] {
            let app = App::start(&handle, settings(trusted, &[])).await;
            for (at, (traceparent, tracestate)) in rows.into_iter().enumerate() {
                let mut headers = vec![("tracestate", tracestate)];
                if !traceparent.is_empty() {
                    headers.push(("traceparent", traceparent));
                }
                assert_eq!(app.call("POST", FLAG, &headers), 200, "{traceparent}");
                let spans = app.server_spans();
                assert_eq!(spans.len(), at + 1, "{traceparent}");
                assert_eq!(spans[at].links.len(), 0, "{traceparent}");
                assert!(spans[at].parent.is_none(), "{traceparent}");
            }
            app.served.stop().await;
        }
    });
}

#[test]
fn query_is_never_exported_as_the_go_relay_does() {
    run(|handle| async move {
        // the Go relay replaces the URL of the traced request by one without query before its tracing reads it, so the
        // server span has no `url.query`, whatever the keys are
        let app = App::start(&handle, settings(false, &[])).await;
        app.call(
            "POST",
            "/ofrep/v1/evaluate/flags/abc?X-Amz-Signature=c2VjcmV0&plain=1",
            &[],
        );
        let spans = app.server_spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(attr(&spans[0], "url.query"), None);
        assert_eq!(
            attr(&spans[0], "url.path").as_deref(),
            Some("/ofrep/v1/evaluate/flags/abc")
        );
        for pair in &spans[0].attributes {
            assert!(!format!("{:?}", pair.value()).contains("plain"));
        }
        app.served.stop().await;
    });
}

/// A request body that comes in one part.
struct Once(Option<Vec<u8>>);

impl Body for Once {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        let part = self.0.take();
        Box::pin(async move { Ok(part) })
    }
}

#[test]
fn body_sizes_protocol_version_and_bounded_fields_as_the_go_relay_records() {
    run(|handle| async move {
        let app = App::start(&handle, settings(false, &[])).await;
        let mut headers = sr_http1::HeaderMap::new();
        headers.append("content-type", b"application/json").unwrap();
        headers
            .append("x-api-key", decode(TENANT).as_bytes())
            .unwrap();
        let mut body = Once(Some(CONTEXT.as_bytes().to_vec()));
        let head = Head {
            method: "POST".to_owned(),
            target: FLAG.to_owned(),
            version: Version::H2,
            authority: Some("relay.local".to_owned()),
            headers,
            peer: "127.0.0.1:4000".parse().unwrap(),
            no_delay: true,
        };
        let response = app
            .service
            .call(Request {
                head,
                body: &mut body,
            })
            .await;
        // no body at all: neither size is recorded
        app.call("HEAD", "/nothing", &[]);
        let long = format!("/{}", "a".repeat(5000));
        app.call("GET", &long, &[]);
        let spans = app.server_spans();
        assert_eq!(spans.len(), 3);
        let sizes = |span: &SpanData| {
            [
                "http.request.body.size",
                "http.response.body.size",
                "network.protocol.version",
            ]
            .map(|key| attr(span, key))
        };
        assert_eq!(
            sizes(&spans[0]),
            [
                Some(CONTEXT.len().to_string()),
                Some(response.body.len().to_string()),
                Some("2.0".to_owned())
            ]
        );
        assert_eq!(sizes(&spans[1]), [None, None, Some("1.1".to_owned())]);
        let path = attr(&spans[2], "url.path").unwrap();
        assert!(path.ends_with("...[cut: 5001 bytes]"), "{}", path.len());
        assert_eq!(path.len(), 2048 + "...[cut: 5001 bytes]".len());
        app.served.stop().await;
    });
}

// no key is needed for either, and the span queue is bounded by count only
#[test]
fn a_long_user_agent_and_a_long_method_are_cut_on_the_span() {
    run(|handle| async move {
        let app = App::start(&handle, settings(false, &[])).await;
        let long = "A".repeat(5000);
        app.call(&long, "/nothing", &[("user-agent", &long)]);
        let spans = app.server_spans();
        let want = format!("{}...[cut: 5000 bytes]", "A".repeat(2048));
        for name in ["user_agent.original", "http.request.method_original"] {
            assert_eq!(
                attr(&spans[0], name).as_deref(),
                Some(want.as_str()),
                "{name}"
            );
        }
        app.served.stop().await;
    });
}

#[test]
fn health_and_skip_decisions_use_the_cleaned_path() {
    run(|handle| async move {
        let app = App::start(&handle, settings(false, &["/internal/*"])).await;
        for path in [
            "//health",
            "/%68ealth",
            "/a/../health",
            "/internal/./x",
            "//internal//x",
        ] {
            app.call("GET", path, &[]);
        }
        assert_eq!(app.exporter.finished_spans().len(), 0);
        // a trailing slash is another path: traced
        app.call("GET", "/health/", &[]);
        assert_eq!(app.exporter.finished_spans().len(), 1);
        app.served.stop().await;
    });
}

#[test]
fn forwarded_client_entries_and_the_user_agent_as_the_go_relay_exports_them() {
    run(|handle| async move {
        let long = "1".repeat(300);
        // base64 of a secret-shaped agent text: Go records the agent as the client sent it, and so does this relay
        let agent = decode("c2stYWdlbnQtdGV4dA==");
        // an entry that is no address is not taken: the client is then the peer of the connection
        for (entry, want) in [
            ("2001:db8::1", "2001:db8::1"),
            ("[2001:db8::1]", "2001:db8::1"),
            ("[2001:db8::1]:443", "2001:db8::1"),
            ("203.0.113.7:8080", "203.0.113.7"),
            ("not-an-address", "127.0.0.1"),
            (long.as_str(), "127.0.0.1"),
        ] {
            let app = App::start(&handle, settings(true, &[])).await;
            app.call(
                "GET",
                "/nothing",
                &[("x-forwarded-for", entry), ("user-agent", &agent)],
            );
            let spans = app.server_spans();
            assert_eq!(
                attr(&spans[0], "client.address").as_deref(),
                Some(want),
                "{entry}"
            );
            assert_eq!(
                attr(&spans[0], "user_agent.original").as_deref(),
                Some(agent.as_str())
            );
            app.served.stop().await;
        }
    });
}

#[test]
fn the_host_header_is_split_without_brackets() {
    run(|handle| async move {
        let rows = [
            ("[::1]:8080", "::1", Some("8080")),
            ("[::1]", "::1", None),
            ("relay.local:8080", "relay.local", Some("8080")),
            ("relay.local", "relay.local", None),
        ];
        for (host, want_address, want_port) in rows {
            let app = App::start(&handle, settings(false, &[])).await;
            app.call("POST", "/nothing", &[("host", host)]);
            let spans = app.server_spans();
            assert_eq!(spans.len(), 1, "{host}");
            assert_eq!(
                attr(&spans[0], "server.address").as_deref(),
                Some(want_address),
                "{host}"
            );
            assert_eq!(
                attr(&spans[0], "server.port").as_deref(),
                want_port,
                "{host}"
            );
            app.served.stop().await;
        }
    });
}

/// A tracer that keeps its spans.
fn recording(handle: &Handle) -> (SharedTracer, Arc<InMemorySpanExporter>) {
    let exporter = Arc::new(InMemorySpanExporter::default());
    let tracer = OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        &tracer_env(handle),
        Arc::<InMemorySpanExporter>::clone(&exporter),
    );
    (Arc::new(tracer), exporter)
}

/// A segment store whose calls never answer.
struct SilentStore;

impl Store for SilentStore {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn size<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn metadata<'a>(&'a self, _: &'a [String]) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(std::future::pending())
    }
}

/// A clock of the segment caches that never moves.
struct Still;

impl Ticker for Still {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// A waiter whose every wait is over at once.
struct Elapsed;

impl Waiter for Elapsed {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// The segments of `entries` over `store` on the connection `audiences`.
fn segments_of(entries: &str, store: Arc<dyn Store>, waiter: Arc<dyn Waiter>) -> Segments {
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::new(None, waiter),
        stores: BTreeMap::from([("audiences".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(Still),
        lru: None,
        max_id: 0,
    };
    let text = format!("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {entries}\n");
    setup.build(&SegmentsDocument::from_yaml(&text).unwrap().segments)
}

/// A wait that no row lets end.
fn never() -> Arc<dyn Waiter> {
    Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new())))
}

async fn watch_pass(segments: &Segments, tracer: &SharedTracer) -> usize {
    let mut lines = PassLines::default();
    segments
        .watch_pass_lines("audiences", Due::ALL, Some(tracer), &mut lines)
        .await
}

fn all_attributes(span: &SpanData) -> BTreeMap<String, String> {
    span.attributes
        .iter()
        .map(|pair| {
            let value = match pair.value() {
                Value::String(text) => text.clone(),
                Value::Int(number) => number.to_string(),
                other => format!("{other:?}"),
            };
            (pair.key().to_owned(), value)
        })
        .collect()
}

fn assert_segment_span(span: &SpanData, want_name: &str) {
    let want: BTreeMap<String, String> = [
        ("semaphore.work", "background"),
        ("semaphore.component", "segments"),
        ("semaphore.segment.connection", "audiences"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(span.name, want_name);
    assert!(matches!(span.kind, SpanKind::Internal));
    assert!(span.parent.is_none());
    assert_eq!(span.scope, "semaphore");
    assert_eq!(all_attributes(span), want, "{want_name}");
    assert_eq!(span.status, Status::Unset, "{want_name}");
    let rendered = format!("{span:?}");
    assert!(!rendered.contains("secret-seg"), "{want_name}");
}

/// Port of Go `TestRunVersions_BackgroundSpans_CutIsNoError`: dropping an in-flight segment refresh ends without error.
#[test]
fn segment_background_span_cut_by_shutdown_is_no_error() {
    run(|handle| async move {
        let (tracer, exporter) = recording(&handle);
        let segments = segments_of(
            "{name: secret-seg, connection: audiences, mode: snapshot, version: {key: ver, interval: 1s}}",
            Arc::new(SilentStore),
            never(),
        );
        let cut = sr_rt::now_or_never(watch_pass(&segments, &tracer));
        assert_eq!(cut, None);
        let spans = exporter.finished_spans();
        assert_eq!(spans.len(), 1);
        assert_segment_span(&spans[0], "segments snapshot refresh");
    });
}

/// A lookup segment whose convention metadata read is denied emits one span for the pass that discovered the denial,
/// and no phantom `segments version check` span while backed off.
#[test]
fn denied_lookup_metadata_emits_no_phantom_version_span_while_backed_off() {
    run(|handle| async move {
        let (tracer, exporter) = recording(&handle);
        let store = Arc::new(MemoryStore::default());
        store.put_meta(&meta_key("", "secret-look"), MetaRead::Denied);
        let segments = segments_of(
            "{name: secret-look, connection: audiences, mode: lookup, lru: {hold: false}}",
            store,
            never(),
        );
        assert_eq!(watch_pass(&segments, &tracer).await, 0);
        assert_eq!(watch_pass(&segments, &tracer).await, 0);
        let spans = exporter.finished_spans();
        assert_eq!(spans.len(), 1);
        assert_segment_span(&spans[0], "segments version check");
    });
}

#[test]
fn the_lookup_span_of_a_call_over_its_bound_says_timeout_as_in_semaphore() {
    run(|handle| async move {
        let (tracer, exporter) = recording(&handle);
        let segments = segments_of(
            "{name: s, connection: audiences, mode: lookup, lru: {hold: false}}",
            Arc::new(SilentStore),
            Arc::new(Elapsed),
        );
        let mut request = tracer.background(Component::Segments, "test");
        let _ = segments
            .prefetch_traced(&[("s", "u")], &request.trace())
            .await;
        request.finish(SpanEnd::default());
        let spans = exporter.finished_spans();
        let span = spans.iter().find(|s| s.name == "segmentLookups").unwrap();
        assert_eq!(
            attr(span, "semaphore.segment.result").as_deref(),
            Some("timeout")
        );
        assert_eq!(span.status, Status::Error("timeout".to_owned()));
    });
}

/// A loader of one flag set of one flag over files in `dir`, traced.
async fn one_set_loader(
    handle: &Handle,
    dir: &TempDir,
    listing: Option<Arc<dyn Source>>,
) -> (Loader, Arc<InMemorySpanExporter>) {
    let root = dir.path();
    std::fs::create_dir_all(root.join("sets")).unwrap();
    std::fs::write(
        root.join("sets/a.yaml"),
        "name: a\nflags:\n  - key: f.yaml\n",
    )
    .unwrap();
    std::fs::write(
        root.join("f.yaml"),
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
    )
    .unwrap();
    let yaml = format!(
        "version: 2\nconnections:\n  one: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: sets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{}\"}}\n",
        root.display(),
        free_port()
    );
    let mut parts = parts(handle, &yaml).await;
    if let Some(source) = listing {
        parts.sources.insert("one".to_owned(), source);
    }
    let (tracer, exporter) = recording(handle);
    let loader = Loader::new(
        handle,
        parts.loader,
        parts.sources,
        Arc::new(Registry::new()),
        Arc::new(Readiness::new()),
    )
    .with_tracer(tracer);
    (loader, exporter)
}

fn polls(exporter: &InMemorySpanExporter) -> Vec<SpanData> {
    let mut spans = exporter.finished_spans();
    spans.retain(|span| span.name == "flagsource poll");
    spans
}

/// Semaphore `lane.endPass`: the span of a pass says how many keys the listings held and how many flag sets changed.
#[test]
fn the_poll_span_counts_what_was_listed_and_what_changed() {
    run(|handle| async move {
        let dir = TempDir::new();
        let (mut loader, exporter) = one_set_loader(&handle, &dir, None).await;
        loader.pass().await;
        loader.pass().await;
        let got: Vec<[String; 2]> = polls(&exporter)
            .iter()
            .map(|span| {
                let attrs = all_attributes(span);
                [
                    "semaphore.flagsource.listed",
                    "semaphore.flagsource.changed",
                ]
                .map(|key| attrs[key].clone())
            })
            .collect();
        assert_eq!(got, [["1", "1"], ["1", "0"]]);
    });
}

/// A source whose listing never answers; it says when it was asked.
struct Hanging(Mutex<Option<oneshot::Sender<()>>>);

impl Source for Hanging {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        if let Some(asked) = self.0.lock().unwrap().take() {
            let _ = asked.send(());
        }
        Box::pin(std::future::pending())
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(std::future::pending())
    }
}

/// Semaphore `lane.endPass`: a pass that the stop of the relay cuts is `cancelled`, which is not an error.
#[test]
fn a_pass_that_is_cut_has_the_cancelled_result() {
    run(|handle| async move {
        let dir = TempDir::new();
        let (asked, told) = oneshot::channel();
        let source: Arc<dyn Source> = Arc::new(Hanging(Mutex::new(Some(asked))));
        let (mut loader, exporter) = one_set_loader(&handle, &dir, Some(source)).await;
        // the pass is polled first and dropped with the race once its listing was asked
        let _ = race2(loader.pass(), told).await;
        let spans = polls(&exporter);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].status, Status::Unset);
        assert_eq!(
            all_attributes(&spans[0])["semaphore.flagsource.result"],
            "cancelled"
        );
    });
}
