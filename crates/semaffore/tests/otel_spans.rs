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

use std::sync::Arc;

use sr_config::Sampler;
use sr_core::trace::{Component, SharedTracer, SpanEnd};
use sr_http::server::router;
use sr_http::traced::Traced;
use sr_log::Logger;
use sr_otel::{Env, InMemorySpanExporter, OtelTracer, Settings, SpanData, Variables};
use sr_otlp::common::Value;
use sr_otlp::trace::{SpanKind, Status};
use sr_rt::Handle;

use common::{run, wiring};
use rig::{decode, prepare, standard_files, Served, TENANT};

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";
const ROUTE: &str = "/ofrep/v1/evaluate/flags/{flagKey}";
const FLAG: &str = "/ofrep/v1/evaluate/flags/bool-flag";

fn settings(trusted: bool, skip: &[&str]) -> Settings {
    let mut settings = Settings::from_bootstrap(None, "test", Variables::default());
    settings.skip_paths = skip.iter().map(|path| (*path).to_owned()).collect();
    settings.trusted_caller = trusted;
    settings
}

struct App {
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
        let service = Traced::new(router(prepared.state()), Arc::clone(&tracer));
        Self {
            served: Served::start(handle, Arc::new(service)),
            exporter,
            tracer,
        }
    }

    /// The status of one request with the tenant's key and `headers`.
    fn call(&self, method: &str, path: &str, headers: &[(&str, &str)]) -> u16 {
        let mut lines = String::new();
        if !headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("x-api-key"))
        {
            lines = format!("x-api-key: {}\r\n", decode(TENANT));
        }
        for (name, value) in headers {
            lines.push_str(&format!("{name}: {value}\r\n"));
        }
        let body = if method == "POST" {
            lines.push_str("content-type: application/json\r\n");
            r#"{"context":{"targetingKey":"u"}}"#
        } else {
            ""
        };
        self.served.send(method, path, &lines, body).status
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
            let want = ["request", row.status.1, "POST", "agent/1", "relay"]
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
