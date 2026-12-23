//! Tests for OTLP exporter headers, timeouts from `Variables`, and instrumentation scope name.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/run.rs"]
mod run;
mod support;

use std::sync::Arc;
use std::time::Duration;

use run::{collector, settings};
use sr_core::trace::{Component, Tracer};
use sr_otel::{InMemorySpanExporter, OtelTracer, Variables, DEFAULT_EXPORT_TIMEOUT};
use support::{decode, vars};

#[test]
fn otlp_headers_reach_collector_and_signal_headers_win() {
    struct Case {
        name: &'static str,
        general: Option<String>,
        traces: Option<String>,
        want_headers: Vec<(&'static str, String)>,
        absent: Vec<String>,
    }
    let general_value = decode("Z2VuZXJhbC1oZWFkZXItdmFs");
    let signal_value = decode("c2lnbmFsLWhlYWRlci12YWw=");
    let cases = [
        Case {
            name: "general headers sent when signal header unset",
            general: Some(format!("x-team={general_value},x-env=dev")),
            traces: None,
            want_headers: vec![
                ("x-team", general_value.clone()),
                ("x-env", "dev".to_owned()),
                ("content-type", "application/x-protobuf".to_owned()),
                ("user-agent", "OTel-OTLP-Exporter-Rust/0.33.1".to_owned()),
            ],
            absent: Vec::new(),
        },
        Case {
            name: "signal headers override general headers",
            general: Some(format!("x-team={general_value}")),
            traces: Some(format!("x-trace-key={signal_value}")),
            want_headers: vec![("x-trace-key", signal_value)],
            absent: vec!["x-team:".to_owned(), general_value],
        },
    ];
    for case in cases {
        let mut pairs = Vec::new();
        if let Some(value) = &case.general {
            pairs.push(("OTEL_EXPORTER_OTLP_HEADERS", value.as_str()));
        }
        if let Some(value) = &case.traces {
            pairs.push(("OTEL_EXPORTER_OTLP_TRACES_HEADERS", value.as_str()));
        }
        let variables = vars(&pairs);
        let (endpoint, received, server) = collector("200 OK");
        run::run(|env, _log| async move {
            let tracer = OtelTracer::otlp(&settings(Some(endpoint), variables), &env).unwrap();
            drop(tracer.background(Component::FlagSource, "poll"));
            tracer.shutdown(Duration::from_secs(30)).await.unwrap();
            let head = received
                .recv_timeout(Duration::from_secs(30))
                .unwrap()
                .to_ascii_lowercase();
            assert!(
                head.starts_with("post /v1/traces "),
                "{}: {head}",
                case.name
            );
            for (name, value) in &case.want_headers {
                let line = format!("{name}: {}", value.to_ascii_lowercase());
                assert!(head.contains(&line), "{}: missing {name}", case.name);
            }
            for absent in &case.absent {
                assert!(
                    !head.contains(&absent.to_ascii_lowercase()),
                    "{}: general header leaked",
                    case.name
                );
            }
        });
        server.join().unwrap();
    }
}

#[test]
fn export_timeout_is_read_from_variables() {
    struct Case {
        name: &'static str,
        general: Option<&'static str>,
        traces: Option<&'static str>,
        want: Duration,
    }
    let cases = [
        Case {
            name: "defaults to 10s when unset",
            general: None,
            traces: None,
            want: DEFAULT_EXPORT_TIMEOUT,
        },
        Case {
            name: "general timeout applies",
            general: Some("2500"),
            traces: None,
            want: Duration::from_millis(2500),
        },
        Case {
            name: "signal timeout overrides general timeout",
            general: Some("5000"),
            traces: Some("150"),
            want: Duration::from_millis(150),
        },
        Case {
            name: "invalid signal timeout falls back to general",
            general: Some("3000"),
            traces: Some("not-a-number"),
            want: Duration::from_millis(3000),
        },
        Case {
            name: "zero signal timeout falls back to general",
            general: Some("1800"),
            traces: Some("0"),
            want: Duration::from_millis(1800),
        },
    ];
    for case in cases {
        let mut pairs = Vec::new();
        if let Some(value) = case.general {
            pairs.push(("OTEL_EXPORTER_OTLP_TIMEOUT", value));
        }
        if let Some(value) = case.traces {
            pairs.push(("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", value));
        }
        let variables = vars(&pairs);
        run::run(|env, _log| async move {
            let config = settings(Some("http://127.0.0.1:4318".to_owned()), variables);
            let tracer = OtelTracer::otlp(&config, &env).unwrap();
            assert_eq!(tracer.export_timeout(), case.want, "{}", case.name);
            tracer.shutdown(Duration::from_secs(30)).await.unwrap();
        });
    }
}

#[test]
fn instrumentation_scope_name_is_semaphore() {
    struct Case {
        name: &'static str,
        component: Component,
        work: &'static str,
    }
    let cases = [
        Case {
            name: "flag source background span uses semaphore scope",
            component: Component::FlagSource,
            work: "poll",
        },
        Case {
            name: "exporter background span uses semaphore scope",
            component: Component::Exporter,
            work: "flush",
        },
        Case {
            name: "segments background span uses semaphore scope",
            component: Component::Segments,
            work: "snapshot refresh",
        },
    ];
    for case in cases {
        run::run(|env, _log| async move {
            let exporter = Arc::new(InMemorySpanExporter::default());
            let tracer = OtelTracer::with_simple_exporter(
                &settings(None, Variables::default()),
                &env,
                exporter.clone(),
            );
            drop(tracer.background(case.component, case.work));
            let spans = exporter.finished_spans();
            assert_eq!(spans.len(), 1, "{}", case.name);
            assert_eq!(spans[0].scope, "semaphore", "{}", case.name);
        });
    }
}

#[test]
fn export_timeout_is_read_from_variables_for_both_signals() {
    type Row<'a> = (&'a str, [Option<&'a str>; 3], u64, u64);
    let rows: [Row<'static>; 5] = [
        ("defaults", [None, None, None], 10_000, 10_000),
        ("general", [Some("2500"), None, None], 2500, 2500),
        (
            "signal wins",
            [Some("5000"), Some("150"), Some("400")],
            150,
            400,
        ),
        (
            "invalid signal",
            [Some("3000"), Some("not-a-number"), Some("2s")],
            3000,
            3000,
        ),
        (
            "zero signal",
            [Some("1800"), Some("0"), Some("0")],
            1800,
            1800,
        ),
    ];
    for (name, values, traces, metrics) in rows {
        let names = [
            "OTEL_EXPORTER_OTLP_TIMEOUT",
            "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
            "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT",
        ];
        let pairs: Vec<(&str, &str)> = names
            .into_iter()
            .zip(values)
            .filter_map(|(key, value)| Some((key, value?)))
            .collect();
        let variables = support::vars(&pairs);
        run::run(|env, _log| async move {
            let endpoint = Some("http://127.0.0.1:4318".to_owned());
            let config = run::settings(endpoint, variables);
            let tracer = sr_otel::OtelTracer::otlp(&config, &env).unwrap();
            assert_eq!(
                tracer.export_timeout(),
                std::time::Duration::from_millis(traces),
                "{name}"
            );
            tracer
                .shutdown(std::time::Duration::from_secs(30))
                .await
                .unwrap();
            let runtime = sr_otel::RuntimeMetrics::otlp(&config, &env).unwrap();
            assert_eq!(
                runtime.export_timeout(),
                std::time::Duration::from_millis(metrics),
                "{name}"
            );
            // nothing listens: only the end of the task matters here
            let _ended = runtime.shutdown(std::time::Duration::from_secs(30)).await;
        });
    }
}
