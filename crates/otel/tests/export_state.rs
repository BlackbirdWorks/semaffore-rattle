//! Export-state log parity tests (port of Go `export_state_test.go`). The metrics rows come with the metrics exporter.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/run.rs"]
mod run;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use run::{collector, settings};
use sr_core::ratelimit::Elapsed;
use sr_core::trace::{Component, Tracer};
use sr_otel::export_state::{Observed, StateMetricExporter, StateSpanExporter};
use sr_otel::{
    ExportFailed, ExportFuture, InMemorySpanExporter, MetricExport, MetricsData, OtelTracer,
    SpanData, SpanExport, Variables,
};

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Elapsed for ManualClock {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

struct Flaky(Arc<AtomicBool>);

impl SpanExport for Flaky {
    fn export(&self, _batch: Vec<SpanData>) -> ExportFuture<'_> {
        let result = if self.0.load(Ordering::SeqCst) {
            Err(ExportFailed)
        } else {
            Ok(())
        };
        Box::pin(std::future::ready(result))
    }
}

#[test]
fn export_state_transitions_and_15_minute_reminder() {
    run::run(|env, log| async move {
        let spans = Arc::new(InMemorySpanExporter::default());
        let tracer = OtelTracer::with_simple_exporter(
            &settings(None, Variables::default()),
            &env,
            spans.clone(),
        );
        drop(tracer.background(Component::FlagSource, "poll"));
        let batch = spans.finished_spans();
        let down = Arc::new(AtomicBool::new(false));
        let clock = Arc::new(ManualClock::default());
        let state = StateSpanExporter::with_clock(
            Flaky(down.clone()),
            Arc::new(Observed::default()),
            clock.clone(),
            &env.log,
        );
        let first = "trace export delivered its first batch";
        let failing = "trace export is failing: spans are dropped until it recovers";
        let recovered = "trace export recovered";

        for _ in 0..2 {
            assert_eq!(state.export(batch.clone()).await, Ok(()));
        }
        assert_eq!(log.lines_with(first), 1, "{}", log.text());
        assert!(log.text().contains("spans=1"), "{}", log.text());

        down.store(true, Ordering::SeqCst);
        for _ in 0..50 {
            assert_eq!(state.export(batch.clone()).await, Ok(()));
        }
        assert_eq!(log.lines_with(failing), 1, "{}", log.text());
        assert!(log.text().contains("failedBatches=1"), "{}", log.text());
        assert!(!log.text().contains("httpStatus"), "{}", log.text());

        clock.0.fetch_add(15 * 60, Ordering::SeqCst);
        assert_eq!(state.export(batch.clone()).await, Ok(()));
        assert_eq!(log.lines_with(failing), 2, "{}", log.text());
        assert!(log.text().contains("failedBatches=51"), "{}", log.text());

        down.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            assert_eq!(state.export(batch.clone()).await, Ok(()));
        }
        assert_eq!(log.lines_with(recovered), 1, "{}", log.text());
        assert_eq!(log.lines_with(first), 1, "{}", log.text());
    });
}

#[test]
fn http_error_status_is_logged_without_collector_url_or_body() {
    struct Case {
        name: &'static str,
        status_line: &'static str,
        want_field: &'static str,
    }
    let cases = [
        Case {
            name: "404 logs httpStatus=404 without url or body",
            status_line: "404 Not Found",
            want_field: "httpStatus=404",
        },
        Case {
            name: "401 logs httpStatus=401 without url or body",
            status_line: "401 Unauthorized",
            want_field: "httpStatus=401",
        },
    ];
    for case in cases {
        let (endpoint, received, server) = collector(case.status_line);
        run::run(|env, log| async move {
            let config = settings(Some(endpoint.clone()), Variables::default());
            let tracer = OtelTracer::otlp(&config, &env).unwrap();
            drop(tracer.background(Component::FlagSource, "poll"));
            tracer.shutdown(Duration::from_secs(30)).await.unwrap();
            assert!(
                received.recv_timeout(Duration::from_secs(30)).is_ok(),
                "{}",
                case.name
            );
            let text = log.text();
            assert_eq!(
                log.lines_with("trace export is failing"),
                1,
                "{}: {text}",
                case.name
            );
            assert!(text.contains(case.want_field), "{}: {text}", case.name);
            assert!(!text.contains("secret-body!"), "{}: {text}", case.name);
            assert!(!text.contains(&endpoint), "{}: {text}", case.name);
        });
        server.join().unwrap();
    }
}

struct FlakyMetrics(Arc<AtomicBool>);

impl MetricExport for FlakyMetrics {
    fn export(&self, _data: MetricsData) -> ExportFuture<'_> {
        let result = if self.0.load(Ordering::SeqCst) {
            Err(ExportFailed)
        } else {
            Ok(())
        };
        Box::pin(std::future::ready(result))
    }
}

#[test]
fn metric_export_state_transitions_and_15_minute_reminder() {
    run::run(|env, log| async move {
        let down = Arc::new(AtomicBool::new(false));
        let clock = Arc::new(ManualClock::default());
        let state = StateMetricExporter::with_clock(
            FlakyMetrics(down.clone()),
            Arc::new(Observed::default()),
            clock.clone(),
            &env.log,
        );
        let data = || MetricsData { scopes: Vec::new() };
        let first = "metric export delivered its first batch";
        let failing = "metric export is failing: metrics are dropped until it recovers";
        let recovered = "metric export recovered";

        for _ in 0..2 {
            assert_eq!(state.export(data()).await, Ok(()));
        }
        assert_eq!(log.lines_with(first), 1, "{}", log.text());
        assert!(log.text().contains("items=1"), "{}", log.text());

        down.store(true, Ordering::SeqCst);
        for _ in 0..50 {
            assert_eq!(state.export(data()).await, Ok(()));
        }
        assert_eq!(log.lines_with(failing), 1, "{}", log.text());
        assert!(!log.text().contains("httpStatus"), "{}", log.text());

        clock.0.fetch_add(15 * 60, Ordering::SeqCst);
        assert_eq!(state.export(data()).await, Ok(()));
        assert_eq!(log.lines_with(failing), 2, "{}", log.text());
        assert!(log.text().contains("failedBatches=51"), "{}", log.text());

        down.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            assert_eq!(state.export(data()).await, Ok(()));
        }
        assert_eq!(log.lines_with(recovered), 1, "{}", log.text());
        assert_eq!(log.lines_with(first), 1, "{}", log.text());
    });
}
