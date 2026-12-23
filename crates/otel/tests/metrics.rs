//! The runtime metrics, the request duration histogram, the periodic reader and their export.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::panic
)]

#[path = "support/run.rs"]
mod run;
#[path = "support/script.rs"]
mod script;
mod support;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use run::{run, settings};
use script::{Reply, Script};
use sr_core::ratelimit::Elapsed;
use sr_core::trace::{ServerStart, SpanEnd, Tracer};
use sr_otel::{
    cpu_seconds, encode_metrics, metrics_enabled, otlp_metric_exporter, process_status,
    ticks_to_f64, Env, ExportFuture, InMemoryMetricExporter, InMemorySpanExporter, MetricExport,
    MetricsData, OtelTracer, ProcessStatus, RuntimeMetrics, SdkSettings, Variables,
};
use sr_otlp::common::{KeyValue, Resource, Value};
use sr_otlp::metrics::{Data, Metric, Number};
use sr_rt::ManualTimer;
use support::{text, vars};

const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";
const ORIGINAL: &str = include_str!("fixtures/metrics_body.hex");

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Elapsed for ManualClock {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

#[test]
fn ticks_to_f64_converts_64_bit_counters_in_two_halves() {
    let rows: [(&str, u64, f64); 7] = [
        ("zero", 0, 0.0),
        ("one", 1, 1.0),
        ("hundred", 100, 100.0),
        ("u32 max", u64::from(u32::MAX), 4_294_967_295.0),
        ("high bit set", 1 << 32, 4_294_967_296.0),
        ("high and low halves", (1 << 32) | 0x01f4, 4_294_967_796.0),
        ("multiple high bits", (3 << 32) | 0x002a, 12_884_901_930.0),
    ];
    for (name, input, want) in rows {
        assert_eq!(ticks_to_f64(input).to_bits(), want.to_bits(), "{name}");
    }
}

#[test]
fn proc_files_are_parsed_with_checks() {
    let stat = "7 (a) b) R 1 2 3 4 5 6 7 8 9 10 250 50 0 0";
    let ticks: Vec<u8> = [17_u64, 50].iter().flat_map(|w| w.to_ne_bytes()).collect();
    struct Case {
        name: &'static str,
        status: &'static str,
        stat: &'static str,
        auxv: Vec<u8>,
        want: ProcessStatus,
        cpu: Option<(f64, f64)>,
    }
    let cases = [
        Case {
            name: "all there",
            status: "Name:\tx\nVmSize:\t  10 kB\nVmRSS:\t 2 kB\nThreads:\t3\n",
            stat,
            auxv: ticks,
            want: ProcessStatus {
                resident: Some(2048),
                virtual_size: Some(10240),
                threads: Some(3),
            },
            cpu: Some((5.0, 1.0)),
        },
        Case {
            name: "no auxiliary vector: 100 ticks",
            status: "VmRSSx: 1 kB\nThreads: many\n",
            stat,
            auxv: Vec::new(),
            want: ProcessStatus::default(),
            cpu: Some((2.5, 0.5)),
        },
        Case {
            name: "cut short",
            status: "VmRSS:",
            stat: "7 (a) R 1 2",
            auxv: vec![1, 2, 3],
            want: ProcessStatus::default(),
            cpu: None,
        },
    ];
    for (index, case) in cases.into_iter().enumerate() {
        let root = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("proc{index}"));
        let dir = root.join("proc/self");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("status"), case.status).unwrap();
        std::fs::write(dir.join("stat"), case.stat).unwrap();
        std::fs::write(dir.join("auxv"), &case.auxv).unwrap();
        assert_eq!(process_status(&root), case.want, "{}", case.name);
        assert_eq!(cpu_seconds(&root), case.cpu, "{}", case.name);
    }
    let none = std::path::Path::new("/nonexistent");
    assert_eq!(cpu_seconds(none), None);
    assert_eq!(process_status(none), ProcessStatus::default());
}

fn memory(env: &Env) -> (RuntimeMetrics, Arc<InMemoryMetricExporter>) {
    let exporter = Arc::new(InMemoryMetricExporter::default());
    let config = settings(None, Variables::default());
    (
        RuntimeMetrics::with_exporter(&config, env, exporter.clone()),
        exporter,
    )
}

fn find<'a>(data: &'a MetricsData, name: &str) -> Option<(&'static str, &'a Metric)> {
    data.scopes.iter().find_map(|(scope, metrics)| {
        let metric = metrics.iter().find(|m| m.name() == name)?;
        Some((*scope, metric))
    })
}

#[test]
fn the_runtime_instruments_are_those_of_the_original() {
    run(|env, _log| async move {
        let (metrics, exporter) = memory(&env);
        metrics.force_flush().await.unwrap();
        let got = &exporter.finished_metrics()[0];
        assert_eq!(got.scopes.len(), 1);
        assert_eq!(got.scopes[0].0, "semaffore.runtime");
        let names: Vec<(&str, &str)> = got.scopes[0]
            .1
            .iter()
            .map(|m| (m.name(), m.unit()))
            .collect();
        assert_eq!(
            names,
            [
                ("process.memory.usage", "By"),
                ("process.memory.virtual", "By"),
                ("process.cpu.time", "s"),
                ("process.thread.count", "{thread}"),
                ("tokio.runtime.workers", "{thread}"),
                ("tokio.runtime.alive_tasks", "{task}"),
                ("tokio.runtime.global_queue_depth", "{task}"),
            ]
        );
        let Data::Sum { points, monotonic } = find(got, "process.cpu.time").unwrap().1.data()
        else {
            panic!("a sum");
        };
        assert!(monotonic);
        assert_eq!(points.len(), 2);
        let shown = format!("{points:?}");
        assert!(shown.contains("process.cpu.state"), "{shown}");
        assert!(shown.find("user").unwrap() < shown.find("system").unwrap());
        let Data::Gauge(workers) = find(got, "tokio.runtime.workers").unwrap().1.data() else {
            panic!("a gauge");
        };
        assert!(format!("{workers:?}").contains(&format!("{:?}", Number::Int(2))));
        metrics.shutdown(Duration::from_secs(30)).await.unwrap();
    });
}

fn request<'a>(method: &'a str, route: Option<&'a str>, path: &'a str) -> ServerStart<'a> {
    ServerStart {
        method,
        route,
        path,
        host: "relay",
        peer: None,
        client: None,
        user_agent: None,
        http_version: "1.1",
        traceparent: None,
        tracestate: None,
    }
}

fn durations(data: &MetricsData) -> Vec<String> {
    let (scope, metric) = find(data, "http.server.request.duration").unwrap();
    assert_eq!(scope, SERVER_SCOPE);
    assert_eq!(metric.unit(), "s");
    let Data::Histogram(points) = metric.data() else {
        panic!("a histogram");
    };
    points.iter().map(|p| format!("{p:?}")).collect()
}

#[test]
fn a_request_duration_records_route_status_and_error_but_no_path() {
    type Row<'a> = (
        &'a str,
        &'a str,
        Option<&'a str>,
        u16,
        u64,
        &'a str,
        Option<&'a str>,
    );
    let rows: [Row<'static>; 3] = [
        (
            "200 matched",
            "POST",
            Some("/ofrep/v1/evaluate/flags/{flagKey}"),
            200,
            250,
            "POST",
            None,
        ),
        ("500 unmatched", "GET", None, 500, 125, "GET", Some("500")),
        ("404 other method", "PURGE", None, 404, 50, "_OTHER", None),
    ];
    for (name, method, route, status, millis, want_method, error) in rows {
        run(|env, _log| async move {
            let (metrics, exporter) = memory(&env);
            let clock = Arc::new(ManualClock::default());
            let tracer = OtelTracer::with_simple_exporter(
                &settings(None, Variables::default()),
                &env,
                Arc::new(InMemorySpanExporter::default()),
            )
            .with_meter_provider(&metrics)
            .with_clock(clock.clone());
            let mut span = tracer.server(&request(method, route, "/flags/probe-flag"));
            clock.0.fetch_add(millis, Ordering::SeqCst);
            span.finish(SpanEnd {
                status: Some(status),
                ..SpanEnd::default()
            });
            drop(span);
            metrics.force_flush().await.unwrap();
            let points = durations(&exporter.finished_metrics()[0]);
            assert_eq!(points.len(), 1, "{name}");
            let point = &points[0];
            let has = |key: &str, value: Value| {
                point.contains(&format!("{:?}", KeyValue::new(key, value)))
            };
            let string = |t: &str| Value::String(t.to_owned());
            assert!(has("http.request.method", string(want_method)), "{name}");
            assert!(has("url.scheme", string("http")), "{name}");
            assert!(
                has("http.response.status_code", Value::Int(status.into())),
                "{name}"
            );
            assert_eq!(point.contains("http.route"), route.is_some(), "{name}");
            assert_eq!(point.contains("error.type"), error.is_some(), "{name}");
            assert!(point.contains("count: 1,"), "{name}: {point}");
            let sum = format!("sum: {:?}", Duration::from_millis(millis).as_secs_f64());
            assert!(point.contains(&sum), "{name}: {point}");
            assert!(!point.contains("probe-flag"), "{name}");
            metrics.shutdown(Duration::from_secs(30)).await.unwrap();
        });
    }
}

/// The two times of the only data point are of the run, so they are zeroed on both sides.
fn without_times(hex: &str) -> String {
    let count = hex.find("210200000000000000").unwrap();
    let mut out = hex.to_owned();
    out.replace_range(count - 36..count, &"0".repeat(36));
    out
}

#[test]
fn the_histogram_is_the_original_byte_for_byte() {
    run(|env, _log| async move {
        let (metrics, exporter) = memory(&env);
        let clock = Arc::new(ManualClock::default());
        let tracer = OtelTracer::with_simple_exporter(
            &settings(None, Variables::default()),
            &env,
            Arc::new(InMemorySpanExporter::default()),
        )
        .with_meter_provider(&metrics)
        .with_clock(clock.clone());
        for millis in [250, 12_000] {
            let mut span = tracer.server(&request("POST", Some("/r"), "/r"));
            clock.0.fetch_add(millis, Ordering::SeqCst);
            span.finish(SpanEnd {
                status: Some(500),
                ..SpanEnd::default()
            });
        }
        metrics.force_flush().await.unwrap();
        let mut got = exporter.finished_metrics()[0].clone();
        got.scopes.retain(|(scope, _)| *scope == SERVER_SCOPE);
        let resource = Resource::new(vec![KeyValue::new(
            "service.name",
            Value::String("semaffore".to_owned()),
        )]);
        let body: String = encode_metrics(&resource, &got)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(without_times(&body), without_times(ORIGINAL.trim()));
        metrics.shutdown(Duration::from_secs(30)).await.unwrap();
    });
}

/// Tells each collection, then answers or never does.
struct Tell(mpsc::Sender<()>, bool);

impl MetricExport for Tell {
    fn export(&self, _data: MetricsData) -> ExportFuture<'_> {
        // the receiver outlives the reader
        let _sent = self.0.send(());
        if self.1 {
            Box::pin(std::future::pending())
        } else {
            Box::pin(std::future::ready(Ok(())))
        }
    }
}

#[test]
fn the_reader_collects_each_interval_and_once_more_at_shutdown() {
    let rows = [
        ("the default minute", None, 60_000),
        ("from the variable", Some("25"), 25),
        ("zero is ignored", Some("0"), 60_000),
    ];
    for (name, variable, millis) in rows {
        run(|env, _log| async move {
            let timer = Arc::new(ManualTimer::new());
            let env = Env {
                timer: timer.clone(),
                ..env
            };
            let mut config = settings(None, Variables::default());
            config.sdk = SdkSettings::read(|key| {
                (key == "OTEL_METRIC_EXPORT_INTERVAL")
                    .then(|| variable.map(str::to_owned))
                    .flatten()
            });
            let (sender, collected) = mpsc::channel();
            let metrics =
                RuntimeMetrics::with_exporter(&config, &env, Arc::new(Tell(sender, false)));
            for round in 0..2 {
                timer.wait_for_sleepers(1);
                timer.advance(Duration::from_millis(millis - 1));
                assert_eq!(timer.sleepers(), 1, "{name}");
                assert!(collected.try_recv().is_err(), "{name} {round}");
                timer.advance(Duration::from_millis(1));
                let got = collected.recv_timeout(Duration::from_secs(30));
                assert_eq!(got, Ok(()), "{name} {round}");
            }
            timer.wait_for_sleepers(1);
            metrics.shutdown(Duration::from_secs(30)).await.unwrap();
            assert_eq!(collected.try_recv(), Ok(()), "{name}: last");
            let again = metrics.shutdown(Duration::from_secs(30)).await;
            assert_eq!(again.unwrap_err().to_string(), "Shutdown already invoked");
        });
    }
}

#[test]
fn a_last_export_that_does_not_end_is_cut_at_the_bound() {
    run(|env, _log| async move {
        let (sender, _collected) = mpsc::channel();
        let config = settings(None, Variables::default());
        let metrics = RuntimeMetrics::with_exporter(&config, &env, Arc::new(Tell(sender, true)));
        let ended = metrics.shutdown(Duration::from_millis(20)).await;
        assert_eq!(
            ended.unwrap_err().to_string(),
            "Operation failed: Shutdown errors: [Timeout(20ms)]"
        );
    });
}

#[test]
fn metrics_go_to_their_own_url_with_their_own_headers_and_tell_their_state() {
    run(|env, log| async move {
        let replies = vec![
            Reply::Status(200, None),
            Reply::Status(404, None),
            Reply::Status(200, None),
        ];
        let script = Script::new(replies, Duration::ZERO);
        let variables = vars(&[
            ("OTEL_EXPORTER_OTLP_HEADERS", "x-team=general"),
            ("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "x-team=metrics"),
            ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "1500"),
        ]);
        let exporter = otlp_metric_exporter(
            &settings(Some("http://collector:4318".to_owned()), variables),
            &env,
            script.clone(),
        )
        .unwrap();
        for _ in 0..3 {
            let data = MetricsData { scopes: Vec::new() };
            assert_eq!(exporter.export(data).await, Ok(()));
        }
        let seen = script.seen.lock().unwrap();
        assert_eq!(seen[0].target, "/v1/metrics");
        assert!(seen[0].within >= Duration::from_millis(1500));
        assert!(seen[0].within < Duration::from_secs(5));
        assert!(seen[0].headers.contains(&(
            "x-team".to_owned(),
            text(&Value::String("metrics".to_owned()))
        )));
        for line in [
            "metric export delivered its first batch signal=\"metrics\" items=1",
            "metric export is failing: metrics are dropped until it recovers signal=\"metrics\"",
            "metric export recovered signal=\"metrics\" failedBatches=1 items=1",
        ] {
            assert_eq!(log.lines_with(line), 1, "{}", log.text());
        }
        assert!(log.text().contains("httpStatus=404"), "{}", log.text());
    });
}

#[test]
fn an_otlp_reader_is_built_from_the_settings_and_refuses_a_bad_endpoint() {
    run(|env, _log| async move {
        let variables = vars(&[("OTEL_EXPORTER_OTLP_TIMEOUT", "700")]);
        let endpoint = Some("http://127.0.0.1:1".to_owned());
        let metrics = RuntimeMetrics::otlp(&settings(endpoint, variables), &env).unwrap();
        assert_eq!(metrics.export_timeout(), Duration::from_millis(700));
        metrics.shutdown(Duration::from_secs(30)).await.unwrap();
        let bad = Some("http://[bad".to_owned());
        let error = RuntimeMetrics::otlp(&settings(bad, Variables::default()), &env).unwrap_err();
        assert!(error
            .to_string()
            .starts_with("building the OTLP exporter: "));
    });
}

#[test]
fn metrics_are_on_as_go_decides_it() {
    type Row<'a> = (&'a str, &'a [(&'a str, &'a str)], bool);
    let rows: [Row<'static>; 4] = [
        ("nothing", &[], false),
        (
            "its endpoint",
            &[("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "x")],
            true,
        ),
        (
            "the other endpoint",
            &[("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "x")],
            false,
        ),
        (
            "none",
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "x"),
                ("OTEL_METRICS_EXPORTER", "none"),
            ],
            false,
        ),
    ];
    for (name, pairs, on) in rows {
        assert_eq!(metrics_enabled(None, &vars(pairs)), on, "{name}");
    }
}
