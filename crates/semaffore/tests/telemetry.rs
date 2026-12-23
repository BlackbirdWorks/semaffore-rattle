//! The wiring of OpenTelemetry in a whole relay: what reaches the collector (the original's `bind_failure`, `otel_ca`
//! and `s3_spans`, and the request path).

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;

use common::{exchange, free_port, leaving_no_descriptor, until, Collector, NoAws, TempDir, BOUND};
use semaffore::app::{run_with, RunError};
use semaffore::host::{Host, Signals};
use semaffore::wire::WireError;
use sr_config::Overrides;
use sr_log::Capture;
use sr_otel::Variables;
use sr_rt::{mpsc, JoinHandle, ManualTimer, Runtime};

const OPS_LISTENING: &str = "\"message\":\"ops listening\"";

struct Relay {
    runtime: Runtime,
    run: Option<JoinHandle<Result<(), RunError>>>,
    lines: Capture,
    stop: mpsc::Sender<()>,
}

impl Relay {
    fn start(config: PathBuf, variables: Variables) -> Self {
        let runtime = Runtime::new(2).unwrap();
        let (signals, _hangup, stop) = Signals::channel();
        let lines = Capture::default();
        let host = Host {
            handle: runtime.handle(),
            timer: Arc::new(ManualTimer::new()),
            sink: Arc::new(lines.clone()),
            log: Arc::default(),
            aws: Arc::new(NoAws),
            signals: Some(signals),
        };
        let run = runtime.spawn(async move {
            run_with(
                host,
                &config,
                &Overrides::default(),
                &variables,
                Arc::new(|_: &str| None),
            )
            .await
        });
        Self {
            runtime,
            run: Some(run),
            lines,
            stop,
        }
    }

    fn ended(&self) -> bool {
        self.run.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Wait for the run to end by itself, then require that no task is left.
    fn outcome(mut self) -> Result<(), RunError> {
        let run = self.run.take().unwrap();
        let result = self.runtime.block_on(run).unwrap();
        let runtime = &self.runtime;
        assert!(until(|| runtime.alive_tasks() == 0), "a task is left");
        self.runtime.shutdown(BOUND);
        result
    }

    fn stopped(self) -> Result<(), RunError> {
        self.stop.try_send(()).unwrap();
        self.outcome()
    }
}

/// A relay that holds its port and answers `/readyz` 200, with its address. A port another socket took in between is
/// given up for a new one.
/// The relay, the address of its main listener and the one of its ops listener.
fn serving(dir: &TempDir, source: &str, tracing: &str) -> (Relay, String, String) {
    for _ in 0..5 {
        let address = format!("127.0.0.1:{}", free_port());
        let ops = format!("127.0.0.1:{}", free_port());
        let config = bootstrap(dir, source, tracing, (&address, &ops));
        let relay = Relay::start(config, Variables::default());
        assert!(
            until(|| relay.lines.lines_with(OPS_LISTENING) > 0 || relay.ended()),
            "{}",
            relay.lines.text()
        );
        if relay.ended() {
            let error = relay.outcome().unwrap_err();
            assert!(matches!(error, RunError::Listen { .. }), "{error}");
            continue;
        }
        assert!(
            until(|| exchange(&address, &get("/readyz")).starts_with("HTTP/1.1 200")),
            "{}",
            relay.lines.text()
        );
        return (relay, address, ops);
    }
    panic!("no port could be had");
}

fn get(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nHost: relay.local\r\nConnection: close\r\n\r\n")
}

/// `ops` is the address of the ops listener, or empty for none.
fn bootstrap(dir: &TempDir, source: &str, tracing: &str, (address, ops): (&str, &str)) -> PathBuf {
    std::fs::create_dir_all(dir.path().join("flagsets")).unwrap();
    let config = dir.path().join("bootstrap.yaml");
    let ops = if ops.is_empty() {
        String::new()
    } else {
        format!("    - {{name: o, role: ops, address: \"{ops}\"}}\n")
    };
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n{source}flagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nobservability:\n  tracing: {tracing}\nserver:\n  listeners:\n    - {{name: api, address: \"{address}\"}}\n{ops}"
        ),
    )
    .unwrap();
    config
}

fn file_source(dir: &TempDir) -> String {
    format!(
        "  control: {{type: file, path: {}}}\n",
        dir.path().display()
    )
}

#[test]
fn a_bind_failure_ends_through_the_bounded_telemetry_shutdown() {
    leaving_no_descriptor(|| {
        let collector = Collector::start("");
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let busy = taken.local_addr().unwrap().to_string();
        let dir = TempDir::new();
        let tracing = format!("{{otlpEndpoint: \"{}\"}}", collector.url());
        let config = bootstrap(&dir, &file_source(&dir), &tracing, (&busy, ""));
        let error = Relay::start(config, Variables::default())
            .outcome()
            .unwrap_err();
        assert!(
            matches!(error, RunError::Listen { role: "main", .. }),
            "{error}"
        );
        // the shutdown was awaited by the run: what it exported is already at the collector
        assert!(collector.holds("POST /v1/"), "no final export");
    });
}

#[test]
fn otel_ca_certificate_is_read_from_variables() {
    leaving_no_descriptor(|| {
        let dir = TempDir::new();
        let bad_pem = dir.path().join("bad.pem");
        std::fs::write(
            &bad_pem,
            "-----BEGIN CERTIFICATE-----\nnot-base64!!!\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let config = bootstrap(
            &dir,
            &file_source(&dir),
            "{otlpEndpoint: \"http://127.0.0.1:1\"}",
            (&format!("127.0.0.1:{}", free_port()), ""),
        );
        let cases = [
            (
                "missing certificate file",
                dir.path().join("missing.pem").display().to_string(),
                "OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read",
            ),
            (
                "malformed PEM certificate",
                bad_pem.display().to_string(),
                "building the OTLP exporter: building the HTTP client failed",
            ),
        ];
        for (name, path, want) in cases {
            let variables = Variables::read(|variable| {
                (variable == "OTEL_EXPORTER_OTLP_CERTIFICATE").then(|| path.clone())
            });
            let result = Relay::start(config.clone(), variables).outcome();
            let Err(RunError::Wire(WireError::Telemetry(message))) = result else {
                panic!("{name}: expected a telemetry error, got {result:?}");
            };
            assert_eq!(message, want, "{name}");
        }
    });
}

#[test]
fn the_first_pass_exports_a_listing_span_and_the_pass_attributes() {
    leaving_no_descriptor(|| {
        let collector = Collector::start("");
        let store = Collector::start("<ListBucketResult></ListBucketResult>");
        let dir = TempDir::new();
        // any value: the scripted server checks no signature
        let secret = dir.path().join("credential");
        std::fs::write(&secret, "test").unwrap();
        let secret = secret.display();
        let source = format!(
            "  control:\n    type: s3\n    bucket: flags\n    region: us-east-1\n    endpoint: {}\n    pathStyle: true\n    credentials:\n      type: static\n      accessKeyId: {{fromFile: {secret}}}\n      secretAccessKey: {{fromFile: {secret}}}\n",
            store.url()
        );
        let tracing = format!("{{otlpEndpoint: \"{}\"}}", collector.url());
        let (relay, ..) = serving(&dir, &source, &tracing);
        relay.stopped().unwrap();
        for name in [
            "S3.ListObjectsV2",
            "flagsource poll",
            "semaphore.flagsource.connections",
            "semaphore.flagsource.prefixes",
            "semaphore.flagsource.result",
            "semaphore.flagsource.incomplete",
        ] {
            assert!(collector.holds(name), "no export named {name}");
        }
    });
}

#[test]
fn a_request_span_and_the_runtime_metrics_reach_the_collector_at_the_stop() {
    leaving_no_descriptor(|| {
        let collector = Collector::start("");
        let dir = TempDir::new();
        let tracing = format!("{{otlpEndpoint: \"{}\"}}", collector.url());
        std::fs::create_dir_all(dir.path().join("flagsets")).unwrap();
        let (relay, address, ops) = serving(&dir, &file_source(&dir), &tracing);
        let answer = exchange(
            &address,
            "POST /ofrep/v1/evaluate/flags/abc HTTP/1.1\r\nHost: relay.local\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        );
        assert!(answer.starts_with("HTTP/1.1 "), "{answer}");
        let info = exchange(&ops, &get("/info"));
        assert!(
            info.contains("\"openTelemetry\":{\"traces\":{\"exporter\":\"otlp\""),
            "{info}"
        );
        relay.stopped().unwrap();
        for name in [
            "POST /v1/traces",
            "POST /ofrep/v1/evaluate/flags/{flagKey}",
            "POST /v1/metrics",
            "process.memory.usage",
            "process.memory.virtual",
            "process.cpu.time",
            "process.thread.count",
            "tokio.runtime.workers",
            "tokio.runtime.alive_tasks",
            "tokio.runtime.global_queue_depth",
        ] {
            assert!(collector.holds(name), "no export named {name}");
        }
        // the original's binary gives its tracer no meter
        assert!(!collector.holds("http.server.request.duration"));
    });
}
