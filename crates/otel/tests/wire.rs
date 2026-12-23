//! What a collector sees, against dumps of the original's exporter (its crate versions) sending the same spans.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/run.rs"]
mod run;

use std::time::Duration;

use run::{collector, settings};
use sr_core::trace::{Component, Tracer};
use sr_otel::{encode, EventData, OtelTracer, SpanData, Variables};
use sr_otlp::common::{KeyValue, Resource, Value};
use sr_otlp::span::{SpanContext, SpanId, TraceId, SAMPLED};
use sr_otlp::trace::{SpanKind, Status};

const HEAD: &str = include_str!("fixtures/traces_head.txt");
const BODY: &str = include_str!("fixtures/traces_body.hex");

fn context(trace: u128, span: u64) -> SpanContext {
    SpanContext::new(
        TraceId::from(trace.to_be_bytes()),
        SpanId::from(span.to_be_bytes()),
    )
    .with_flags(SAMPLED)
}

fn string(key: &str, value: &str) -> KeyValue {
    KeyValue::new(key, Value::String(value.to_owned()))
}

fn blank(scope: &'static str, name: &str, context: SpanContext, kind: SpanKind) -> SpanData {
    SpanData {
        scope,
        name: name.to_owned(),
        context,
        parent: None,
        kind,
        start: 0,
        end: 0,
        attributes: Vec::new(),
        events: Vec::new(),
        links: Vec::new(),
        dropped: (0, 0, 0),
        status: Status::default(),
    }
}

fn spans() -> Vec<SpanData> {
    let trace = 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10;
    let base = 1_700_000_000_000_000_000;
    let mut server = blank(
        "github.com/blackbirdworks/huma-middleware/middleware/tracing",
        "POST /ofrep/v1/evaluate/flags/{key}",
        context(trace, 0x1112_1314_1516_1718),
        SpanKind::Server,
    );
    server.parent = Some((SpanId::from(0x2122_2324_2526_2728_u64.to_be_bytes()), true));
    server.start = base;
    server.end = base + 1000;
    server.attributes = vec![
        string("s", "text"),
        KeyValue::new("i", Value::Int(-7)),
        KeyValue::new("b", Value::Bool(false)),
        KeyValue::new("d", Value::Double(1.5)),
        KeyValue::new(
            "a",
            Value::Array(vec![
                Value::String("x".to_owned()),
                Value::String("y".to_owned()),
            ]),
        ),
        string("empty", ""),
        KeyValue::new("zero", Value::Int(0)),
    ];
    server.events = vec![EventData {
        name: "exception".to_owned(),
        time: base + 500,
        attributes: vec![
            string("exception.type", "t"),
            string("exception.message", "m"),
        ],
    }];
    server.links = vec![context(0x11, 0x22)];
    server.dropped = (1, 2, 3);
    server.status = Status::Error("Invalid HTTP status code 99".to_owned());
    let mut child = blank(
        "semaphore",
        "MULTI SMISMEMBER EXEC",
        context(trace, 0x3132_3334_3536_3738),
        SpanKind::Client,
    );
    child.parent = Some((SpanId::from(0x1112_1314_1516_1718_u64.to_be_bytes()), false));
    child.start = base + 100;
    child.end = base + 200;
    child.status = Status::Ok;
    let mut root = blank(
        "semaphore",
        "flagsource poll",
        context(0x22, 0x44),
        SpanKind::Internal,
    );
    (root.start, root.end) = (5, 6);
    root.attributes = vec![string("semaphore.work", "background")];
    vec![server, child, root]
}

/// The order of a resource's attributes is random in the original; this is the order of the dump.
fn resource() -> Resource {
    Resource::new(vec![
        KeyValue::new("process.pid", Value::Int(7)),
        string("service.version", "test"),
        string("service.name", "semaffore"),
    ])
}

#[test]
fn the_body_is_the_original_byte_for_byte() {
    let got: String = encode(&resource(), &spans())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(got, BODY.trim());
}

/// Every header line but the address and the length, which depend on the run.
fn lines(head: &str) -> Vec<String> {
    let mut lines: Vec<String> = head
        .lines()
        .map(str::to_ascii_lowercase)
        .filter(|line| {
            !line.is_empty() && !line.starts_with("host:") && !line.starts_with("content-length:")
        })
        .collect();
    lines.sort();
    lines
}

#[test]
fn the_head_has_the_headers_of_the_original() {
    let (endpoint, received, server) = collector("200 OK");
    run::run(|env, _log| async move {
        let config = settings(Some(endpoint), Variables::default());
        let tracer = OtelTracer::otlp(&config, &env).unwrap();
        drop(tracer.background(Component::FlagSource, "poll"));
        tracer.shutdown(Duration::from_secs(30)).await.unwrap();
        let head = received.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(lines(&head), lines(HEAD));
        for name in ["host: ", "content-length: "] {
            assert!(head.to_ascii_lowercase().contains(name), "{name}");
        }
    });
    server.join().unwrap();
}
