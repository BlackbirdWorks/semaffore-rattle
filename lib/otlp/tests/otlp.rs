//! Byte-identical rows against `prost` 0.14.6 with `opentelemetry-proto` 0.33.1.
#![allow(clippy::arithmetic_side_effects)]

use sr_otlp::common::{KeyValue, Resource, Value};
use sr_otlp::metrics::{self, Data, HistogramPoint, Metric, Number, NumberPoint, ScopeMetrics};
use sr_otlp::span::{SpanContext, SpanId, TraceId};
use sr_otlp::trace::{self, Event, Link, ScopeSpans, Span, SpanKind, Status};
use sr_otlp::tracestate::TraceState;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn kv(key: &str, value: Value) -> KeyValue {
    KeyValue::new(key, value)
}

#[test]
fn any_value() {
    let cases = [
        ("any_string_empty", text(""), "0a00"),
        ("any_string", text("hi"), "0a026869"),
        ("any_bool_false", Value::Bool(false), "1000"),
        ("any_bool_true", Value::Bool(true), "1001"),
        ("any_int_zero", Value::Int(0), "1800"),
        ("any_int_neg", Value::Int(-1), "18ffffffffffffffffff01"),
        ("any_int_max", Value::Int(i64::MAX), "18ffffffffffffffff7f"),
        ("any_double", Value::Double(1.5), "21000000000000f83f"),
        ("any_double_zero", Value::Double(0.0), "210000000000000000"),
        ("any_bytes", Value::Bytes(vec![0, 255]), "3a0200ff"),
        (
            "any_array",
            Value::Array(vec![text("a"), text("")]),
            "2a090a030a01610a020a00",
        ),
        ("any_array_empty", Value::Array(Vec::new()), "2a00"),
        (
            "any_kvlist",
            Value::KvList(vec![kv("a", Value::Int(7))]),
            "32090a070a016112021807",
        ),
    ];
    for (name, value, want) in cases {
        assert_eq!(hex(&value.encode()), want, "{name}");
    }
}

#[test]
fn deep_values_are_cut_off() {
    let mut value = Value::Int(1);
    for _ in 0..10_000 {
        value = Value::Array(vec![value]);
    }
    assert!(value.encode().len() < 200, "deep nesting");
    // the drop of a very deep value recurses, so take it apart by hand
    while let Value::Array(mut inner) = value {
        value = inner.pop().unwrap_or(Value::Int(0));
    }
}

fn context(trace: u8, span: u8, flags: u8, remote: bool, state: &str) -> SpanContext {
    SpanContext::new(TraceId::from([trace; 16]), SpanId::from([span; 8]))
        .with_flags(flags)
        .with_remote(remote)
        .with_state(TraceState::parse(state))
}

fn minimal() -> Span {
    Span::new(context(1, 2, 1, false, ""), "n", SpanKind::Internal).with_times(1_000, 2_000)
}

fn full() -> Span {
    let start = 1_700_000_000_000_000_000;
    Span::new(
        context(3, 4, 1, false, "a=1,b=2"),
        "GET /x",
        SpanKind::Server,
    )
    .with_parent(SpanId::from([5; 8]), true)
    .with_times(start, start + 500_000)
    .with_attributes(vec![
        kv("s", text("v")),
        kv("i", Value::Int(200)),
        kv("b", Value::Bool(true)),
        kv("d", Value::Double(2.25)),
        kv("l", Value::Array(vec![text("x")])),
    ])
    .with_events(vec![
        Event::new("exception", start + 100_000)
            .with_attributes(vec![kv("exception.type", text("panic"))])
            .with_dropped_attributes(1),
        Event::new("", 0),
    ])
    .with_links(vec![Link::new(context(6, 7, 1, false, "k=v"))
        .with_attributes(vec![kv("a", Value::Int(1))])
        .with_dropped_attributes(2)])
    .with_dropped(3, 4, 5)
    .with_status(Status::Error("boom".to_owned()))
}

fn resource() -> Resource {
    Resource::new(vec![kv("service.name", text("semaffore"))])
}

#[test]
fn trace_requests() {
    let scope = |name: &'static str, spans| ScopeSpans::new(name, spans);
    let cases = [
        ("trace_minimal", resource(), vec![scope("semaphore", vec![minimal()])], "0a6b0a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f7265124a0a0b0a0973656d6170686f7265123b0a1001010101010101010101010101010101120802020202020202022a016e300139e80300000000000041d0070000000000007a00850101010000"),
        ("trace_full", resource(), vec![scope("semaphore", vec![full()])], "0ab6020a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f72651294020a0b0a0973656d6170686f72651284020a1003030303030303030303030303030303120804040404040404041a07613d312c623d32220805050505050505052a06474554202f7830023900002a36fe9c97174120a13136fe9c97174a080a017312030a01764a080a0169120318c8014a070a0162120210014a0e0a016412092100000000000002404a0c0a016c12072a050a030a017850035a3109a0862b36fe9c97171209657863657074696f6e1a190a0e657863657074696f6e2e7479706512070a0570616e696320015a0060046a310a1006060606060606060606060606060606120807070707070707071a036b3d7622070a0161120218012802350101000070057a081204626f6f6d1802850101030000"),
        ("trace_batch", resource(), vec![scope("semaphore", vec![minimal(), full()]), scope("other", vec![minimal()])], "0abb030a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f726512d1020a0b0a0973656d6170686f7265123b0a1001010101010101010101010101010101120802020202020202022a016e300139e80300000000000041d0070000000000007a008501010100001284020a1003030303030303030303030303030303120804040404040404041a07613d312c623d32220805050505050505052a06474554202f7830023900002a36fe9c97174120a13136fe9c97174a080a017312030a01764a080a0169120318c8014a070a0162120210014a0e0a016412092100000000000002404a0c0a016c12072a050a030a017850035a3109a0862b36fe9c97171209657863657074696f6e1a190a0e657863657074696f6e2e7479706512070a0570616e696320015a0060046a310a1006060606060606060606060606060606120807070707070707071a036b3d7622070a0161120218012802350101000070057a081204626f6f6d180285010103000012460a070a056f74686572123b0a1001010101010101010101010101010101120802020202020202022a016e300139e80300000000000041d0070000000000007a00850101010000"),
        ("trace_empty_resource", Resource::default(), Vec::new(), "0a020a00"),
    ];
    for (name, resource, spans, want) in cases {
        assert_eq!(
            hex(&trace::encode_request(&resource, &spans)),
            want,
            "{name}"
        );
    }
}

const START: u64 = 1_700_000_000_000_000_000;
const END: u64 = START + 60_000_000_000;

fn point(value: Number, attributes: Vec<KeyValue>) -> NumberPoint {
    NumberPoint::new(value, START, END).with_attributes(attributes)
}

#[test]
fn metric_requests() {
    let state = |name: &str| vec![kv("process.cpu.state", text(name))];
    let cases = [
        (
            "metric_sum_int",
            Metric::new("process.memory.usage", "By", "Resident set size of the process", Data::Sum {
                points: vec![point(Number::Int(4096), Vec::new())],
                monotonic: false,
            }),
            "0a95010a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f726512740a130a1173656d6166666f72652e72756e74696d65125d0a1470726f636573732e6d656d6f72792e757361676512205265736964656e74207365742073697a65206f66207468652070726f636573731a0242793a1f0a1b1100002a36fe9c9717190058712e0c9d97173100100000000000001002",
        ),
        (
            "metric_sum_double",
            Metric::new("process.cpu.time", "s", "CPU time of the process, by state", Data::Sum {
                points: vec![
                    point(Number::Double(1.5), state("user")),
                    point(Number::Double(0.0), state("system")),
                ],
                monotonic: true,
            }),
            "0aee010a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f726512cc010a130a1173656d6166666f72652e72756e74696d6512b4010a1070726f636573732e6370752e74696d6512214350552074696d65206f66207468652070726f636573732c2062792073746174651a01733a7a0a381100002a36fe9c9717190058712e0c9d971721000000000000f83f3a1b0a1170726f636573732e6370752e737461746512060a04757365720a3a1100002a36fe9c9717190058712e0c9d97172100000000000000003a1d0a1170726f636573732e6370752e737461746512080a0673797374656d10021801",
        ),
        (
            "metric_gauge",
            Metric::new(
                "tokio.runtime.workers",
                "{thread}",
                "Worker threads of the tokio runtime",
                Data::Gauge(vec![point(Number::Int(0), Vec::new())]),
            ),
            "0a9d010a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f7265127c0a130a1173656d6166666f72652e72756e74696d6512650a15746f6b696f2e72756e74696d652e776f726b6572731223576f726b65722074687265616473206f662074686520746f6b696f2072756e74696d651a087b7468726561647d2a1d0a1b1100002a36fe9c9717190058712e0c9d9717310000000000000000",
        ),
        (
            "metric_histogram",
            Metric::new(
                "http.server.request.duration",
                "s",
                "Duration of HTTP server requests.",
                Data::Histogram(vec![HistogramPoint::new(vec![0.005, 0.01], START, START + 1)
                    .with_attributes(vec![kv("http.request.method", text("GET"))])
                    .with_counts(vec![1, 0, 2], 0.0, 0.0, 0.5)]),
            ),
            "0a86020a1d0a1b0a0c736572766963652e6e616d65120b0a0973656d6166666f726512e4010a130a1173656d6166666f72652e72756e74696d6512cc010a1c687474702e7365727665722e726571756573742e6475726174696f6e12214475726174696f6e206f662048545450207365727665722072657175657374732e1a01734a85010a80011100002a36fe9c97171901002a36fe9c971721030000000000000029000000000000000032180100000000000000000000000000000002000000000000003a107b14ae47e17a743f7b14ae47e17a843f4a1c0a13687474702e726571756573742e6d6574686f6412050a0347455459000000000000000061000000000000e03f1002",
        ),
    ];
    for (name, metric, want) in cases {
        let scope = ScopeMetrics::new("semaffore.runtime", vec![metric]);
        assert_eq!(
            hex(&metrics::encode_request(&resource(), &[scope])),
            want,
            "{name}"
        );
    }
}

#[test]
fn histogram_recording() {
    let mut point = HistogramPoint::new(vec![1.0, 2.0], 1, 2);
    for value in [0.5, 1.0, 1.5, 2.0, 3.0] {
        point.record(value);
    }
    let want = HistogramPoint::new(vec![1.0, 2.0], 1, 2).with_counts(vec![2, 2, 1], 8.0, 0.5, 3.0);
    assert_eq!(point, want, "bounds are inclusive upper bounds");
}

#[test]
fn runtime_instruments() {
    use metrics::Instrument as I;
    let cases = [
        (I::MemoryUsage, "process.memory.usage", "By", "sum"),
        (I::MemoryVirtual, "process.memory.virtual", "By", "sum"),
        (I::CpuTime, "process.cpu.time", "s", "monotonic sum"),
        (I::ThreadCount, "process.thread.count", "{thread}", "sum"),
        (I::Workers, "tokio.runtime.workers", "{thread}", "gauge"),
        (
            I::AliveTasks,
            "tokio.runtime.alive_tasks",
            "{task}",
            "gauge",
        ),
        (
            I::GlobalQueueDepth,
            "tokio.runtime.global_queue_depth",
            "{task}",
            "gauge",
        ),
    ];
    for (instrument, name, unit, kind) in cases {
        let metric = instrument.metric(vec![point(Number::Int(1), Vec::new())]);
        let got = match metric.data() {
            Data::Sum {
                monotonic: true, ..
            } => "monotonic sum",
            Data::Sum {
                monotonic: false, ..
            } => "sum",
            Data::Gauge(_) => "gauge",
            Data::Histogram(_) => "histogram",
        };
        assert_eq!(
            (metric.name(), metric.unit(), got),
            (name, unit, kind),
            "{name}"
        );
    }
}
