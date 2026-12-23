//! Rows of semaffore's `tests/propagators.rs`, and edge rows answered by the SDK propagators of 0.33.1.

#![allow(
    clippy::indexing_slicing,
    clippy::type_complexity,
    clippy::arithmetic_side_effects
)]

use sr_otlp::propagation::{Entry, Propagators};
use sr_otlp::span::{SpanContext, SpanId, TraceId};
use sr_otlp::tracestate::TraceState;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN: &str = "00f067aa0ba902b7";

#[test]
fn fields_match_go_autoprop() {
    let multi = ["x-b3-flags", "x-b3-sampled", "x-b3-spanid", "x-b3-traceid"];
    let w3c = ["baggage", "traceparent", "tracestate"];
    let cases: [(&str, Option<&str>, Vec<&str>); 13] = [
        ("unset", None, w3c.to_vec()),
        ("empty", Some(""), w3c.to_vec()),
        ("blank", Some("   "), w3c.to_vec()),
        (
            "tracecontext",
            Some("tracecontext"),
            vec!["traceparent", "tracestate"],
        ),
        ("b3", Some("b3"), vec!["b3"]),
        ("b3multi", Some("b3multi"), multi.to_vec()),
        (
            "three",
            Some("tracecontext,baggage,b3multi"),
            [w3c.as_slice(), multi.as_slice()].concat(),
        ),
        ("none", Some("none"), vec![]),
        ("unknown skipped", Some("b3,unknown_prop"), vec!["b3"]),
        (
            "case, space, dedup",
            Some(" B3 , BAGGAGE , b3 "),
            vec!["b3", "baggage"],
        ),
        (
            "mixed",
            Some(" B3 , b3, unknown , TRACECONTEXT , "),
            vec!["b3", "traceparent", "tracestate"],
        ),
        ("commas only", Some(",,"), vec![]),
        ("none with another", Some("none,b3"), vec!["b3"]),
    ];
    for (name, spec, want) in cases {
        assert_eq!(Propagators::from_spec(spec).fields(), want, "{name}");
    }
    assert_eq!(
        Propagators::from_spec(Some("b3,Zipkin,x")).unknown(),
        ["zipkin", "x"],
        "unknown names"
    );
}

fn render(context: Option<&SpanContext>) -> String {
    context.map_or_else(
        || "none".to_owned(),
        |c| {
            format!(
                "{} {} {:02x} remote={} ts={}",
                c.trace_id(),
                c.span_id(),
                c.flags(),
                c.is_remote(),
                c.state().header()
            )
        },
    )
}

fn extract(spec: &str, headers: &[(&str, &str)]) -> String {
    let extracted = Propagators::from_spec(Some(spec)).extract(|name| {
        headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    });
    render(extracted.context())
}

fn ok(trace: &str, span: &str, flags: &str, state: &str) -> String {
    format!("{trace} {span} {flags} remote=true ts={state}")
}

#[test]
fn traceparent() {
    let full = format!("00-{TRACE}-{SPAN}-01");
    let one = "00000000000000000000000000000001";
    let two = "0000000000000002";
    let good = ok(TRACE, SPAN, "01", "");
    let none = "none".to_owned();
    let cases = [
        ("valid", full.clone(), good.clone()),
        (
            "unknown flags are cleared",
            format!("00-{TRACE}-{SPAN}-ff"),
            good.clone(),
        ),
        (
            "not sampled",
            format!("00-{TRACE}-{SPAN}-00"),
            ok(TRACE, SPAN, "00", ""),
        ),
        ("short ids", "00-1-2-1".to_owned(), ok(one, two, "01", "")),
        (
            "plus signs",
            "+0-+1-+2-+1".to_owned(),
            ok(one, two, "01", ""),
        ),
        ("trailing dash", format!("{full}-"), good.clone()),
        (
            "future version with more",
            format!("01-{TRACE}-{SPAN}-01-extra"),
            good.clone(),
        ),
        ("padded", format!(" {full} "), good.clone()),
        ("version ff", format!("ff-{TRACE}-{SPAN}-01"), none.clone()),
        ("version 0 with more", format!("{full}-extra"), none.clone()),
        ("three parts", format!("00-{TRACE}-{SPAN}"), none.clone()),
        (
            "zero trace",
            format!("00-{}-{SPAN}-01", "0".repeat(32)),
            none.clone(),
        ),
        (
            "zero span",
            format!("00-{TRACE}-{}-01", "0".repeat(16)),
            none.clone(),
        ),
        (
            "upper trace",
            format!("00-{}-{SPAN}-01", TRACE.to_uppercase()),
            none.clone(),
        ),
        (
            "upper span",
            format!("00-{TRACE}-{}-01", SPAN.to_uppercase()),
            none.clone(),
        ),
        ("upper flags", format!("00-{TRACE}-{SPAN}-0A"), none.clone()),
        ("not hex", format!("00-{TRACE}-{SPAN}-zz"), none.clone()),
        (
            "trace too big",
            format!("00-f{TRACE}-{SPAN}-01"),
            none.clone(),
        ),
        ("empty", String::new(), none),
    ];
    for (name, header, want) in cases {
        assert_eq!(
            extract("tracecontext", &[("Traceparent", &header)]),
            want,
            "{name}"
        );
    }
}

#[test]
fn tracestate() {
    let parent = format!("00-{TRACE}-{SPAN}-01");
    let many: Vec<String> = (0..40).map(|i| format!("k{i}=v")).collect();
    let long = "v".repeat(257);
    let cases = [
        ("spaces", "a=1, b=2".to_owned(), "a=1,b=2".to_owned()),
        (
            "empty member and double equals",
            "a=1,,b==2".to_owned(),
            "a=1,b=2".to_owned(),
        ),
        ("no equals", "bad".to_owned(), String::new()),
        ("upper key", "A=1".to_owned(), String::new()),
        ("equals in value", "a=b=c".to_owned(), String::new()),
        ("empty key is taken", "=v".to_owned(), "=v".to_owned()),
        (
            "duplicates stay",
            "a=1,a=2".to_owned(),
            "a=1,a=2".to_owned(),
        ),
        (
            "vendor key",
            "t@vendor=1".to_owned(),
            "t@vendor=1".to_owned(),
        ),
        ("two at signs", "a@b@c=1".to_owned(), String::new()),
        (
            "vendor too long",
            "a@bbbbbbbbbbbbbbb=1".to_owned(),
            String::new(),
        ),
        ("vendor starts wrong", "a@_b=1".to_owned(), String::new()),
        ("key starts wrong", "_a=1".to_owned(), String::new()),
        ("long key", format!("{}=1", "a".repeat(257)), String::new()),
        ("long value", format!("a={long}"), String::new()),
        ("32 members", many.join(","), many[..32].join(",")),
    ];
    for (name, state, want) in cases {
        let got = extract(
            "tracecontext",
            &[("traceparent", &parent), ("tracestate", &state)],
        );
        assert_eq!(got, ok(TRACE, SPAN, "01", &want), "{name}");
    }
}

#[test]
fn b3_single() {
    let base = format!("{TRACE}-{SPAN}");
    let none = "none".to_owned();
    let cases = [
        ("deferred", base.clone(), ok(TRACE, SPAN, "02", "")),
        (
            "64 bit trace",
            format!("a3ce929d0e0e4736-{SPAN}-0"),
            ok("0000000000000000a3ce929d0e0e4736", SPAN, "00", ""),
        ),
        ("sampled", format!("{base}-1"), ok(TRACE, SPAN, "01", "")),
        ("debug", format!("{base}-d"), ok(TRACE, SPAN, "04", "")),
        (
            "false word",
            format!("{base}-false"),
            ok(TRACE, SPAN, "00", ""),
        ),
        ("true word", format!("{base}-true"), none.clone()),
        (
            "parent",
            format!("{base}-1-{SPAN}"),
            ok(TRACE, SPAN, "01", ""),
        ),
        ("bad parent", format!("{base}-1-zz"), none.clone()),
        (
            "trailing dash",
            format!("{base}-1-"),
            ok(TRACE, SPAN, "01", ""),
        ),
        ("five parts", format!("{base}-1-{SPAN}-1"), none.clone()),
        ("sampling only", "1".to_owned(), none.clone()),
        (
            "upper",
            format!("{}-{SPAN}", TRACE.to_uppercase()),
            none.clone(),
        ),
        ("short trace", format!("abc-{SPAN}"), none.clone()),
        ("short span", format!("{TRACE}-abc"), none.clone()),
        ("zero trace", format!("{}-{SPAN}", "0".repeat(16)), none),
    ];
    for (name, header, want) in cases {
        assert_eq!(extract("b3", &[("b3", &header)]), want, "{name}");
    }
}

#[test]
fn b3_multi() {
    let cases: [(&str, &str, &[(&str, &str)], Option<&str>); 9] = [
        ("deferred", "b3multi", &[], Some("02")),
        ("sampled", "b3multi", &[("x-b3-sampled", "1")], Some("01")),
        (
            "true word",
            "b3multi",
            &[("x-b3-sampled", "true")],
            Some("01"),
        ),
        ("d refused", "b3multi", &[("x-b3-sampled", "d")], None),
        ("debug", "b3multi", &[("x-b3-flags", "1")], Some("05")),
        (
            "debug wins",
            "b3multi",
            &[("x-b3-flags", "1"), ("x-b3-sampled", "0")],
            Some("05"),
        ),
        (
            "flags 0 wins",
            "b3multi",
            &[("x-b3-flags", "0"), ("x-b3-sampled", "1")],
            Some("00"),
        ),
        (
            "bad parent ignored",
            "b3multi",
            &[("x-b3-parentspanid", "zz")],
            Some("02"),
        ),
        (
            "the single reader falls back",
            "b3",
            &[("x-b3-sampled", "d")],
            Some("04"),
        ),
    ];
    for (name, spec, extra, flags) in cases {
        let mut headers = vec![("X-B3-TraceId", TRACE), ("x-b3-spanid", SPAN)];
        headers.extend_from_slice(extra);
        let want = flags.map_or_else(|| "none".to_owned(), |f| ok(TRACE, SPAN, f, ""));
        assert_eq!(extract(spec, &headers), want, "{name}");
    }
}

#[test]
fn each_format_and_the_composite() {
    let parent = format!("00-{TRACE}-{SPAN}-01");
    let single = format!("{TRACE}-{SPAN}-0");
    let headers = [("traceparent", parent.as_str()), ("b3", single.as_str())];
    let cases = [
        ("none ignores", "none", "none".to_owned()),
        (
            "the later one wins",
            "tracecontext,b3",
            ok(TRACE, SPAN, "00", ""),
        ),
        (
            "the later one wins, reversed",
            "b3,tracecontext",
            ok(TRACE, SPAN, "01", ""),
        ),
    ];
    for (name, spec, want) in cases {
        assert_eq!(extract(spec, &headers), want, "{name}");
    }
}

fn inject(spec: &str, context: Option<&SpanContext>) -> Vec<(&'static str, String)> {
    let mut out = Propagators::from_spec(Some(spec)).inject(context, &[]);
    out.sort();
    out
}

#[test]
fn injection() {
    let context = |flags| {
        SpanContext::new(
            TraceId::from_hex(TRACE).unwrap_or(TraceId::INVALID),
            SpanId::from([2; 8]),
        )
        .with_flags(flags)
        .with_state(TraceState::parse("a=1"))
    };
    let span = "0202020202020202".to_owned();
    let ids = |extra: &[(&'static str, &str)]| {
        let mut out = vec![
            ("x-b3-spanid", span.clone()),
            ("x-b3-traceid", TRACE.to_owned()),
        ];
        out.extend(extra.iter().map(|(k, v)| (*k, (*v).to_owned())));
        out.sort();
        out
    };
    let with_b3 = |suffix: &str, extra: &[(&'static str, &str)]| {
        let mut out = ids(extra);
        out.insert(0, ("b3", format!("{TRACE}-{span}{suffix}")));
        out
    };
    let cases = [
        (
            "w3c keeps the sampled bit only",
            "tracecontext",
            context(0x05),
            vec![
                ("traceparent", format!("00-{TRACE}-{span}-01")),
                ("tracestate", "a=1".to_owned()),
            ],
        ),
        (
            "b3 also writes the multi headers",
            "b3",
            context(1),
            with_b3("-1", &[("x-b3-sampled", "1")]),
        ),
        (
            "b3 unsampled",
            "b3",
            context(0),
            with_b3("-0", &[("x-b3-sampled", "0")]),
        ),
        (
            "b3 debug",
            "b3",
            context(4),
            with_b3("-d", &[("x-b3-flags", "1")]),
        ),
        ("b3 deferred", "b3", context(2), with_b3("", &[])),
        (
            "b3multi",
            "b3multi",
            context(1),
            ids(&[("x-b3-sampled", "1")]),
        ),
        (
            "b3multi debug",
            "b3multi",
            context(5),
            ids(&[("x-b3-flags", "1")]),
        ),
        ("b3multi deferred", "b3multi", context(2), ids(&[])),
    ];
    for (name, spec, context, want) in cases {
        assert_eq!(inject(spec, Some(&context)), want, "{name}");
    }
    let off = |k: &'static str| (k, "0".to_owned());
    assert_eq!(
        inject("tracecontext", None),
        Vec::new(),
        "w3c without a context"
    );
    assert_eq!(
        inject("b3", None),
        vec![off("b3"), off("x-b3-sampled")],
        "b3 without a context"
    );
    assert_eq!(
        inject("b3multi", None),
        vec![off("x-b3-sampled")],
        "b3multi without a context"
    );
}

#[test]
fn baggage() {
    let entry = Entry::new;
    let cases = [
        (
            "two",
            "a=1,b=2",
            vec![entry("a", "1", ""), entry("b", "2", "")],
        ),
        (
            "escapes and properties",
            "k=v%20w;p=1; q",
            vec![entry("k", "v w", "p=1;q")],
        ),
        ("a second equals is cut", "a=1=2", vec![entry("a", "1", "")]),
        ("no equals skipped", "noeq,x= y ", vec![entry("x", "y", "")]),
        (
            "not utf-8 skipped",
            "%FF=1,z=%2C",
            vec![entry("z", ",", "")],
        ),
        (
            "bad key skipped",
            "a b=1,(=2,=3,ok=4",
            vec![entry("ok", "4", "")],
        ),
        ("the later value wins", "a=1,a=2", vec![entry("a", "2", "")]),
    ];
    let propagators = Propagators::from_spec(None);
    for (name, header, want) in cases {
        let got = propagators.extract(|key| (key == "baggage").then_some(header));
        assert_eq!(got.baggage(), want, "{name}");
    }
    let oversize = format!("a={}", "1".repeat(8192));
    let got = propagators.extract(|key| (key == "baggage").then_some(oversize.as_str()));
    assert_eq!(got.baggage(), [], "oversize header");
    let many: Vec<String> = (0..70).map(|i| format!("k{i}=v")).collect();
    let many = many.join(",");
    let got = propagators.extract(|key| (key == "baggage").then_some(many.as_str()));
    assert_eq!(got.baggage().len(), 64, "64 entries");
    let written = propagators.inject(None, &[entry("k", "v w;,=\"é", "p=1"), entry("b", "2", "")]);
    assert_eq!(
        written,
        vec![("baggage", "k=v%20w%3B%2C%3D%22%C3%A9;p=1,b=2".to_owned())],
        "inject"
    );
}
