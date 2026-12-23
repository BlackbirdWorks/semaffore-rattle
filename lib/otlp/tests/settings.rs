//! Rows of semaffore's `signal_url.rs`, `exporter_settings.rs`, `variables_debug.rs`, `resource.rs` and
//! `fuzz_parsers.rs`, and the sampler rules.
#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::type_complexity
)]

use std::time::Duration;

use sr_otlp::common::Value;
use sr_otlp::env::{self, Signal, Variables};
use sr_otlp::resource::{self, Detected};
use sr_otlp::sampler::SamplerChoice;

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn owned(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn signal_urls() {
    let cases = [
        (
            "host only",
            "http://collector:4318",
            "http://collector:4318/v1/traces",
        ),
        (
            "trailing slash",
            "http://collector/base/p/",
            "http://collector/base/p/v1/traces",
        ),
        (
            "query",
            "http://collector/base/p?token=zz",
            "http://collector/base/p/v1/traces",
        ),
        (
            "query and fragment",
            "http://collector/base?a=b#frag",
            "http://collector/base/v1/traces",
        ),
    ];
    for (name, base, want) in cases {
        assert_eq!(env::signal_url(base, "v1/traces"), want, "{name}");
    }
}

#[test]
fn signal_endpoints() {
    let general = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://general");
    let own = |url| ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", url);
    let cases = [
        ("nothing", None, vec![], None),
        (
            "the file wins",
            Some("http://file/"),
            vec![general],
            Some("http://file/v1/traces"),
        ),
        (
            "a file without a scheme is not used",
            Some("host:4318"),
            vec![general],
            Some("http://general/v1/traces"),
        ),
        (
            "own as it is",
            None,
            vec![own("http://own/p?q"), general],
            Some("http://own/p"),
        ),
        (
            "own without a path",
            None,
            vec![own("http://own")],
            Some("http://own/"),
        ),
        (
            "own without a scheme",
            None,
            vec![own("own:1"), general],
            Some("http://general/v1/traces"),
        ),
        (
            "general without a scheme",
            None,
            vec![("OTEL_EXPORTER_OTLP_ENDPOINT", "x:1")],
            None,
        ),
    ];
    for (name, file, pairs, want) in cases {
        let got = env::signal_endpoint(file, Signal::Traces, &vars(&pairs));
        assert_eq!(got.as_deref(), want, "{name}");
    }
}

#[test]
fn signal_enabled() {
    let cases: [(&str, Option<&str>, &[(&str, &str)], bool); 7] = [
        ("nothing", None, &[], false),
        ("file endpoint", Some("http://c"), &[], true),
        ("empty file endpoint", Some(""), &[], false),
        (
            "exporter named",
            None,
            &[("OTEL_TRACES_EXPORTER", "otlp")],
            true,
        ),
        (
            "exporter none",
            Some("http://c"),
            &[("OTEL_TRACES_EXPORTER", "none")],
            false,
        ),
        (
            "disabled",
            Some("http://c"),
            &[("OTEL_SDK_DISABLED", "TRUE")],
            false,
        ),
        (
            "the other signal's endpoint",
            None,
            &[("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://c")],
            false,
        ),
    ];
    for (name, file, pairs, want) in cases {
        assert_eq!(
            env::signal_enabled(file, Signal::Traces, &vars(pairs)),
            want,
            "{name}"
        );
    }
}

#[test]
fn export_timeouts() {
    let ms = Duration::from_millis;
    let ten = Duration::from_secs(10);
    let cases = [
        ("unset", None, None, None, ten, ten),
        ("general", Some("2500"), None, None, ms(2500), ms(2500)),
        (
            "signal wins",
            Some("5000"),
            Some("150"),
            Some("400"),
            ms(150),
            ms(400),
        ),
        (
            "invalid signal",
            Some("3000"),
            Some("not-a-number"),
            Some("2s"),
            ms(3000),
            ms(3000),
        ),
        (
            "zero signal",
            Some("1800"),
            Some("0"),
            Some("0"),
            ms(1800),
            ms(1800),
        ),
    ];
    for (name, general, traces, metrics, want_traces, want_metrics) in cases {
        let pairs: Vec<(&str, &str)> = [
            ("OTEL_EXPORTER_OTLP_TIMEOUT", general),
            ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", traces),
            ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", metrics),
        ]
        .into_iter()
        .filter_map(|(k, v)| v.map(|v| (k, v)))
        .collect();
        let variables = vars(&pairs);
        assert_eq!(
            env::timeout(Signal::Traces, &variables),
            want_traces,
            "{name}"
        );
        assert_eq!(
            env::timeout(Signal::Metrics, &variables),
            want_metrics,
            "{name}"
        );
    }
}

#[test]
fn header_lists() {
    // name, raw, as `parse_headers` reads it, as it goes on the wire (the SDK decodes the variable again)
    let cases: [(&str, &str, &[(&str, &str)], &[(&str, &str)]); 5] = [
        (
            "malformed skipped",
            " , =val, noequals, k = v ",
            &[("k", "v")],
            &[("k", "v")],
        ),
        (
            "last wins",
            "x-team=first, x-team=second",
            &[("x-team", "second")],
            &[("x-team", "second")],
        ),
        (
            "escapes",
            "x-note=héllo%20wörld",
            &[("x-note", "héllo%20wörld")],
            &[("x-note", "héllo wörld")],
        ),
        (
            "bad escapes stay",
            "a=%,b=%2,c=%ZZ",
            &[("a", "%"), ("b", "%2"), ("c", "%ZZ")],
            &[("a", "%"), ("b", "%2"), ("c", "%ZZ")],
        ),
        ("empty value", "k=", &[("k", "")], &[("k", "")]),
    ];
    for (name, raw, parsed, wire) in cases {
        let got: Vec<(String, String)> = env::parse_headers(raw).into_iter().collect();
        assert_eq!(got, owned(parsed), "{name}");
        let variables = vars(&[("OTEL_EXPORTER_OTLP_HEADERS", raw)]);
        let got: Vec<(String, String)> = env::export_headers(Signal::Traces, &variables)
            .iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        if raw.is_empty() {
            continue;
        }
        assert_eq!(got, owned(wire), "{name}: wire");
    }
}

#[test]
fn signal_headers_win_and_debug_hides_values() {
    let variables = vars(&[
        ("OTEL_EXPORTER_OTLP_HEADERS", "x-team=marker-general"),
        (
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
            "x-trace-key=marker-signal",
        ),
    ]);
    let headers = env::export_headers(Signal::Traces, &variables);
    assert_eq!(headers.names(), ["x-trace-key"], "signal wins");
    assert_eq!(
        env::export_headers(Signal::Metrics, &variables).names(),
        ["x-team"],
        "general"
    );
    assert_eq!(
        format!("{headers:?}"),
        r#"{"x-trace-key"}"#,
        "headers debug"
    );
    assert_eq!(
        format!("{variables:?}"),
        r#"{"OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_HEADERS"}"#,
        "variables debug"
    );
    assert_eq!(format!("{:?}", Variables::default()), "{}", "nothing set");
    assert_eq!(
        vars(&[("OTEL_SERVICE_NAME", "")]).get("OTEL_SERVICE_NAME"),
        None,
        "empty is unset"
    );
    assert_eq!(
        vars(&[("HOME", "x")]).get("HOME"),
        None,
        "only the listed names"
    );
}

#[test]
fn resource_attributes() {
    let cases: [(&str, &str, &[(&str, &str)]); 5] = [
        ("empty", "", &[]),
        (
            "decoded and trimmed",
            "team=core%20api, region = eu , empty_key",
            &[("team", "core api"), ("region", "eu")],
        ),
        ("missing key", "=val,env=prod", &[("env", "prod")]),
        (
            "bad escapes",
            "a=%, b=%2, c=%ZZ, d=ok%2Fpath",
            &[("a", "%"), ("b", "%2"), ("c", "%ZZ"), ("d", "ok/path")],
        ),
        (
            "duplicates stay",
            "env=dev, env=prod, label=café",
            &[("env", "dev"), ("env", "prod"), ("label", "café")],
        ),
    ];
    for (name, raw, want) in cases {
        assert_eq!(resource::parse_attributes(raw), owned(want), "{name}");
    }
}

fn detected() -> Detected {
    Detected::new("linux", "x86_64").with_host(Some("id".to_owned()), Some("box".to_owned()))
}

fn attribute(resource: &sr_otlp::common::Resource, key: &str) -> Option<Value> {
    resource
        .attributes()
        .iter()
        .find(|pair| pair.key() == key)
        .map(|pair| pair.value().clone())
}

#[test]
fn resource_precedence() {
    let cases: [(&str, Option<&str>, &[(&str, &str)], &str); 5] = [
        ("defaults", None, &[], "semaffore"),
        (
            "attributes",
            None,
            &[("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attrs")],
            "from-attrs",
        ),
        (
            "empty name ignored",
            None,
            &[("OTEL_RESOURCE_ATTRIBUTES", "service.name=")],
            "semaffore",
        ),
        (
            "service variable",
            None,
            &[
                ("OTEL_RESOURCE_ATTRIBUTES", "service.name=a"),
                ("OTEL_SERVICE_NAME", "var"),
            ],
            "var",
        ),
        (
            "the file",
            Some("boot"),
            &[("OTEL_SERVICE_NAME", "var")],
            "boot",
        ),
    ];
    for (name, service, pairs, want) in cases {
        let built = resource::build(service, "9.8.7", &vars(pairs), &detected());
        assert_eq!(
            attribute(&built, "service.name"),
            Some(Value::String(want.to_owned())),
            "{name}"
        );
        assert_eq!(
            attribute(&built, "service.version"),
            Some(Value::String("9.8.7".to_owned())),
            "{name}"
        );
    }
}

#[test]
fn resource_detected_keys() {
    let all = detected()
        .with_container(Some("c".to_owned()))
        .with_process(42, "rattle")
        .with_executable("/usr/bin/relay")
        .with_sdk("opentelemetry", "rattle", "0.1.0");
    let built = resource::build(None, "1", &Variables::default(), &all);
    let keys: Vec<&str> = built
        .attributes()
        .iter()
        .map(sr_otlp::common::KeyValue::key)
        .collect();
    assert_eq!(
        keys,
        [
            "telemetry.sdk.name",
            "telemetry.sdk.language",
            "telemetry.sdk.version",
            "os.type",
            "host.id",
            "host.arch",
            "host.name",
            "container.id",
            "process.pid",
            "process.runtime.name",
            "process.executable.name",
            "process.executable.path",
            "service.name",
            "service.version"
        ]
    );
    assert_eq!(
        attribute(&built, "process.executable.name"),
        Some(Value::String("relay".to_owned())),
        "name"
    );
}

#[test]
fn container_ids() {
    let id = "0123456789abcdef".repeat(4);
    let cases = [
        ("docker path", format!("1:name=systemd:/docker/{id}"), true),
        (
            "scope unit",
            format!("0::/system.slice/docker-{id}.scope"),
            true,
        ),
        ("containerd", format!("1:cpu:/x/cri-containerd:{id}"), true),
        ("too short", "1:cpu:/docker/abc".to_owned(), false),
        ("no slash", id.clone(), false),
    ];
    for (name, line, found) in cases {
        assert_eq!(
            resource::container_id_from_cgroup(&line),
            found.then_some(id.as_str()),
            "{name}"
        );
    }
    let mount = |point: &str| {
        format!("1 2 0:1 /var/lib/docker/containers/{id}/hostname {point} rw - ext4 /dev/x rw")
    };
    assert_eq!(
        resource::container_id_from_mountinfo(&mount("/etc/hostname")),
        Some(id.as_str()),
        "mountinfo"
    );
    assert_eq!(
        resource::container_id_from_mountinfo(&mount("/etc/hosts")),
        None,
        "other mount"
    );
}

#[test]
fn sampler_choice() {
    let cases: [(
        &str,
        Option<&str>,
        Option<&str>,
        Option<&str>,
        Option<(&str, &str, Option<&str>)>,
    ); 9] = [
        ("unset", None, None, None, None),
        ("empty variable", None, Some(""), None, None),
        (
            "file wins",
            Some("always_off"),
            Some("always_on"),
            None,
            Some(("always_off", "bootstrap", None)),
        ),
        (
            "case and space",
            None,
            Some(" Always_On "),
            None,
            Some(("always_on", "environment", None)),
        ),
        (
            "unknown",
            None,
            Some("jaeger"),
            None,
            Some(("parentbased_always_on", "environment", Some("jaeger"))),
        ),
        (
            "ratio",
            None,
            Some("traceidratio"),
            Some(" 0.3 "),
            Some(("traceidratio(0.3)", "environment", None)),
        ),
        (
            "no argument",
            None,
            Some("parentbased_traceidratio"),
            None,
            Some(("parentbased_traceidratio(1)", "environment", None)),
        ),
        (
            "bad argument",
            None,
            Some("traceidratio"),
            Some("2"),
            Some(("traceidratio(1)", "environment", Some("traceidratio(2)"))),
        ),
        (
            "tiny",
            None,
            Some("traceidratio"),
            Some("0.000001"),
            Some(("traceidratio(1e-06)", "environment", None)),
        ),
    ];
    for (name, file, variable, argument, want) in cases {
        let got = SamplerChoice::resolve(file, variable, argument);
        let got = got.as_ref().map(|c| (c.name(), c.source(), c.configured()));
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn sampling_decisions() {
    let id = |low: u64| {
        let mut bytes = [0xff; 16];
        bytes[8..].copy_from_slice(&low.to_be_bytes());
        sr_otlp::span::TraceId::from(bytes)
    };
    // the bound of one half is 2^62, compared with the low eight bytes shifted right by one
    let below = id((1 << 63) - 1);
    let above = id(1 << 63);
    let cases = [
        ("always on", "always_on", "", Some(false), above, true),
        ("always off", "always_off", "", Some(true), below, false),
        ("half below", "traceidratio", "0.5", None, below, true),
        (
            "half at the bound",
            "traceidratio",
            "0.5",
            None,
            above,
            false,
        ),
        (
            "ratio ignores the parent",
            "traceidratio",
            "0",
            Some(true),
            id(0),
            false,
        ),
        (
            "one takes all",
            "traceidratio",
            "1",
            None,
            id(u64::MAX),
            true,
        ),
        (
            "parent sampled",
            "parentbased_always_off",
            "",
            Some(true),
            above,
            true,
        ),
        (
            "parent not sampled",
            "parentbased_always_on",
            "",
            Some(false),
            below,
            false,
        ),
        ("root on", "parentbased_always_on", "", None, above, true),
        ("root off", "parentbased_always_off", "", None, below, false),
        (
            "root ratio",
            "parentbased_traceidratio",
            "0.5",
            None,
            above,
            false,
        ),
    ];
    for (name, sampler, argument, parent, trace, want) in cases {
        let choice =
            SamplerChoice::resolve(None, Some(sampler), Some(argument)).unwrap_or_default();
        assert_eq!(choice.samples(parent, trace), want, "{name}");
    }
    assert!(
        SamplerChoice::default().samples(None, below),
        "the default samples a root"
    );
    assert!(
        !SamplerChoice::default().samples(Some(false), below),
        "the default follows the parent"
    );
}
