//! `/info` `openTelemetry` against what the Go relay answered for the same settings (the original's recorded answers,
//! written out here as values).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use semaffore::describe::describe;
use sr_config::Bootstrap;
use sr_http::otel_info::{OpenTelemetryInfo, SignalInfo};
use sr_otel::Variables;

const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: x}\nflagSets:\n  sources: [{connection: c, prefix: f/}]\n";

/// A credential-looking value, kept base64 as the repository rules ask.
fn token() -> String {
    let bytes = sr_crypto::base64::Encoding::Standard
        .decode("Y29sbGVjdG9yLXRva2Vu")
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn variables(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn signal(endpoint: &str, source: &str) -> SignalInfo {
    SignalInfo::new("otlp", "http/protobuf", source).with_endpoint(endpoint)
}

fn w3c() -> Vec<String> {
    ["baggage", "traceparent", "tracestate"]
        .map(str::to_owned)
        .to_vec()
}

#[test]
fn open_telemetry_is_described_as_semaphore_describes_it() {
    struct Case {
        name: &'static str,
        tracing: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: OpenTelemetryInfo,
    }
    let sampled = |signal: SignalInfo, name: &str, source: &str| {
        signal.with_sampler((name.to_owned(), source.to_owned(), String::new()))
    };
    let cases = [
        Case {
            name: "the file sets endpoint, service and sampler",
            tracing: "tracing: {otlpEndpoint: \"http://127.0.0.1:1/x?token=@TOKEN@\", serviceName: svc, sampler: traceidratio}",
            env: &[("OTEL_TRACES_SAMPLER_ARG", "0.5")],
            want: OpenTelemetryInfo::on(("svc".to_owned(), "bootstrap"), w3c())
                .with_traces(sampled(
                    signal("127.0.0.1:1", "bootstrap"),
                    "traceidratio(0.5)",
                    "bootstrap",
                ))
                .with_metrics(signal("127.0.0.1:1", "bootstrap")),
        },
        Case {
            name: "the environment sets endpoint and service",
            tracing: "tracing: {}",
            env: &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
                ("OTEL_SERVICE_NAME", "envsvc"),
            ],
            want: OpenTelemetryInfo::on(("envsvc".to_owned(), "environment"), w3c())
                .with_traces(sampled(
                    signal("127.0.0.1:1", "environment"),
                    "parentbased_always_on",
                    "default",
                ))
                .with_metrics(signal("127.0.0.1:1", "environment")),
        },
        Case {
            name: "nothing is configured",
            tracing: "tracing: {}",
            env: &[],
            want: OpenTelemetryInfo::off("no endpoint or exporter configured"),
        },
    ];
    for case in cases {
        let yaml = format!(
            "{HEAD}observability:\n  {}\n",
            case.tracing.replace("@TOKEN@", &token())
        );
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let tracing = bootstrap.observability.tracing.as_ref();
        let variables = variables(case.env);
        let on = (
            sr_otel::enabled(tracing, &variables),
            sr_otel::metrics_enabled(tracing, &variables),
        );
        assert_eq!(
            describe(tracing, on, &variables),
            case.want,
            "{}",
            case.name
        );
    }
}

#[test]
fn propagators_follow_otel_propagators() {
    struct Case {
        name: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "the default",
            env: &[],
            want: &["baggage", "traceparent", "tracestate"],
        },
        Case {
            name: "b3",
            env: &[("OTEL_PROPAGATORS", "b3")],
            want: &["b3"],
        },
        Case {
            name: "several",
            env: &[("OTEL_PROPAGATORS", "tracecontext,baggage,b3multi")],
            want: &[
                "baggage",
                "traceparent",
                "tracestate",
                "x-b3-flags",
                "x-b3-sampled",
                "x-b3-spanid",
                "x-b3-traceid",
            ],
        },
        Case {
            name: "none",
            env: &[("OTEL_PROPAGATORS", "none")],
            want: &[],
        },
    ];
    for case in cases {
        let info = describe(None, (true, false), &variables(case.env));
        let want = OpenTelemetryInfo::on(
            ("semaffore".to_owned(), "default"),
            case.want.iter().map(|&s| s.to_owned()).collect(),
        )
        .with_traces(signal("localhost:4318", "default").with_sampler((
            "parentbased_always_on".to_owned(),
            "default".to_owned(),
            String::new(),
        )));
        assert_eq!(info, want, "{}", case.name);
    }
}

#[test]
fn the_sampler_is_the_one_that_runs() {
    struct Case {
        name: &'static str,
        file: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: (&'static str, &'static str, &'static str),
    }
    let cases = [
        Case {
            name: "nothing sets it",
            file: "",
            env: &[],
            want: ("parentbased_always_on", "default", ""),
        },
        Case {
            name: "the file",
            file: ", sampler: always_off",
            env: &[],
            want: ("always_off", "bootstrap", ""),
        },
        Case {
            name: "the environment",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", "always_off")],
            want: ("always_off", "environment", ""),
        },
        Case {
            name: "both, the file wins",
            file: ", sampler: always_on",
            env: &[("OTEL_TRACES_SAMPLER", "always_off")],
            want: ("always_on", "bootstrap", ""),
        },
        Case {
            name: "a ratio from the environment",
            file: "",
            env: &[
                ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "0.3"),
            ],
            want: ("parentbased_traceidratio(0.3)", "environment", ""),
        },
        Case {
            name: "a bad ratio is 1 and says what was written",
            file: "",
            env: &[
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "x"),
            ],
            want: ("traceidratio(1)", "environment", "traceidratio(x)"),
        },
        Case {
            name: "an unknown name is the default and says what was written",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", "bogus")],
            want: ("parentbased_always_on", "environment", "bogus"),
        },
        Case {
            name: "case and spaces are not part of the name",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", " ALWAYS_OFF ")],
            want: ("always_off", "environment", ""),
        },
    ];
    for case in cases {
        let yaml = format!(
            "{HEAD}observability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:1\"{}}}\n",
            case.file
        );
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let info = describe(
            bootstrap.observability.tracing.as_ref(),
            (true, false),
            &variables(case.env),
        );
        let traces = info.traces().expect("traces are on");
        assert_eq!(
            (
                traces.sampler(),
                traces.sampler_source(),
                traces.sampler_configured()
            ),
            case.want,
            "{}",
            case.name
        );
    }
}

#[test]
fn the_endpoint_is_host_and_port_only_for_every_source() {
    struct Case {
        name: &'static str,
        file: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: (&'static str, &'static str),
    }
    let cases = [
        Case {
            name: "the file with a path and a query",
            file: "https://127.0.0.1:1/p/@TOKEN@/v1/traces?key=@TOKEN@",
            env: &[],
            want: ("127.0.0.1:1", "bootstrap"),
        },
        Case {
            name: "the signal variable with user info, a path and a query",
            file: "",
            env: &[(
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://u:@TOKEN@@collector:4318/p/@TOKEN@?key=@TOKEN@#@TOKEN@",
            )],
            want: ("collector:4318", "environment"),
        },
        Case {
            name: "the general variable with a query",
            file: "",
            env: &[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://collector/x?key=@TOKEN@",
            )],
            want: ("collector", "environment"),
        },
        Case {
            name: "the file wins over the variables",
            file: "http://file:1",
            env: &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:2")],
            want: ("file:1", "bootstrap"),
        },
        Case {
            name: "a file endpoint that is not a URL is not used, the variable stands",
            file: "collector:4317",
            env: &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:2")],
            want: ("env:2", "environment"),
        },
        Case {
            name: "a file endpoint that is not a URL is not used, the default stands",
            file: "collector:4317",
            env: &[("OTEL_TRACES_EXPORTER", "otlp")],
            want: ("localhost:4318", "environment"),
        },
    ];
    for case in cases {
        let token = token();
        let endpoint = if case.file.is_empty() {
            String::new()
        } else {
            format!("otlpEndpoint: \"{}\"", case.file.replace("@TOKEN@", &token))
        };
        let yaml = format!("{HEAD}observability:\n  tracing: {{{endpoint}}}\n");
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let pairs: Vec<(&str, String)> = case
            .env
            .iter()
            .map(|(k, v)| (*k, v.replace("@TOKEN@", &token)))
            .collect();
        let variables = Variables::read(|name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.clone())
        });
        let info = describe(
            bootstrap.observability.tracing.as_ref(),
            (true, true),
            &variables,
        );
        let text = format!("{info:?}");
        assert!(!text.contains(&token), "{}: the token is shown", case.name);
        let traces = info.traces().expect("traces are on");
        assert_eq!(
            (traces.endpoint(), traces.source()),
            case.want,
            "{}",
            case.name
        );
    }
}

#[test]
fn the_exporter_is_the_one_that_runs() {
    struct Case {
        name: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: (&'static str, &'static str, &'static str, &'static str),
    }
    let cases = [
        Case {
            name: "console is not an exporter of this relay",
            env: &[("OTEL_TRACES_EXPORTER", "console")],
            want: ("otlp", "http/protobuf", "localhost:4318", "environment"),
        },
        Case {
            name: "grpc is not spoken, the HTTP exporter runs",
            env: &[
                ("OTEL_TRACES_EXPORTER", "otlp"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ],
            want: ("otlp", "http/protobuf", "localhost:4318", "environment"),
        },
    ];
    for case in cases {
        let bootstrap = Bootstrap::from_yaml(HEAD).unwrap();
        let variables = variables(case.env);
        let tracing = bootstrap.observability.tracing.as_ref();
        let on = sr_otel::enabled(tracing, &variables);
        let info = describe(tracing, (on, false), &variables);
        let traces = info.traces().expect("traces are on");
        assert_eq!(
            (
                traces.exporter(),
                traces.protocol(),
                traces.endpoint(),
                traces.source()
            ),
            case.want,
            "{}",
            case.name
        );
    }
}
