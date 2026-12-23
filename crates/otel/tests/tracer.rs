//! The spans of the tracer: names, attributes, parents and roots, limits, status, the sampler and the settings.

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

use run::{run, settings};
use sr_config::{Bootstrap, Sampler, Tracing};
use sr_core::trace::{
    Attr, Component, ServerStart, SpanEnd, SpanKind as PortKind, SpanLink, Tracer,
};
use sr_otel::{
    enabled, sampler, signal_on, Env, InMemorySpanExporter, OtelTracer, SdkSettings, Settings,
    SpanData, Variables,
};
use sr_otlp::common::Value;
use sr_otlp::span::TraceId;
use sr_otlp::trace::{SpanKind, Status};
use sr_otlp::tracestate::TraceState;
use support::{text, vars};

const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";
const REMOTE: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

fn tracer(env: &Env, config: &Settings) -> (OtelTracer, Arc<InMemorySpanExporter>) {
    let spans = Arc::new(InMemorySpanExporter::default());
    (
        OtelTracer::with_simple_exporter(config, env, spans.clone()),
        spans,
    )
}

fn plain() -> Settings {
    settings(None, Variables::default())
}

fn request<'a>(method: &'a str, route: Option<&'a str>) -> ServerStart<'a> {
    ServerStart {
        method,
        route,
        path: "/ofrep/v1/evaluate/flags/k",
        host: "relay:8080",
        peer: Some("10.1.2.3:555".parse().unwrap()),
        client: None,
        user_agent: Some("probe/1"),
        http_version: "1.1",
        traceparent: None,
        tracestate: None,
    }
}

fn attributes(span: &SpanData) -> Vec<String> {
    span.attributes
        .iter()
        .map(|kv| format!("{}={}", kv.key(), text(kv.value())))
        .collect()
}

#[test]
fn server_spans_are_named_and_described_as_the_go_middleware_does() {
    struct Case {
        name: &'static str,
        start: ServerStart<'static>,
        span: &'static str,
        attributes: Vec<&'static str>,
    }
    let base = || request("get", Some("/r"));
    let common = |extra: &[&'static str]| extra.to_vec();
    let cases = [
        Case {
            name: "a standard method and a route",
            start: base(),
            span: "GET /r",
            attributes: common(&[
                "server.address=relay",
                "url.scheme=http",
                "server.port=Int(8080)",
                "http.request.method=GET",
                "http.request.method_original=get",
                "network.peer.address=10.1.2.3",
                "network.peer.port=Int(555)",
                "user_agent.original=probe/1",
                "client.address=10.1.2.3",
                "url.path=/ofrep/v1/evaluate/flags/k",
                "network.protocol.version=1.1",
                "http.route=/r",
                "semaphore.work=request",
            ]),
        },
        Case {
            name: "an unknown method, no route, port 80, a forwarded client",
            start: ServerStart {
                method: "PROBE",
                route: None,
                path: "",
                host: "relay:80",
                peer: None,
                client: Some("192.0.2.9"),
                user_agent: Some(""),
                ..base()
            },
            span: "HTTP",
            attributes: common(&[
                "server.address=relay",
                "url.scheme=http",
                "http.request.method=_OTHER",
                "http.request.method_original=PROBE",
                "client.address=192.0.2.9",
                "network.protocol.version=1.1",
                "semaphore.work=request",
            ]),
        },
    ];
    for case in cases {
        run(|env, _log| async move {
            let (tracer, spans) = tracer(&env, &plain());
            tracer.server(&case.start).finish(SpanEnd::default());
            let got = &spans.finished_spans()[0];
            assert_eq!(got.name, case.span, "{}", case.name);
            assert_eq!(got.kind, SpanKind::Server, "{}", case.name);
            assert_eq!(got.scope, SERVER_SCOPE, "{}", case.name);
            assert_eq!(attributes(got), case.attributes, "{}", case.name);
            assert!(got.end >= got.start && got.start > 0, "{}", case.name);
        });
    }
}

#[test]
fn hosts_split_into_address_and_port() {
    let rows = [
        ("[::1]:9", "::1", Some("Int(9)")),
        ("[::1]", "::1", None),
        ("[::1", "[::1", None),
        ("::1", "::1", None),
        ("relay", "relay", None),
        ("relay:http", "relay:http", None),
    ];
    run(|env, _log| async move {
        for (host, address, port) in rows {
            let (tracer, spans) = tracer(&env, &plain());
            let start = ServerStart {
                host,
                ..request("GET", None)
            };
            tracer.server(&start).finish(SpanEnd::default());
            let got = attributes(&spans.finished_spans()[0]);
            assert_eq!(got[0], format!("server.address={address}"), "{host}");
            let got_port = got.iter().find_map(|a| a.strip_prefix("server.port="));
            assert_eq!(got_port, port, "{host}");
            assert_eq!(spans.finished_spans()[0].name, "GET", "{host}");
        }
        let (tracer, spans) = tracer(&env, &plain());
        tracer
            .server(&request("PROBE", Some("/r")))
            .finish(SpanEnd::default());
        assert_eq!(spans.finished_spans()[0].name, "HTTP /r");
    });
}

#[test]
fn an_end_tells_sizes_status_and_failure() {
    struct Case {
        name: &'static str,
        end: SpanEnd,
        added: Vec<&'static str>,
        status: Status,
    }
    let end = |status, failed| SpanEnd {
        status,
        failed,
        ..SpanEnd::default()
    };
    let error = |t: &str| Status::Error(t.to_owned());
    let case = |name, end, added, status| Case {
        name,
        end,
        added,
        status,
    };
    let code = "http.response.status_code=";
    let cases = [
        case("nothing", SpanEnd::default(), vec![], Status::default()),
        case("200", end(Some(200), false), vec!["200"], Status::default()),
        case(
            "404 is no error",
            end(Some(404), true),
            vec!["404"],
            Status::default(),
        ),
        case("500", end(Some(500), false), vec!["500"], error("")),
        case("599", end(Some(599), false), vec!["599"], error("")),
        case(
            "600 is invalid",
            end(Some(600), false),
            vec!["600"],
            error("Invalid HTTP status code 600"),
        ),
        case(
            "99 is invalid",
            end(Some(99), false),
            vec!["99"],
            error("Invalid HTTP status code 99"),
        ),
        case(
            "failed without a status",
            end(None, true),
            vec![],
            error(""),
        ),
    ];
    for case in cases {
        run(|env, _log| async move {
            let (tracer, spans) = tracer(&env, &plain());
            let mut span = tracer.background(Component::Exporter, "flush");
            span.finish(case.end);
            span.finish(SpanEnd::default());
            drop(span);
            let got = spans.finished_spans();
            assert_eq!(got.len(), 1, "{}", case.name);
            let added: Vec<String> = attributes(&got[0])
                .into_iter()
                .skip(2)
                .map(|a| a.replace(code, "").replace("Int(", "").replace(')', ""))
                .collect();
            assert_eq!(added, case.added, "{}", case.name);
            assert_eq!(got[0].status, case.status, "{}", case.name);
        });
    }
    run(|env, _log| async move {
        let (tracer, spans) = tracer(&env, &plain());
        tracer.server(&request("GET", None)).finish(SpanEnd {
            request_body: 3,
            response_body: u64::MAX,
            ..SpanEnd::default()
        });
        let got = attributes(&spans.finished_spans()[0]);
        assert_eq!(
            got[got.len() - 2..],
            [
                "http.request.body.size=Int(3)".to_owned(),
                format!("http.response.body.size=Int({})", i64::MAX),
            ]
        );
    });
}

#[test]
fn a_status_is_never_lowered_and_values_keep_their_types() {
    run(|env, _log| async move {
        let (tracer, spans) = tracer(&env, &plain());
        let mut span = tracer.background(Component::Segments, "read");
        assert!(span.is_recording());
        span.fail("first");
        span.ok();
        span.fail("later");
        span.set("s", Attr::Str("v".to_owned()));
        span.set("i", Attr::Int(4));
        span.set("b", Attr::Bool(true));
        span.set("l", Attr::Strs(vec!["a".to_owned()]));
        span.set_named("f", Attr::Float(2.5_f64.to_bits()));
        span.record_exception("kind", "why");
        span.finish(SpanEnd::default());
        assert!(!span.is_recording());
        span.fail("after the end");
        let got = &spans.finished_spans()[0];
        assert_eq!(got.status, Status::Ok);
        let values: Vec<&Value> = got.attributes.iter().skip(2).map(|kv| kv.value()).collect();
        assert_eq!(
            values,
            [
                &Value::String("v".to_owned()),
                &Value::Int(4),
                &Value::Bool(true),
                &Value::Array(vec![Value::String("a".to_owned())]),
                &Value::Double(2.5),
            ]
        );
        assert_eq!(got.events.len(), 1);
        assert_eq!(got.events[0].name, "exception");
        let event: Vec<String> = got.events[0]
            .attributes
            .iter()
            .map(|kv| format!("{}={}", kv.key(), text(kv.value())))
            .collect();
        assert_eq!(event, ["exception.type=kind", "exception.message=why"]);
    });
}

#[test]
fn attributes_events_and_links_stop_at_128_and_are_counted() {
    struct Case {
        name: &'static str,
        limit: Option<&'static str>,
        kept: usize,
    }
    let cases = [
        Case {
            name: "the default",
            limit: None,
            kept: 128,
        },
        Case {
            name: "from the variables",
            limit: Some("3"),
            kept: 3,
        },
    ];
    for case in cases {
        run(|env, _log| async move {
            let mut config = plain();
            config.sdk = SdkSettings::read(|name| {
                name.ends_with("_COUNT_LIMIT")
                    .then(|| case.limit.map(str::to_owned))
                    .flatten()
            });
            let (tracer, spans) = tracer(&env, &config);
            let link = SpanLink::new([1; 16], [2; 8], 1).unwrap();
            let links = vec![link; 130];
            let mut span = tracer.background_linked(Component::ConfigSync, "check", &links);
            for _ in 0..130 {
                span.set("k", Attr::Int(1));
                span.record_exception("t", "m");
            }
            span.finish(SpanEnd::default());
            let got = &spans.finished_spans()[0];
            let over = |n: usize| u32::try_from(n - case.kept).unwrap();
            assert_eq!(got.attributes.len(), case.kept, "{}", case.name);
            assert_eq!(got.events.len(), case.kept, "{}", case.name);
            assert_eq!(got.links.len(), case.kept, "{}", case.name);
            // two attributes are there at the start
            assert_eq!(
                got.dropped,
                (over(132), over(130), over(130)),
                "{}",
                case.name
            );
        });
    }
}

#[test]
fn children_hang_below_their_parent_and_background_work_and_dials_are_roots() {
    run(|env, _log| async move {
        let (tracer, spans) = tracer(&env, &plain());
        let server = tracer.server(&request("GET", None));
        let trace = server.trace();
        assert_eq!(trace.link(), server.link());
        let child = trace.child("flagEvaluation", PortKind::Internal);
        let send = child.trace().child("MGET", PortKind::Client);
        drop(tracer.dial("valkey.dial").unwrap());
        drop(tracer.background(Component::FlagSource, "poll"));
        let pass_link = server.link().unwrap();
        drop(tracer.background_linked(Component::FlagSource, "poll", &[pass_link]));
        drop(send);
        drop(child);
        drop(server);
        let got = spans.finished_spans();
        let names: Vec<&str> = got.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "valkey.dial",
                "flagsource poll",
                "flagsource poll",
                "MGET",
                "flagEvaluation",
                "GET"
            ]
        );
        let (dial, poll, linked) = (&got[0], &got[1], &got[2]);
        let (send, child, server) = (&got[3], &got[4], &got[5]);
        for root in [dial, poll, linked, server] {
            assert_eq!(root.parent, None, "{}", root.name);
        }
        assert_eq!(dial.kind, SpanKind::Client);
        assert!(dial.attributes.is_empty());
        assert_eq!(
            attributes(poll),
            [
                "semaphore.work=background",
                "semaphore.component=flagsource"
            ]
        );
        assert_eq!(child.parent, Some((server.context.span_id(), false)));
        assert_eq!(send.parent, Some((child.context.span_id(), false)));
        assert_eq!(
            (child.kind, send.kind),
            (SpanKind::Internal, SpanKind::Client)
        );
        assert_eq!((child.scope, send.scope), ("semaphore", "semaphore"));
        for below in [child, send] {
            assert_eq!(below.context.trace_id(), server.context.trace_id());
        }
        assert_ne!(poll.context.trace_id(), server.context.trace_id());
        assert_ne!(dial.context.trace_id(), server.context.trace_id());
        assert_eq!(linked.links[0].span_id(), server.context.span_id());
        assert_eq!(linked.links[0].trace_id(), server.context.trace_id());
    });
}

#[test]
fn a_remote_caller_is_the_parent_only_when_trusted() {
    for trusted in [false, true] {
        run(|env, _log| async move {
            let mut config = plain();
            config.trusted_caller = trusted;
            let (tracer, spans) = tracer(&env, &config);
            assert_eq!(tracer.trusted_caller(), trusted);
            let start = ServerStart {
                traceparent: Some(REMOTE),
                tracestate: Some("a=b"),
                ..request("GET", None)
            };
            tracer.server(&start).finish(SpanEnd::default());
            let got = &spans.finished_spans()[0];
            let remote = "b7ad6b7169203331";
            let hex = |bytes: [u8; 8]| format!("{:016x}", u64::from_be_bytes(bytes));
            let parent = got.parent.map(|(id, far)| (hex(id.bytes()), far));
            let links: Vec<String> = got.links.iter().map(|l| hex(l.span_id().bytes())).collect();
            if trusted {
                assert_eq!(parent, Some((remote.to_owned(), true)));
                assert!(links.is_empty());
                assert_ne!(got.context.state(), &TraceState::default());
            } else {
                assert_eq!(parent, None);
                assert_eq!(links, [remote]);
            }
        });
    }
}

#[test]
fn skipped_paths_are_exact_or_prefixes() {
    run(|env, _log| async move {
        let mut config = plain();
        config.skip_paths = vec!["/health".to_owned(), "/internal/*".to_owned()];
        let (tracer, _spans) = tracer(&env, &config);
        for (path, skipped) in [
            ("/health", true),
            ("/healthz", false),
            ("/internal/", true),
            ("/internal/a/b", true),
            ("/internal", false),
        ] {
            assert_eq!(tracer.skips(path), skipped, "{path}");
        }
        assert_eq!(
            tracer.propagator_fields(),
            ["baggage", "traceparent", "tracestate"]
        );
        assert!(format!("{tracer:?}").contains("/health"));
    });
}

#[test]
fn a_sampler_that_is_off_records_nothing_but_keeps_the_ids() {
    run(|env, _log| async move {
        let mut config = plain();
        config.sampler = Some(Sampler::AlwaysOff);
        let (tracer, spans) = tracer(&env, &config);
        let mut span = tracer.background(Component::FlagSource, "poll");
        assert!(!span.is_recording());
        span.set("k", Attr::Int(1));
        let link = span.link().unwrap();
        assert_eq!(link.trace_flags(), 0);
        let child = span.trace().child("c", PortKind::Internal);
        drop(child);
        drop(span);
        assert!(spans.finished_spans().is_empty());
    });
}

#[test]
fn a_span_that_ends_after_the_shutdown_is_not_kept() {
    run(|env, _log| async move {
        let (tracer, spans) = tracer(&env, &plain());
        let span = tracer.background(Component::FlagSource, "poll");
        assert_eq!(tracer.shutdown(Duration::from_secs(1)).await, Ok(()));
        drop(span);
        assert!(spans.finished_spans().is_empty());
        assert_eq!(tracer.dropped_spans(), 0);
    });
}

/// The decisions of the original's `TraceIdRatioBased` for these ids.
#[test]
fn the_sampler_decides_fixed_ids_as_the_sdk_does() {
    let ids: [u128; 8] = [
        1,
        0x7fff_ffff_ffff_fffe,
        0x7fff_ffff_ffff_ffff,
        0x8000_0000_0000_0000,
        0xffff_ffff_ffff_ffff,
        0x4000_0000_0000_0000_3fff_ffff_ffff_ffff,
        0xffff_ffff_ffff_ffff_0000_0000_0000_0001,
        0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
    ];
    let rows = [
        ("0", "00000000"),
        ("0.25", "10000111"),
        ("0.5", "11100111"),
        ("1", "11111111"),
        ("2", "11111111"),
        ("-1", "00000000"),
    ];
    let decide = |choice: &sr_otlp::sampler::SamplerChoice, parent| -> String {
        ids.iter()
            .map(|id| {
                if choice.samples(parent, TraceId::from(id.to_be_bytes())) {
                    '1'
                } else {
                    '0'
                }
            })
            .collect()
    };
    for (ratio, want) in rows {
        let choice = sampler::resolve(Some(Sampler::Traceidratio), None, Some(ratio)).unwrap();
        // a negative ratio is refused by the reader of the argument, as the original refuses it
        if ratio != "-1" && ratio != "2" {
            assert_eq!(decide(&choice, None), want, "{ratio}");
            assert_eq!(decide(&choice, Some(true)), want, "{ratio}: no parent rule");
        }
        let based = sampler::resolve(None, Some("parentbased_traceidratio"), Some(ratio)).unwrap();
        assert_eq!(decide(&based, Some(true)), "11111111", "{ratio}");
        assert_eq!(decide(&based, Some(false)), "00000000", "{ratio}");
    }
}

#[test]
fn every_sampler_of_the_file_and_the_variable_resolves() {
    let rows = [
        (Sampler::AlwaysOn, "always_on", "1"),
        (Sampler::AlwaysOff, "always_off", "0"),
        (Sampler::Traceidratio, "traceidratio", "1"),
        (Sampler::ParentbasedAlwaysOn, "parentbased_always_on", "1"),
        (Sampler::ParentbasedAlwaysOff, "parentbased_always_off", "0"),
        (
            Sampler::ParentbasedTraceidratio,
            "parentbased_traceidratio",
            "1",
        ),
    ];
    let id = TraceId::from([9; 16]);
    for (kind, name, want) in rows {
        for choice in [
            sampler::resolve(Some(kind), Some("always_off"), None),
            sampler::resolve(None, Some(name), None),
        ] {
            let choice = choice.unwrap();
            assert!(choice.name().starts_with(name), "{name}: {}", choice.name());
            let got = if choice.samples(None, id) { "1" } else { "0" };
            assert_eq!(got, want, "{name}");
        }
    }
    assert!(sampler::resolve(None, None, None).is_none());
}

fn tracing(block: &str) -> Tracing {
    let yaml = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: /x}}\nflagSets:\n  sources: [{{connection: c, prefix: f/}}]\nobservability:\n  tracing: {block}\n"
    );
    Bootstrap::from_yaml(&yaml)
        .unwrap()
        .observability
        .tracing
        .unwrap()
}

#[test]
fn settings_come_from_the_tracing_block() {
    let block = tracing(
        "{otlpEndpoint: \"http://c\", sampler: always_off, skipPaths: [/a], trustedCaller: true}",
    );
    let got = Settings::from_bootstrap(Some(&block), "v1", Variables::default());
    assert_eq!(got.endpoint.as_deref(), Some("http://c"));
    assert_eq!(got.service_name, None);
    assert_eq!(got.sampler, Some(Sampler::AlwaysOff));
    assert_eq!(got.skip_paths, ["/a"]);
    assert!(got.trusted_caller);
    assert_eq!(got.version, "v1");
    let none = Settings::from_bootstrap(None, "v1", Variables::default());
    assert_eq!(
        (none.endpoint, none.sampler, none.trusted_caller),
        (None, None, false)
    );
    assert!(none.skip_paths.is_empty());
}

#[test]
fn tracing_is_on_as_go_decides_it() {
    let file = tracing("{otlpEndpoint: \"http://c\"}");
    let empty = tracing("{otlpEndpoint: \"\"}");
    type Row<'a> = (&'a str, Option<&'a Tracing>, &'a [(&'a str, &'a str)], bool);
    let rows: [Row<'_>; 9] = [
        ("nothing", None, &[], false),
        ("the file", Some(&file), &[], true),
        ("an empty endpoint", Some(&empty), &[], false),
        (
            "disabled",
            Some(&file),
            &[("OTEL_SDK_DISABLED", "TRUE")],
            false,
        ),
        (
            "not disabled",
            Some(&file),
            &[("OTEL_SDK_DISABLED", "no")],
            true,
        ),
        (
            "exporter none",
            Some(&file),
            &[("OTEL_TRACES_EXPORTER", "none")],
            false,
        ),
        (
            "an exporter",
            None,
            &[("OTEL_TRACES_EXPORTER", "otlp")],
            true,
        ),
        (
            "general endpoint",
            None,
            &[("OTEL_EXPORTER_OTLP_ENDPOINT", "x")],
            true,
        ),
        (
            "traces endpoint",
            None,
            &[("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "x")],
            true,
        ),
    ];
    for (name, tracing, pairs, on) in rows {
        let variables = vars(pairs);
        assert_eq!(enabled(tracing, &variables), on, "{name}");
    }
    assert!(signal_on(
        None,
        &vars(&[("OTEL_METRICS_EXPORTER", "otlp")]),
        (
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "OTEL_METRICS_EXPORTER"
        )
    ));
}

#[test]
fn the_sdk_variables_set_the_batches() {
    let read = |pairs: &'static [(&str, &str)]| {
        SdkSettings::read(move |name| {
            pairs
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| (*v).to_owned())
        })
    };
    type Row<'a> = (&'a str, &'a [(&'a str, &'a str)], usize, usize, u64);
    let rows: [Row<'static>; 4] = [
        ("defaults", &[], 2048, 512, 5000),
        (
            "not numbers",
            &[("OTEL_BSP_MAX_QUEUE_SIZE", "x")],
            2048,
            512,
            5000,
        ),
        (
            "set",
            &[
                ("OTEL_BSP_MAX_QUEUE_SIZE", "100"),
                ("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "7"),
                ("OTEL_BSP_SCHEDULE_DELAY", "20"),
            ],
            100,
            7,
            20,
        ),
        (
            "a batch of none is one",
            &[("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "0")],
            2048,
            1,
            5000,
        ),
    ];
    for (name, pairs, queue, batch, delay) in rows {
        let got = read(pairs);
        assert_eq!(got.max_queue_size(), queue, "{name}");
        assert_eq!(got.max_export_batch_size(), batch, "{name}");
        assert_eq!(got.schedule_delay(), Duration::from_millis(delay), "{name}");
    }
    assert_eq!(SdkSettings::default(), read(&[]));
    assert_eq!(SdkSettings::default().span_limits(), (128, 128, 128));
}
