//! The OTLP/HTTP exporter over a scripted client: retries, `Retry-After`, headers, failure classes, endpoints.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

#[path = "support/run.rs"]
mod run;
#[path = "support/script.rs"]
mod script;
mod support;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use run::settings;
use script::{Reply, Script};
use sr_core::ratelimit::Elapsed;
use sr_httpclient::Cause;
use sr_otel::export_state::StateSpanExporter;
use sr_otel::{otlp_exporter, Env, ExportFailed, SpanExport, Variables};
use sr_time::Timestamp;
use sr_tls::TlsError;
use support::{decode, vars};

fn over(env: &Env, script: &Arc<Script>) -> Env {
    Env {
        timer: script.timer.clone(),
        ..env.clone()
    }
}

fn status(code: u16) -> Reply {
    Reply::Status(code, None)
}

fn after(code: u16, value: &str) -> Reply {
    Reply::Status(code, Some(value.to_owned()))
}

fn in_secs(secs: u64) -> String {
    Timestamp::from_system_time(SystemTime::now() + Duration::from_secs(secs))
        .unwrap()
        .http_date()
}

struct Case {
    name: &'static str,
    replies: Vec<Reply>,
    takes_ms: u64,
    timeout_ms: &'static str,
    ok: bool,
    attempts: usize,
    /// Each backoff, as an inclusive range of milliseconds.
    sleeps: Vec<(u64, u64)>,
}

fn case(
    name: &'static str,
    replies: Vec<Reply>,
    ok: bool,
    attempts: usize,
    sleeps: Vec<(u64, u64)>,
) -> Case {
    Case {
        name,
        replies,
        takes_ms: 0,
        timeout_ms: "10000",
        ok,
        attempts,
        sleeps,
    }
}

fn check(cases: Vec<Case>) {
    for case in cases {
        run::run(|env, _log| async move {
            let script = Script::new(case.replies, Duration::from_millis(case.takes_ms));
            let variables = vars(&[("OTEL_EXPORTER_OTLP_TIMEOUT", case.timeout_ms)]);
            let (exporter, _observed) = otlp_exporter(
                &settings(None, variables),
                &over(&env, &script),
                script.clone(),
            )
            .unwrap();
            let got = exporter.export(Vec::new()).await;
            let want = if case.ok { Ok(()) } else { Err(ExportFailed) };
            assert_eq!(got, want, "{}", case.name);
            assert_eq!(
                script.seen.lock().unwrap().len(),
                case.attempts,
                "{}: attempts",
                case.name
            );
            let slept = script.timer.slept();
            assert_eq!(slept.len(), case.sleeps.len(), "{}: {slept:?}", case.name);
            for (got, (low, high)) in slept.iter().zip(&case.sleeps) {
                let (low, high) = (Duration::from_millis(*low), Duration::from_millis(*high));
                assert!(*got >= low && *got <= high, "{}: {slept:?}", case.name);
            }
        });
    }
}

#[test]
fn statuses_are_retried_as_the_sdk_retries_them() {
    let first = (100, 200);
    let mut cases = vec![
        case("200", vec![status(200)], true, 1, vec![]),
        case("204", vec![status(204)], true, 1, vec![]),
        case(
            "network error then 200",
            vec![
                Reply::Fails(Cause::Connect(std::io::ErrorKind::ConnectionRefused)),
                status(200),
            ],
            true,
            2,
            vec![first],
        ),
        case(
            "503 four times: three retries, the delay doubles",
            vec![status(503), status(503), status(503), status(503)],
            false,
            4,
            vec![first, (200, 300), (400, 500)],
        ),
    ];
    for (name, code) in [("429", 429), ("502", 502), ("503", 503), ("504", 504)] {
        cases.push(case(
            name,
            vec![status(code), status(200)],
            true,
            2,
            vec![first],
        ));
    }
    for (name, code) in [
        ("301", 301),
        ("400", 400),
        ("401", 401),
        ("404", 404),
        ("408", 408),
        ("500", 500),
        ("501", 501),
    ] {
        cases.push(case(name, vec![status(code)], false, 1, vec![]));
    }
    check(cases);
}

#[test]
fn retry_after_in_seconds_and_dates() {
    let first = (100, 200);
    let ok = || status(200);
    let mut cases = vec![
        case(
            "seconds",
            vec![after(503, "3"), ok()],
            true,
            2,
            vec![(3000, 3100)],
        ),
        case(
            "seconds then none: the delay grows from the server's",
            vec![after(429, " 3 "), status(429), ok()],
            true,
            3,
            vec![(3000, 3100), (6000, 6100)],
        ),
        case(
            "a short one does not raise the cap",
            vec![after(503, "1"), status(503), ok()],
            true,
            3,
            vec![(1000, 1100), (1600, 1600)],
        ),
        case(
            "502 does not read it",
            vec![after(502, "5"), ok()],
            true,
            2,
            vec![first],
        ),
        case(
            "beyond the budget",
            vec![after(503, "100")],
            false,
            1,
            vec![],
        ),
        case(
            "a past date",
            vec![after(503, "Fri, 31 Dec 1999 23:59:59 GMT"), ok()],
            true,
            2,
            vec![first],
        ),
        case(
            "a past RFC 850 date",
            vec![after(503, "Sunday, 06-Nov-94 08:49:37 GMT"), ok()],
            true,
            2,
            vec![first],
        ),
        case(
            "a past asctime date",
            vec![after(503, "Sun Nov  6 08:49:37 1994"), ok()],
            true,
            2,
            vec![first],
        ),
        case(
            "a wrong weekday is no date",
            vec![after(503, "Friday, 30-Dec-69 23:59:59 GMT"), ok()],
            true,
            2,
            vec![first],
        ),
        case(
            "garbage",
            vec![after(503, "soon"), ok()],
            true,
            2,
            vec![first],
        ),
    ];
    for (name, date) in [
        ("a far IMF date is capped", "Thu, 31 Dec 2099 23:59:59 GMT"),
        ("a far RFC 850 date", "Tuesday, 31-Dec-69 23:59:59 GMT"),
        ("a far asctime date", "Thu Dec 31 23:59:59 2099"),
    ] {
        let mut far = case(
            name,
            vec![after(503, date), ok()],
            true,
            2,
            vec![(30000, 30000)],
        );
        far.timeout_ms = "60000";
        cases.push(far);
    }
    let mut near = case(
        "a date twenty seconds ahead",
        vec![after(429, &in_secs(20)), ok()],
        true,
        2,
        vec![(17000, 20100)],
    );
    near.timeout_ms = "60000";
    cases.push(near);
    check(cases);
}

#[test]
fn the_export_timeout_bounds_all_tries() {
    let mut slow = case(
        "a try that used the whole budget is not repeated",
        vec![status(503)],
        false,
        1,
        vec![],
    );
    slow.takes_ms = 10_000;
    let mut late = case(
        "a backoff that would end after the budget is not slept",
        vec![status(503), status(503)],
        false,
        2,
        vec![(100, 200)],
    );
    late.takes_ms = 4_850;
    check(vec![slow, late]);
}

#[test]
fn a_request_has_the_headers_the_target_and_the_deadline() {
    run::run(|env, _log| async move {
        let script = Script::new(vec![status(200)], Duration::ZERO);
        let token = decode("dG9rZW4=");
        let header = format!("x-team=core,authorization={token}");
        let variables = vars(&[("OTEL_EXPORTER_OTLP_HEADERS", header.as_str())]);
        let endpoint = Some("http://collector:4318/base".to_owned());
        let (exporter, _observed) = otlp_exporter(
            &settings(endpoint, variables),
            &over(&env, &script),
            script.clone(),
        )
        .unwrap();
        exporter.export(Vec::new()).await.unwrap();
        let seen = script.seen.lock().unwrap();
        assert_eq!(seen[0].target, "/base/v1/traces");
        assert_eq!(seen[0].authority, "collector:4318");
        assert_eq!(seen[0].within, Duration::from_secs(10));
        let want = [
            ("accept", "*/*"),
            ("authorization", token.as_str()),
            ("content-type", "application/x-protobuf"),
            ("user-agent", "OTel-OTLP-Exporter-Rust/0.33.1"),
            ("x-team", "core"),
        ];
        let got: Vec<(&str, &str)> = seen[0]
            .headers
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        assert_eq!(got, want);
        assert!(!seen[0].body.is_empty());
    });
}

/// The original sends neither the user information nor a credential made of it, and no line quotes it.
#[test]
fn user_information_of_an_endpoint_is_not_sent_and_not_logged() {
    let password = decode("enFwYXNzcHJvYmU=");
    let user = decode("enF1c2VycHJvYmU=");
    for (name, variable, userinfo) in [
        (
            "signal variable",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            format!("{user}:{password}"),
        ),
        (
            "general variable",
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            format!("{user}:{password}"),
        ),
        ("user alone", "OTEL_EXPORTER_OTLP_ENDPOINT", user.clone()),
    ] {
        let endpoint = format!("http://{userinfo}@collector:4318/v1/traces");
        let (user, password) = (user.clone(), password.clone());
        run::run(|env, log| async move {
            let script = Script::new(vec![status(404)], Duration::ZERO);
            let variables = vars(&[(variable, endpoint.as_str())]);
            let (exporter, observed) = otlp_exporter(
                &settings(None, variables),
                &over(&env, &script),
                script.clone(),
            )
            .unwrap();
            let clock = Arc::new(Zero);
            let state = StateSpanExporter::with_clock(exporter, observed, clock, &env.log);
            state.export(Vec::new()).await.unwrap();
            let seen = script.seen.lock().unwrap();
            assert_eq!(seen[0].authority, "collector:4318", "{name}");
            assert!(
                seen[0].headers.iter().all(|(n, _)| n != "authorization"),
                "{name}"
            );
            let text = log.text();
            assert!(!text.contains(&password) && !text.contains(&user), "{name}");
        });
    }
}

struct Zero;

impl Elapsed for Zero {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// The class the original gives the same failure.
#[test]
fn failures_are_told_by_the_classes_of_the_original() {
    use std::io::ErrorKind::{ConnectionRefused, ConnectionReset, TimedOut};
    let text = |t: &str| t.to_owned();
    let rows = [
        ("refused", Cause::Connect(ConnectionRefused), "refused"),
        ("refused later", Cause::Io(ConnectionRefused), "refused"),
        ("connect timeout", Cause::ConnectTimeout, "timeout"),
        ("request timeout", Cause::Timeout, "timeout"),
        ("connect timed out", Cause::Connect(TimedOut), "timeout"),
        ("read timed out", Cause::Io(TimedOut), "timeout"),
        ("dns", Cause::Dns, "dns"),
        (
            "unknown issuer",
            Cause::Tls(TlsError::UnknownIssuer(text("x"))),
            "tls",
        ),
        ("expired", Cause::Tls(TlsError::Expired(text("x"))), "tls"),
        (
            "wrong name",
            Cause::Tls(TlsError::WrongName(text("x"))),
            "tls",
        ),
        (
            "handshake alert",
            Cause::Tls(TlsError::Alert(text("HandshakeFailure"))),
            "tls",
        ),
        (
            "other alert",
            Cause::Tls(TlsError::Alert(text("ProtocolVersion"))),
            "other",
        ),
        (
            "not a TLS server",
            Cause::Tls(TlsError::Protocol(text(
                "received corrupt message of type InvalidContentType",
            ))),
            "other",
        ),
        ("no TLS", Cause::NoTls, "tls"),
        ("reset", Cause::Io(ConnectionReset), "other"),
        ("closed", Cause::Closed, "other"),
    ];
    for (name, cause, class) in rows {
        run::run(|env, log| async move {
            let replies = (0..4).map(|_| Reply::Fails(cause.clone())).collect();
            let script = Script::new(replies, Duration::ZERO);
            let (exporter, observed) = otlp_exporter(
                &settings(None, Variables::default()),
                &over(&env, &script),
                script.clone(),
            )
            .unwrap();
            let state = StateSpanExporter::with_clock(exporter, observed, Arc::new(Zero), &env.log);
            state.export(Vec::new()).await.unwrap();
            let text = log.text();
            assert!(
                text.contains(&format!("error=\"{class}\" ")),
                "{name}: {text}"
            );
            assert!(!text.contains("httpStatus"), "{name}: {text}");
        });
    }
}

/// An endpoint of the signal that is a bare authority builds, and each export of it fails without a request.
#[test]
fn a_bare_authority_as_signal_endpoint_fails_every_export() {
    run::run(|env, _log| async move {
        let script = Script::new(Vec::new(), Duration::ZERO);
        let variables = vars(&[("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "collector:4318")]);
        let (exporter, _observed) = otlp_exporter(
            &settings(None, variables),
            &over(&env, &script),
            script.clone(),
        )
        .unwrap();
        assert_eq!(exporter.export(Vec::new()).await, Err(ExportFailed));
        assert!(script.seen.lock().unwrap().is_empty());
    });
}
