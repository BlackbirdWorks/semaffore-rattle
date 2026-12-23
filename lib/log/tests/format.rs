//! The bytes of a log line. The expected texts are what `tracing-subscriber` 0.3.24, as semaffore builds it (no
//! `ansi` feature), writes for the same record.
#![allow(clippy::unwrap_used)]

use std::str::FromStr;
use std::sync::Arc;

use sr_log::{Capture, Format, Level, Logger, Sensitive, Sink, Stderr, Stdout, Value};
use sr_time::Timestamp;

const AT: &str = "2026-12-23T17:41:38.03725Z";
const TS: &str = "2026-12-23T17:41:38.037250Z";
const CONTROLS: &str = "a\r\u{8}\u{c}\u{1b}\u{7f}\u{85}\u{9b}\u{2028}z";

fn logger(format: Format, level: Level) -> (Logger, Capture) {
    let capture = Capture::default();
    let at = Timestamp::from_str(AT).unwrap();
    let log = Logger::new(format, level, Arc::new(capture.clone()))
        .with_clock(Arc::new(move || at))
        .at("scratch");
    (log, capture)
}

struct Case {
    name: &'static str,
    level: Level,
    message: &'static str,
    fields: Vec<(&'static str, Value)>,
    json: &'static str,
    text: &'static str,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "display, number and bool",
            level: Level::Info,
            message: "a segment store answered",
            fields: vec![
                ("connection", Value::display("plain")),
                ("flags", Value::from(3_usize)),
                ("ok", Value::from(true)),
            ],
            json: r#""level":"INFO","fields":{"message":"a segment store answered","connection":"plain","flags":3,"ok":true}"#,
            text: " INFO scratch: a segment store answered connection=plain flags=3 ok=true",
        },
        Case {
            name: "quotes and newlines: a display value is raw, a str is quoted",
            level: Level::Warn,
            message: "connection check failed",
            fields: vec![
                ("error", Value::display("bad \"thing\"\nsecond")),
                ("cause", Value::from("has \"quote\" \\ tab\tnl\n\u{1}é")),
                ("fields", Value::debug(&vec!["a", "b c"])),
            ],
            json: r#""level":"WARN","fields":{"message":"connection check failed","error":"bad \"thing\"\nsecond","cause":"has \"quote\" \\ tab\tnl\n\u0001é","fields":"[\"a\", \"b c\"]"}"#,
            text: " WARN scratch: connection check failed error=bad \"thing\"\nsecond cause=\"has \\\"quote\\\" \\\\ tab\\tnl\\n\\u{1}é\" fields=[\"a\", \"b c\"]",
        },
        Case {
            name: "numbers",
            level: Level::Error,
            message: "x",
            fields: vec![
                ("neg", Value::from(-5_i64)),
                ("big", Value::from(u64::MAX)),
                ("whole", Value::from(2.0_f64)),
                ("large", Value::from(1e21_f64)),
                ("small", Value::from(1e-7_f64)),
                ("inf", Value::from(f64::INFINITY)),
            ],
            json: r#""level":"ERROR","fields":{"message":"x","neg":-5,"big":18446744073709551615,"whole":2.0,"large":1e+21,"small":1e-7,"inf":null}"#,
            text: "ERROR scratch: x neg=-5 big=18446744073709551615 whole=2.0 large=1e21 small=1e-7 inf=inf",
        },
        Case {
            name: "the message alone",
            level: Level::Debug,
            message: "msg only",
            fields: vec![],
            json: r#""level":"DEBUG","fields":{"message":"msg only"}"#,
            text: "DEBUG scratch: msg only",
        },
        Case {
            name: "an empty message",
            level: Level::Info,
            message: "",
            fields: vec![("kind", Value::from("plain"))],
            json: r#""level":"INFO","fields":{"message":"","kind":"plain"}"#,
            text: " INFO scratch:  kind=\"plain\"",
        },
        Case {
            name: "control characters are escaped in the message of the text form only",
            level: Level::Info,
            message: CONTROLS,
            fields: vec![("d", Value::display(CONTROLS))],
            json: "\"level\":\"INFO\",\"fields\":{\"message\":\"a\\r\\b\\f\\u001b\u{7f}\u{85}\u{9b}\u{2028}z\",\"d\":\"a\\r\\b\\f\\u001b\u{7f}\u{85}\u{9b}\u{2028}z\"}",
            text: " INFO scratch: a\r\\x08\\x0c\\x1b\\x7f\\u{85}\\u{9b}\u{2028}z d=a\r\u{8}\u{c}\u{1b}\u{7f}\u{85}\u{9b}\u{2028}z",
        },
        Case {
            name: "a sensitive value",
            level: Level::Info,
            message: "x",
            fields: vec![("key", Value::from(&Sensitive::new("hidden words")))],
            json: r#""level":"INFO","fields":{"message":"x","key":"[redacted]"}"#,
            text: " INFO scratch: x key=[redacted]",
        },
    ]
}

#[test]
fn a_record_is_written_as_semaffore_writes_it() {
    for case in cases() {
        let (log, json) = logger(Format::Json, Level::Debug);
        log.log(case.level, case.message, &case.fields);
        let want = format!(
            "{{\"timestamp\":\"{TS}\",{},\"target\":\"scratch\"}}\n",
            case.json
        );
        assert_eq!(json.text(), want, "{}: json", case.name);

        let (log, text) = logger(Format::Text, Level::Debug);
        log.log(case.level, case.message, &case.fields);
        let want = format!("{TS} {}\n", case.text);
        assert_eq!(text.text(), want, "{}: text", case.name);
    }
}

#[test]
fn the_level_filters() {
    let rows = [
        (Level::Debug, 4),
        (Level::Info, 3),
        (Level::Warn, 2),
        (Level::Error, 1),
    ];
    for (level, lines) in rows {
        let (log, capture) = logger(Format::Text, level);
        log.debug("d", &[]);
        log.info("i", &[]);
        log.warn("w", &[]);
        log.error("e", &[]);
        assert_eq!(capture.text().lines().count(), lines, "{level:?}");
        assert!(log.enabled(Level::Error), "{level:?}");
        assert_eq!(
            log.enabled(Level::Debug),
            level == Level::Debug,
            "{level:?}"
        );
    }
}

#[test]
fn a_disabled_logger_says_nothing() {
    let log = Logger::disabled();
    log.error("e", &[]);
    assert!(!log.enabled(Level::Error));
}

#[test]
fn bound_fields_and_target_travel_with_a_clone() {
    let (log, capture) = logger(Format::Text, Level::Info);
    let bound = log
        .with("flagSet", Value::display("a"))
        .at("semaffore_core::poll");
    bound.clone().info("m", &[("n", Value::from(1_u32))]);
    log.info("m", &[]);
    assert_eq!(
        capture.text(),
        format!("{TS}  INFO semaffore_core::poll: m flagSet=a n=1\n{TS}  INFO scratch: m\n")
    );
    assert_eq!(capture.lines_with("flagSet=a"), 1);
}

#[test]
fn a_sensitive_value_never_prints() {
    let secret = Sensitive::new("hidden words");
    assert_eq!(format!("{secret:?} {secret}"), "[redacted] [redacted]");
    assert_eq!(secret.expose(), &"hidden words");
}

#[test]
fn the_default_clock_is_utc_with_six_digits() {
    let capture = Capture::default();
    let log = Logger::new(Format::Text, Level::Info, Arc::new(capture.clone())).at("t");
    log.info("m", &[]);
    let line = capture.text();
    let stamp = line.split(' ').next().unwrap();
    assert_eq!(stamp.len(), TS.len(), "{line}");
    assert!(stamp.ends_with('Z'), "{line}");
}

#[test]
fn the_standard_streams_take_a_line() {
    Stdout.write("a line of the log test");
    Stderr.write("a line of the log test");
    let log = Logger::new(Format::Json, Level::Info, Arc::new(Stderr));
    assert_eq!(format!("{log:?}"), "Logger { target: \"\", .. }");
}
