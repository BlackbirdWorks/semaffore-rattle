//! Go duration strings, as semaffore's configuration reads and words them.
#![allow(clippy::unwrap_used)]

use sr_time::{format_duration, parse_duration, parse_positive_duration, DurationError};
use std::time::Duration;

const fn ns(n: u64) -> Option<Duration> {
    Some(Duration::from_nanos(n))
}

/// text, a duration that may be zero (`Delay`, `Retention` keys).
const ROWS: &[(&str, Option<Duration>)] = &[
    // semaffore `crates/semaffore-config/tests/fixtures.rs`, `durations_follow_go`
    ("30s", ns(30_000_000_000)),
    ("1m30s", ns(90_000_000_000)),
    (".5s", ns(500_000_000)),
    ("+2h", ns(7_200_000_000_000)),
    ("100ms", ns(100_000_000)),
    ("0s", ns(0)),
    ("30", None),
    ("-1s", None),
    ("", None),
    ("1 s", None),
    // values of `tests/golden/bootstrap_rows.jsonl`
    ("999ms", ns(999_000_000)),
    ("1ns", ns(1)),
    ("20us", ns(20_000)),
    ("11m", ns(660_000_000_000)),
    ("2h", ns(7_200_000_000_000)),
    ("-5s", None),
    ("5", None),
    // the parser of `crates/semaffore-config/src/scalar.rs`
    ("0", ns(0)),
    ("+0", ns(0)),
    ("-0", None),
    ("00", None),
    ("+", None),
    ("++1s", None),
    ("s", None),
    (".s", None),
    (".", None),
    ("1.s", ns(1_000_000_000)),
    ("1..s", None),
    ("1.5h", ns(5_400_000_000_000)),
    ("1\u{b5}s", ns(1_000)),
    ("1\u{3bc}s", ns(1_000)),
    ("1ms1us1ns", ns(1_001_001)),
    ("1s1h", ns(3_601_000_000_000)),
    ("1d", None),
    ("1S", None),
    ("1s ", None),
    (" 1s", None),
    ("1s1", None),
    ("1é", None),
    ("1.5ns", ns(1)),
    // digits past the eighteenth of a fraction are dropped
    ("0.9999999999999999999999s", ns(999_999_999)),
    ("18446744073709551615ns", ns(u64::MAX)),
    ("18446744073709551616ns", None),
    ("5124095h34m33.709551615s", ns(u64::MAX)),
    ("5124095h34m33.709551616s", None),
    ("999999999999999999999999999999999999999999s", None),
    ("340282366920938463463374607431768211455h", None),
];

#[test]
fn durations_that_may_be_zero() {
    for &(text, want) in ROWS {
        assert_eq!(parse_duration(text).ok(), want, "{text:?}");
    }
}

#[test]
fn positive_durations_refuse_zero() {
    for &(text, want) in ROWS {
        let want = want.filter(|span| !span.is_zero());
        assert_eq!(
            parse_positive_duration(text),
            want.ok_or(DurationError),
            "{text:?}"
        );
    }
}

#[test]
fn error_text_is_semaffores() {
    assert_eq!(
        DurationError.to_string(),
        "expected a positive duration such as \"30s\""
    );
}

/// semaffore `crates/semaffore-config/src/bootstrap.rs` `humantime`, semaphore `bootstrap.Duration.String`.
#[test]
fn words() {
    let rows = [
        (0, "0s"),
        (60_000_000_000, "60s"),
        (600_000_000_000, "600s"),
        (1, "1ns"),
        (999, "999ns"),
        (1_000, "1\u{b5}s"),
        (1_500, "1.5\u{b5}s"),
        (999_999, "999.999\u{b5}s"),
        (500_000_000, "500ms"),
        (1_000_001, "1.000001ms"),
        (1_500_000_000, "1.5s"),
        (90_500_000_000, "1m30.5s"),
        (60_000_000_001, "1m0.000000001s"),
        (3_600_500_000_000, "1h0m0.5s"),
        (5_445_250_000_000, "1h30m45.25s"),
    ];
    for (nanos, want) in rows {
        assert_eq!(
            format_duration(Duration::from_nanos(nanos)),
            want,
            "{nanos}"
        );
    }
    assert_eq!(
        format_duration(Duration::new(u64::MAX, 0)),
        format!("{}s", u64::MAX)
    );
    assert!(format_duration(Duration::MAX).ends_with("15.999999999s"));
}
