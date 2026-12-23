//! `Timestamp` as an instant: range, order, arithmetic, system time.
#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_time::{TimeError, Timestamp};
use std::time::{Duration, UNIX_EPOCH};

const MIN_SECOND: i64 = -377_705_116_800;
const MAX_SECOND: i64 = 253_433_923_199;

#[test]
fn new_checks_range() {
    let rows: &[(&str, i64, u32, bool)] = &[
        ("epoch", 0, 0, true),
        ("minimum", MIN_SECOND, 0, true),
        ("below minimum", MIN_SECOND - 1, 999_999_999, false),
        ("maximum", MAX_SECOND, 999_999_999, true),
        ("above maximum", MAX_SECOND + 1, 0, false),
        ("i64 low", i64::MIN, 0, false),
        ("i64 high", i64::MAX, 0, false),
        ("nanos too large", 0, 1_000_000_000, false),
    ];
    for &(name, second, nanos, ok) in rows {
        let got = Timestamp::new(second, nanos);
        assert_eq!(got.is_ok(), ok, "{name}");
        if !ok {
            assert_eq!(got, Err(TimeError::OutOfRange), "{name}");
        }
    }
    assert_eq!(Timestamp::MIN, Timestamp::new(MIN_SECOND, 0).unwrap());
    assert_eq!(
        Timestamp::MAX,
        Timestamp::new(MAX_SECOND, 999_999_999).unwrap()
    );
}

/// `as_second` and the nanosecond values as jiff 1.1.1 prints them.
#[test]
fn seconds_and_nanos() {
    let rows: &[(&str, i128, i64, i64, u32)] = &[
        ("epoch", 0, 0, 0, 0),
        ("half before", -500_000_000, 0, -1, 500_000_000),
        ("after", 1_500_000_000, 1, 1, 500_000_000),
        ("one nano before", -1, 0, -1, 999_999_999),
        ("whole before", -2_000_000_000, -2, -2, 0),
    ];
    for &(name, nanos, jiff_second, floor, sub) in rows {
        let at = Timestamp::from_unix_nanos(nanos).unwrap();
        assert_eq!(at.unix_nanos(), nanos, "{name}");
        assert_eq!(at.as_second(), jiff_second, "{name}");
        assert_eq!(at.unix_seconds(), floor, "{name}");
        assert_eq!(at.subsec_nanos(), sub, "{name}");
    }
    assert_eq!(
        Timestamp::from_unix_nanos(i128::MAX),
        Err(TimeError::OutOfRange)
    );
    assert_eq!(
        Timestamp::from_unix_nanos(i128::MIN),
        Err(TimeError::OutOfRange)
    );
    assert_eq!(
        Timestamp::from_second(7).unwrap().unix_nanos(),
        7_000_000_000
    );
    assert_eq!(Timestamp::from_second(i64::MAX), Err(TimeError::OutOfRange));
    assert_eq!(Timestamp::default(), Timestamp::UNIX_EPOCH);
}

#[test]
fn order_add_sub_difference() {
    let at = |s, n| Timestamp::new(s, n).unwrap();
    assert!(at(-1, 999_999_999) < at(0, 0));
    assert!(at(0, 1) > at(0, 0));
    let span = Duration::new(1, 600_000_000);
    assert_eq!(
        at(0, 500_000_000).checked_add(span),
        Some(at(2, 100_000_000))
    );
    assert_eq!(
        at(2, 100_000_000).checked_sub(span),
        Some(at(0, 500_000_000))
    );
    assert_eq!(
        at(2, 100_000_000).duration_since(at(0, 500_000_000)),
        Some(span)
    );
    assert_eq!(at(0, 0).duration_since(at(1, 0)), None);
    assert_eq!(Timestamp::MAX.checked_add(Duration::from_nanos(1)), None);
    assert_eq!(Timestamp::MIN.checked_sub(Duration::from_nanos(1)), None);
    assert_eq!(Timestamp::UNIX_EPOCH.checked_add(Duration::MAX), None);
    assert_eq!(Timestamp::UNIX_EPOCH.checked_sub(Duration::MAX), None);
    assert_eq!(
        Timestamp::MAX.duration_since(Timestamp::MIN),
        Some(Duration::new(631_139_039_999, 999_999_999))
    );
}

#[test]
fn from_system_time() {
    let cases = [
        ("epoch", Some(UNIX_EPOCH), 0_i128),
        (
            "after",
            UNIX_EPOCH.checked_add(Duration::new(5, 7)),
            5_000_000_007,
        ),
        (
            "before",
            UNIX_EPOCH.checked_sub(Duration::new(5, 7)),
            -5_000_000_007,
        ),
    ];
    for (name, time, nanos) in cases {
        let got = Timestamp::from_system_time(time.unwrap()).unwrap();
        assert_eq!(got.unix_nanos(), nanos, "{name}");
    }
    if let Some(far) = UNIX_EPOCH.checked_add(Duration::from_secs(1 << 50)) {
        assert_eq!(Timestamp::from_system_time(far), Err(TimeError::OutOfRange));
    }
}
