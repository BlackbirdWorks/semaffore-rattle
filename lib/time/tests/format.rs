//! The textual forms the relay writes, and the HTTP date it reads.
#![allow(clippy::unwrap_used)]

use sr_time::{TimeError, Timestamp};

fn at(second: i64, nanos: u32) -> Timestamp {
    Timestamp::new(second, nanos).unwrap()
}

struct Row {
    name: &'static str,
    at: (i64, u32),
    /// jiff `Display`: `/info`, the usage retention note, the listener certificate, the disk cache.
    rfc3339: &'static str,
    /// The timer of semaffore's log lines.
    micros: &'static str,
    http: &'static str,
    amz: &'static str,
}

/// Seconds cross-checked with `date -u -d @N`; fractions as jiff 1.1.1 prints them.
const ROWS: &[Row] = &[
    Row {
        name: "epoch",
        at: (0, 0),
        rfc3339: "1970-01-01T00:00:00Z",
        micros: "1970-01-01T00:00:00.000000Z",
        http: "Thu, 01 Jan 1970 00:00:00 GMT",
        amz: "19700101T000000Z",
    },
    Row {
        name: "half second before the epoch",
        at: (-1, 500_000_000),
        rfc3339: "1969-12-31T23:59:59.5Z",
        micros: "1969-12-31T23:59:59.500000Z",
        http: "Wed, 31 Dec 1969 23:59:59 GMT",
        amz: "19691231T235959Z",
    },
    Row {
        name: "eight digits, semaffore /info golden",
        at: (1_797_908_469, 672_351_380),
        rfc3339: "2026-12-22T03:01:09.67235138Z",
        micros: "2026-12-22T03:01:09.672351Z",
        http: "Tue, 22 Dec 2026 03:01:09 GMT",
        amz: "20261222T030109Z",
    },
    Row {
        name: "one nanosecond",
        at: (951_782_400, 1),
        rfc3339: "2000-02-29T00:00:00.000000001Z",
        micros: "2000-02-29T00:00:00.000000Z",
        http: "Tue, 29 Feb 2000 00:00:00 GMT",
        amz: "20000229T000000Z",
    },
    Row {
        name: "year zero",
        at: (-62_167_219_200, 0),
        rfc3339: "0000-01-01T00:00:00Z",
        micros: "0000-01-01T00:00:00.000000Z",
        http: "Sat, 01 Jan 0000 00:00:00 GMT",
        amz: "00000101T000000Z",
    },
    Row {
        name: "before year zero",
        at: (-62_167_219_201, 0),
        rfc3339: "-000001-12-31T23:59:59Z",
        micros: "-000001-12-31T23:59:59.000000Z",
        http: "Fri, 31 Dec -000001 23:59:59 GMT",
        amz: "-0000011231T235959Z",
    },
    Row {
        name: "range end",
        at: (253_433_923_199, 0),
        rfc3339: "+010000-12-31T23:59:59Z",
        micros: "+010000-12-31T23:59:59.000000Z",
        http: "Sun, 31 Dec +010000 23:59:59 GMT",
        amz: "+0100001231T235959Z",
    },
];

#[test]
fn every_form() {
    for r in ROWS {
        let t = at(r.at.0, r.at.1);
        assert_eq!(t.to_string(), r.rfc3339, "{}", r.name);
        assert_eq!(t.rfc3339_micros(), r.micros, "{}", r.name);
        assert_eq!(t.http_date(), r.http, "{}", r.name);
        assert_eq!(t.amz_date(), r.amz, "{}", r.name);
        assert_eq!(r.rfc3339.parse::<Timestamp>(), Ok(t), "{}", r.name);
    }
}

/// semaffore `crates/semaffore-valkey/tests/usage_layout.rs`: the bucket parts of the keys.
#[test]
fn usage_buckets() {
    let t: Timestamp = "2026-12-09T09:05:00Z".parse().unwrap();
    assert_eq!(t.hour_bucket(), "2026-12-09T09");
    assert_eq!(t.day_bucket(), "2026-12-09");
    let t = at(-1, 0);
    assert_eq!(t.hour_bucket(), "1969-12-31T23");
    assert_eq!(t.day_bucket(), "1969-12-31");
}

/// S3 `Last-Modified`.
#[test]
fn http_date_reads_imf_fixdate() {
    let rows = [
        ("Sun, 06 Nov 1994 08:49:37 GMT", Ok(784_111_777)),
        ("Thu, 29 Feb 2024 00:00:00 GMT", Ok(1_709_164_800)),
        ("Thu, 01 Jan 1970 00:00:00 GMT", Ok(0)),
        ("Sun, 06 Nov 1994 08:49:37 UTC", Err(TimeError::Syntax)),
        ("Sun, 6 Nov 1994 08:49:37 GMT", Err(TimeError::Syntax)),
        ("Sunday, 06-Nov-94 08:49:37 GMT", Err(TimeError::Syntax)),
        ("Sun Nov  6 08:49:37 1994", Err(TimeError::Syntax)),
        ("Xyz, 06 Nov 1994 08:49:37 GMT", Err(TimeError::Syntax)),
        ("Sun, 06 Xyz 1994 08:49:37 GMT", Err(TimeError::Syntax)),
        ("Sun, 06 Nov 1994 08:49:37 GMT ", Err(TimeError::Syntax)),
        ("Sun, 30 Feb 1994 08:49:37 GMT", Err(TimeError::InvalidDate)),
        ("Sun, 06 Nov 1994 24:00:00 GMT", Err(TimeError::InvalidDate)),
        ("Sun, 06 Nov 1994 08:49:60 GMT", Err(TimeError::InvalidDate)),
        ("", Err(TimeError::Syntax)),
        ("é", Err(TimeError::Syntax)),
    ];
    for (text, want) in rows {
        let got = Timestamp::parse_http_date(text).map(Timestamp::unix_seconds);
        assert_eq!(got, want, "{text:?}");
    }
}

#[test]
fn errors_read_as_text() {
    let rows = [
        (TimeError::OutOfRange, "time out of range"),
        (TimeError::InvalidDate, "no such date or time"),
        (TimeError::Syntax, "not a date or time"),
    ];
    for (error, want) in rows {
        assert_eq!(error.to_string(), want);
    }
}
