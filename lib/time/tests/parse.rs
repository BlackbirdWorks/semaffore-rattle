//! The textual forms of instants.
#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_time::{TimeError, Timestamp};

fn show(at: Timestamp) -> String {
    let nanos = at.unix_nanos();
    format!(
        "{}.{:09}",
        nanos.div_euclid(1_000_000_000),
        nanos.rem_euclid(1_000_000_000)
    )
}

/// text, flag document (quoted or unquoted), `currentDateTime`: seconds.nanoseconds or refused.
type Row = (&'static str, Option<&'static str>, Option<&'static str>);

fn same(text: &'static str, at: &'static str) -> Row {
    (text, Some(at), Some(at))
}

fn flag(text: &'static str, at: &'static str) -> Row {
    (text, Some(at), None)
}

fn current(text: &'static str, at: &'static str) -> Row {
    (text, None, Some(at))
}

fn refused(text: &'static str) -> Row {
    (text, None, None)
}

/// semaffore `crates/semaffore-config/tests/dates.rs`, every row.
fn rows() -> Vec<Row> {
    vec![
        flag("2026-01-01", "1767225600.000000000"),
        flag("2026-1-1", "1767225600.000000000"),
        flag("2026-01-1", "1767225600.000000000"),
        flag("2026-1-01", "1767225600.000000000"),
        refused("2026-02-30"),
        flag("2024-02-29", "1709164800.000000000"),
        refused("2025-02-29"),
        same("2026-01-01T00:00:00Z", "1767225600.000000000"),
        same("2026-01-01T00:00:00.5Z", "1767225600.500000000"),
        same("2026-01-01T00:00:00,5Z", "1767225600.500000000"),
        refused("2026-01-01T00:00:00.Z"),
        same("2026-01-01T00:00:00.123456789Z", "1767225600.123456789"),
        same("2026-01-01T00:00:00.1234567890123Z", "1767225600.123456789"),
        same("2026-01-01T00:00:00+02:00", "1767218400.000000000"),
        same("2026-01-01T00:00:00-05:30", "1767245400.000000000"),
        refused("2026-01-01T00:00:00+02"),
        refused("2026-01-01T00:00:00+0200"),
        same("2026-01-01T00:00:00+24:00", "1767139200.000000000"),
        same("2026-01-01T00:00:00+24:60", "1767135600.000000000"),
        refused("2026-01-01T00:00:00+24:61"),
        refused("2026-01-01T00:00:00+25:00"),
        refused("2026-01-01T00:00:00Z[Europe/Paris]"),
        refused("2026-01-01T00:00:00+02:00[UTC]"),
        refused("2026-01-01T10"),
        refused("2026-01-01T10:00"),
        same("2026-01-01T3:04:05Z", "1767236645.000000000"),
        flag("2026-01-01T03:4:05Z", "1767236645.000000000"),
        flag("2026-01-01T03:04:5Z", "1767236645.000000000"),
        refused("2026-01-01T24:00:00Z"),
        same("2026-01-01T23:59:59Z", "1767311999.000000000"),
        refused("2026-12-31T23:59:60Z"),
        refused("2026-12-31T23:59:60"),
        flag("2026-01-01T00:00:00", "1767225600.000000000"),
        flag("2026-01-01 00:00:00", "1767225600.000000000"),
        flag("2026-01-01  00:00:00", "1767225600.000000000"),
        refused("2026-01-01 00:00:00+01:00"),
        refused("2026-01-01 00:00:00Z"),
        refused("2026-01-01t00:00:00z"),
        flag("2026-01-01t00:00:00Z", "1767225600.000000000"),
        refused("2026-01-01T00:00:00z"),
        flag("2026-1-1T0:0:0Z", "1767225600.000000000"),
        flag("2026-1-1t0:0:0Z", "1767225600.000000000"),
        flag("2026-1-1 0:0:0", "1767225600.000000000"),
        flag("2026-1-1 0:0:0.5", "1767225600.500000000"),
        same("0000-01-01T00:00:00Z", "-62167219200.000000000"),
        current("0000-01-01T00:00:00+01:00", "-62167222800.000000000"),
        same("0001-01-01T00:00:00Z", "-62135596800.000000000"),
        same("9999-12-31T12:00:00Z", "253402257600.000000000"),
        same("9999-12-31T23:59:59Z", "253402300799.000000000"),
        same("9999-12-31T23:59:59.999999999Z", "253402300799.999999999"),
        current("9999-12-31T23:00:00-02:00", "253402304400.000000000"),
        current("9999-12-31T23:59:59-00:30", "253402302599.000000000"),
        flag("9999-12-31", "253402214400.000000000"),
        refused("10000-01-01T00:00:00Z"),
        same("1970-01-01T00:00:00Z", "0.000000000"),
        same("1969-12-31T23:59:59.5Z", "-1.500000000"),
        flag("1900-01-01", "-2208988800.000000000"),
        same("2262-04-12T00:00:00Z", "9223372800.000000000"),
        refused("2026-13-01"),
        refused("2026-00-01"),
        refused("2026-01-00"),
        refused("yesterday"),
        refused("1767323045"),
        refused("20260101"),
        refused("2026/01/01"),
        same("2026-01-01T00:00:00+00:00", "1767225600.000000000"),
        same("2026-01-01T00:00:00-00:00", "1767225600.000000000"),
        refused("2026-01-01T00:00:00Z extra"),
        refused("+2026-01-01"),
        // offsets at the edges, fraction widths, hostile text
        same("2026-01-01T00:00:00+05:30", "1767205800.000000000"),
        same("2026-01-01T00:00:00+23:59", "1767139260.000000000"),
        same("2026-01-01T00:00:00.12Z", "1767225600.120000000"),
        same("2026-01-01T00:00:00.123Z", "1767225600.123000000"),
        same("2026-01-01T00:00:00.1234Z", "1767225600.123400000"),
        same("2026-01-01T00:00:00.12345Z", "1767225600.123450000"),
        same("2026-01-01T00:00:00.123456Z", "1767225600.123456000"),
        same("2026-01-01T00:00:00.1234567Z", "1767225600.123456700"),
        same("2026-01-01T00:00:00.12345678Z", "1767225600.123456780"),
        same("2026-01-01T00:00:00.1234567890Z", "1767225600.123456789"),
        refused(""),
        refused("2026"),
        refused("2026-"),
        refused("2026-01-01T"),
        refused("2026-01-01T00:00:00+"),
        refused("2026-01-01T00:00:00+05:"),
        refused("2026-01-01é"),
    ]
}

#[test]
fn flag_dates() {
    for (text, want, _) in rows() {
        let got = Timestamp::parse_flag_date(text).ok().map(show);
        assert_eq!(got.as_deref(), want, "{text:?}");
    }
}

#[test]
fn current_date_time() {
    for (text, _, want) in rows() {
        let got = Timestamp::parse_current_date_time(text).ok().map(show);
        assert_eq!(got.as_deref(), want, "{text:?}");
    }
}

/// semaffore `crates/semaffore-http/tests/configsync.rs` and `crates/semaffore-valkey/tests/valkey.rs`.
#[test]
fn current_date_time_of_other_callers() {
    let rows = [
        ("1970-01-01T00:20:60Z", false),
        ("1970-01-01T00:20:01z", false),
        ("1970-01-01t00:20:01Z", false),
        ("1970-01-01T00:20:01", false),
        ("1970-01-01T00:20:01+01", false),
        ("1970-01-01T00:20:01+0100", false),
        ("1970-01-01T00:20:01+01:00", true),
        ("1970-01-01T00:20:01+24:00", true),
        ("1970-01-01T00:20:01+25:00", false),
        ("1970-01-01T00:20:01.Z", false),
        ("1970-02-30T00:00:00Z", false),
        ("2999-01-01T00:00:00Z", true),
        ("2026-12-20T10:00:00.123456789+01:00", true),
        ("2026-12-20 10:00:00Z", false),
        ("2026-12-20t10:00:00Z", false),
    ];
    for (text, ok) in rows {
        assert_eq!(
            Timestamp::parse_current_date_time(text).is_ok(),
            ok,
            "{text:?}"
        );
    }
}

#[test]
fn refusals_are_typed() {
    let rows = [
        ("yesterday", TimeError::Syntax),
        ("2026-02-30", TimeError::InvalidDate),
        ("2026-01-01T24:00:00Z", TimeError::InvalidDate),
        ("9999-12-31T23:00:00-02:00", TimeError::OutOfRange),
        ("0000-01-01T00:00:00+01:00", TimeError::OutOfRange),
    ];
    for (text, want) in rows {
        assert_eq!(Timestamp::parse_flag_date(text), Err(want), "{text:?}");
    }
}

/// `str::parse`, the disk cache reader: what jiff 1.1.1 `Timestamp::from_str` answers (run against that release).
#[test]
fn from_str_reads_what_jiff_reads() {
    let rows: &[(&str, Option<&str>)] = &[
        ("2026-01-01T00:00:00Z", Some("1767225600.000000000")),
        ("2001-02-03T04:05:06Z", Some("981173106.000000000")),
        (
            "2026-12-22T03:01:09.67235138Z",
            Some("1797908469.672351380"),
        ),
        ("2026-01-01t00:00:00z", Some("1767225600.000000000")),
        ("2026-01-01 00:00:00Z", Some("1767225600.000000000")),
        ("2026-01-01T00:00Z", Some("1767225600.000000000")),
        ("2026-01-01T00Z", Some("1767225600.000000000")),
        ("2026-01-01T00:00:60Z", Some("1767225659.000000000")),
        ("2026-01-01T00:00:00,5Z", Some("1767225600.500000000")),
        (
            "2026-01-01T00:00:00.123456789Z",
            Some("1767225600.123456789"),
        ),
        ("2026-01-01T00:00:00+05:30", Some("1767205800.000000000")),
        ("2026-01-01T00:00:00+0530", Some("1767205800.000000000")),
        ("2026-01-01T00:00:00+05", Some("1767207600.000000000")),
        ("2026-01-01T00:00:00+05:30:15", Some("1767205785.000000000")),
        ("2026-01-01T00:00:00-00:00", Some("1767225600.000000000")),
        ("2026-01-01T00:00:00+24:00", Some("1767139200.000000000")),
        ("2026-01-01T00:00:00+25:59", Some("1767132060.000000000")),
        ("+002026-01-01T00:00:00Z", Some("1767225600.000000000")),
        ("-000001-01-01T00:00:00Z", Some("-62198755200.000000000")),
        ("0000-01-01T00:00:00Z", Some("-62167219200.000000000")),
        ("2026-01-01T00:00:00", None),
        ("2026-01-01", None),
        ("2026-01-01T00:00:61Z", None),
        ("2026-01-01T24:00:00Z", None),
        ("2026-01-01T1:00:00Z", None),
        ("2026-1-01T00:00:00Z", None),
        ("2026-02-29T00:00:00Z", None),
        ("2026-01-01T00:00:00.1234567890Z", None),
        ("2026-01-01T00:00:00.Z", None),
        ("2026-01-01T00:00:00+26:00", None),
        ("2026-01-01T00:00:00+05:60", None),
        ("-000000-01-01T00:00:00Z", None),
        (" 2026-01-01T00:00:00Z", None),
        ("2026-01-01T00:00:00Zx", None),
        ("", None),
    ];
    for &(text, want) in rows {
        let got = text.parse::<Timestamp>().ok().map(show);
        assert_eq!(got.as_deref(), want, "{text:?}");
    }
}

/// No prefix or one-byte change of a valid text can abort a reader.
#[test]
fn hostile_text_is_refused_not_fatal() {
    let base = "2026-01-01T00:00:00.5+05:30";
    for cut in 0..=base.len() {
        for extra in ["", "9", "-", "+", ":", "é", "\0"] {
            let text = format!("{}{extra}", base.get(..cut).unwrap());
            let _ = Timestamp::parse_flag_date(&text);
            let _ = Timestamp::parse_current_date_time(&text);
            let _ = text.parse::<Timestamp>();
        }
    }
}
