//! Proleptic Gregorian conversion.
#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_time::{Civil, TimeError, Timestamp};

struct Row {
    name: &'static str,
    second: i64,
    date: (i32, u8, u8),
    time: (u8, u8, u8),
}

const fn row(name: &'static str, second: i64, date: (i32, u8, u8), time: (u8, u8, u8)) -> Row {
    Row {
        name,
        second,
        date,
        time,
    }
}

/// Cross-checked with `date -u -d @N`; the two range ends lie past what `date` prints.
const ROWS: &[Row] = &[
    row("epoch", 0, (1970, 1, 1), (0, 0, 0)),
    row("one after", 1, (1970, 1, 1), (0, 0, 1)),
    row("one before", -1, (1969, 12, 31), (23, 59, 59)),
    row("day before", -86_400, (1969, 12, 31), (0, 0, 0)),
    row("leap 2000", 951_782_400, (2000, 2, 29), (0, 0, 0)),
    row("after leap 2000", 951_868_800, (2000, 3, 1), (0, 0, 0)),
    row("leap 2024", 1_709_164_800, (2024, 2, 29), (0, 0, 0)),
    row("1900 no leap", -2_203_977_600, (1900, 2, 28), (0, 0, 0)),
    row("1900 march", -2_203_891_200, (1900, 3, 1), (0, 0, 0)),
    row("2100 no leap", 4_107_456_000, (2100, 2, 28), (0, 0, 0)),
    row("2100 march", 4_107_542_400, (2100, 3, 1), (0, 0, 0)),
    row("1900 start", -2_208_988_800, (1900, 1, 1), (0, 0, 0)),
    row("year end", 1_767_225_599, (2025, 12, 31), (23, 59, 59)),
    row("year start", 1_767_225_600, (2026, 1, 1), (0, 0, 0)),
    row("year zero", -62_167_219_200, (0, 1, 1), (0, 0, 0)),
    row(
        "year minus one",
        -62_167_219_201,
        (-1, 12, 31),
        (23, 59, 59),
    ),
    row("past i32", 2_147_483_648, (2038, 1, 19), (3, 14, 8)),
    row("before i32", -2_147_483_649, (1901, 12, 13), (20, 45, 51)),
    row("range start", -377_705_116_800, (-9999, 1, 1), (0, 0, 0)),
    row("range end", 253_433_923_199, (10_000, 12, 31), (23, 59, 59)),
];

#[test]
fn epoch_and_civil_agree() {
    for r in ROWS {
        let at = Timestamp::from_second(r.second).unwrap();
        let civil = at.to_civil();
        assert_eq!(
            (civil.year(), civil.month(), civil.day()),
            r.date,
            "{}",
            r.name
        );
        assert_eq!(
            (civil.hour(), civil.minute(), civil.second()),
            r.time,
            "{}",
            r.name
        );
        let back = Civil::new(r.date.0, r.date.1, r.date.2)
            .and_then(|c| c.with_time(r.time.0, r.time.1, r.time.2, 0))
            .unwrap();
        assert_eq!(back.to_timestamp(), at, "{}", r.name);
    }
}

#[test]
fn nanoseconds_survive() {
    let at = Timestamp::new(-1, 123_456_789).unwrap();
    assert_eq!(at.to_civil().nanosecond(), 123_456_789);
    assert_eq!(at.to_civil().to_timestamp(), at);
}

#[test]
fn refused_fields() {
    let dates: &[(&str, i32, u8, u8, TimeError)] = &[
        ("month zero", 2026, 0, 1, TimeError::InvalidDate),
        ("month 13", 2026, 13, 1, TimeError::InvalidDate),
        ("day zero", 2026, 1, 0, TimeError::InvalidDate),
        ("day 32", 2026, 1, 32, TimeError::InvalidDate),
        ("april 31", 2026, 4, 31, TimeError::InvalidDate),
        ("2025 leap", 2025, 2, 29, TimeError::InvalidDate),
        ("1900 leap", 1900, 2, 29, TimeError::InvalidDate),
        ("2100 leap", 2100, 2, 29, TimeError::InvalidDate),
        ("year below", -10_000, 12, 31, TimeError::OutOfRange),
        ("year above", 10_001, 1, 1, TimeError::OutOfRange),
        ("i32 low", i32::MIN, 1, 1, TimeError::OutOfRange),
        ("i32 high", i32::MAX, 1, 1, TimeError::OutOfRange),
    ];
    for &(name, y, m, d, want) in dates {
        assert_eq!(Civil::new(y, m, d), Err(want), "{name}");
    }
    let day = Civil::new(2026, 1, 1).unwrap();
    let times: &[(&str, u8, u8, u8, u32)] = &[
        ("hour 24", 24, 0, 0, 0),
        ("minute 60", 0, 60, 0, 0),
        ("second 60", 0, 0, 60, 0),
        ("nanos", 0, 0, 0, 1_000_000_000),
    ];
    for &(name, h, m, s, n) in times {
        assert_eq!(
            day.with_time(h, m, s, n),
            Err(TimeError::InvalidDate),
            "{name}"
        );
    }
}

/// Every day of 1600..=2400: the date after a date is one day later and reads back.
#[test]
fn every_day_from_1600_to_2400() {
    let mut want = Civil::new(1600, 1, 1).unwrap().to_timestamp().as_second();
    let mut days = 0_u32;
    for year in 1600..=2400 {
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        for month in 1..=12_u8 {
            let length = match month {
                2 if leap => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            for day in 1..=length {
                let at = Civil::new(year, month, day).unwrap().to_timestamp();
                assert_eq!(at.as_second(), want, "{year}-{month}-{day}");
                let back = at.to_civil();
                assert_eq!((back.year(), back.month(), back.day()), (year, month, day));
                want += 86_400;
                days += 1;
            }
            assert_eq!(
                Civil::new(year, month, length + 1),
                Err(TimeError::InvalidDate)
            );
        }
    }
    // two full 400-year cycles and the leap year 2400
    assert_eq!(days, 2 * 146_097 + 366);
}
