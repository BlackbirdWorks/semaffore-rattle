//! Howard Hinnant's `days_from_civil` and `civil_from_days`: proleptic Gregorian, no tables.

use crate::{TimeError, Timestamp};

const SECONDS_PER_DAY: i64 = 86_400;
const DAYS_PER_ERA: i64 = 146_097;
/// Days from 0000-03-01 to the epoch.
const EPOCH_SHIFT: i64 = 719_468;

/// A date and time of day in UTC, of the years -9999 to 10000. It always exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Civil {
    year: i32,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    nanosecond: u32,
}

fn is_leap(year: i32) -> bool {
    year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0)
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn days_from_civil(year: i32, month: u8, day: u8) -> i64 {
    // the year starts in March here, so that the leap day is its last
    let year = i64::from(year).saturating_sub(i64::from(month <= 2));
    let month = i64::from(month);
    let from_march = if month > 2 {
        month.saturating_sub(3)
    } else {
        month.saturating_add(9)
    };
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let day_of_year = from_march
        .saturating_mul(153)
        .saturating_add(2)
        .div_euclid(5)
        .saturating_add(i64::from(day))
        .saturating_sub(1);
    let day_of_era = of_era
        .saturating_mul(365)
        .saturating_add(of_era.div_euclid(4))
        .saturating_sub(of_era.div_euclid(100))
        .saturating_add(day_of_year);
    era.saturating_mul(DAYS_PER_ERA)
        .saturating_add(day_of_era)
        .saturating_sub(EPOCH_SHIFT)
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let shifted = days.saturating_add(EPOCH_SHIFT);
    let era = shifted.div_euclid(DAYS_PER_ERA);
    let day_of_era = shifted.rem_euclid(DAYS_PER_ERA);
    let of_era = day_of_era
        .saturating_sub(day_of_era.div_euclid(1_460))
        .saturating_add(day_of_era.div_euclid(36_524))
        .saturating_sub(day_of_era.div_euclid(146_096))
        .div_euclid(365);
    let day_of_year = day_of_era.saturating_sub(
        of_era
            .saturating_mul(365)
            .saturating_add(of_era.div_euclid(4))
            .saturating_sub(of_era.div_euclid(100)),
    );
    let from_march = day_of_year
        .saturating_mul(5)
        .saturating_add(2)
        .div_euclid(153);
    let day = day_of_year
        .saturating_sub(
            from_march
                .saturating_mul(153)
                .saturating_add(2)
                .div_euclid(5),
        )
        .saturating_add(1);
    let month = if from_march < 10 {
        from_march.saturating_add(3)
    } else {
        from_march.saturating_sub(9)
    };
    let year = era
        .saturating_mul(400)
        .saturating_add(of_era)
        .saturating_add(i64::from(month <= 2));
    (year, month, day)
}

/// The low part of a value that is known to be small.
fn small(value: i64) -> u8 {
    u8::try_from(value).unwrap_or(0)
}

impl Civil {
    /// Midnight at the start of a date.
    ///
    /// # Errors
    /// [`TimeError::OutOfRange`] for the year, [`TimeError::InvalidDate`] for a month or day that does not exist.
    pub fn new(year: i32, month: u8, day: u8) -> Result<Self, TimeError> {
        if !(-9_999..=10_000).contains(&year) {
            return Err(TimeError::OutOfRange);
        }
        if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
            return Err(TimeError::InvalidDate);
        }
        Ok(Self {
            year,
            month,
            day,
            hour: 0,
            minute: 0,
            second: 0,
            nanosecond: 0,
        })
    }

    /// The same date at a time of day. There is no leap second.
    ///
    /// # Errors
    /// [`TimeError::InvalidDate`].
    pub fn with_time(
        self,
        hour: u8,
        minute: u8,
        second: u8,
        nanosecond: u32,
    ) -> Result<Self, TimeError> {
        if hour > 23 || minute > 59 || second > 59 || nanosecond > 999_999_999 {
            return Err(TimeError::InvalidDate);
        }
        Ok(Self {
            hour,
            minute,
            second,
            nanosecond,
            ..self
        })
    }

    /// The year.
    #[must_use]
    pub const fn year(self) -> i32 {
        self.year
    }

    /// The month, 1 to 12.
    #[must_use]
    pub const fn month(self) -> u8 {
        self.month
    }

    /// The day of the month, from 1.
    #[must_use]
    pub const fn day(self) -> u8 {
        self.day
    }

    /// The hour, 0 to 23.
    #[must_use]
    pub const fn hour(self) -> u8 {
        self.hour
    }

    /// The minute, 0 to 59.
    #[must_use]
    pub const fn minute(self) -> u8 {
        self.minute
    }

    /// The second, 0 to 59.
    #[must_use]
    pub const fn second(self) -> u8 {
        self.second
    }

    /// The nanoseconds of the second.
    #[must_use]
    pub const fn nanosecond(self) -> u32 {
        self.nanosecond
    }

    /// The instant of this date and time in UTC.
    #[must_use]
    pub fn to_timestamp(self) -> Timestamp {
        let second = days_from_civil(self.year, self.month, self.day)
            .saturating_mul(SECONDS_PER_DAY)
            .saturating_add(i64::from(self.hour).saturating_mul(3_600))
            .saturating_add(i64::from(self.minute).saturating_mul(60))
            .saturating_add(i64::from(self.second));
        // every `Civil` is in the range of `Timestamp`
        Timestamp::new(second, self.nanosecond).unwrap_or_default()
    }

    /// 0 for Sunday to 6 for Saturday.
    pub(crate) fn weekday(self) -> i64 {
        // 1970-01-01 was a Thursday
        days_from_civil(self.year, self.month, self.day)
            .saturating_add(4)
            .rem_euclid(7)
    }
}

impl Timestamp {
    /// The UTC date and time of the instant.
    #[must_use]
    pub fn to_civil(self) -> Civil {
        let second_of_day = self.unix_seconds().rem_euclid(SECONDS_PER_DAY);
        let (year, month, day) = civil_from_days(self.unix_seconds().div_euclid(SECONDS_PER_DAY));
        Civil {
            year: i32::try_from(year).unwrap_or(0),
            month: small(month),
            day: small(day),
            hour: small(second_of_day.div_euclid(3_600)),
            minute: small(second_of_day.div_euclid(60).rem_euclid(60)),
            second: small(second_of_day.rem_euclid(60)),
            nanosecond: self.subsec_nanos(),
        }
    }
}
