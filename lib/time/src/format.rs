//! Writers of instants, all in UTC.

use std::fmt;

use crate::{Civil, Timestamp};

pub(crate) const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
pub(crate) const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// Four digits; outside 0000 to 9999 a sign and six, as jiff writes it.
fn year(value: i32) -> String {
    if value < 0 {
        format!("-{:06}", value.unsigned_abs())
    } else if value > 9_999 {
        format!("+{value:06}")
    } else {
        format!("{value:04}")
    }
}

fn date(at: Civil) -> String {
    format!("{}-{:02}-{:02}", year(at.year()), at.month(), at.day())
}

fn date_time(at: Civil) -> String {
    format!(
        "{}T{:02}:{:02}:{:02}",
        date(at),
        at.hour(),
        at.minute(),
        at.second()
    )
}

/// RFC 3339 with `Z`; the fraction has as many digits as it needs, and none for a whole second.
impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let at = self.to_civil();
        f.write_str(&date_time(at))?;
        if at.nanosecond() != 0 {
            let digits = format!("{:09}", at.nanosecond());
            write!(f, ".{}", digits.trim_end_matches('0'))?;
        }
        f.write_str("Z")
    }
}

impl Timestamp {
    /// RFC 3339 with six digits of fraction, the time of a log line.
    #[must_use]
    pub fn rfc3339_micros(self) -> String {
        let at = self.to_civil();
        format!(
            "{}.{:06}Z",
            date_time(at),
            at.nanosecond().checked_div(1_000).unwrap_or(0)
        )
    }

    /// `2026-12-09T09`, the hour of a usage key.
    #[must_use]
    pub fn hour_bucket(self) -> String {
        let at = self.to_civil();
        format!("{}T{:02}", date(at), at.hour())
    }

    /// `2026-12-09`, the day of a usage key.
    #[must_use]
    pub fn day_bucket(self) -> String {
        date(self.to_civil())
    }

    /// The IMF-fixdate of an HTTP header: `Sun, 06 Nov 1994 08:49:37 GMT`.
    #[must_use]
    pub fn http_date(self) -> String {
        let at = self.to_civil();
        let weekday = usize::try_from(at.weekday())
            .ok()
            .and_then(|i| WEEKDAYS.get(i));
        let month = usize::from(at.month())
            .checked_sub(1)
            .and_then(|i| MONTHS.get(i));
        format!(
            "{}, {:02} {} {} {:02}:{:02}:{:02} GMT",
            weekday.copied().unwrap_or_default(),
            at.day(),
            month.copied().unwrap_or_default(),
            year(at.year()),
            at.hour(),
            at.minute(),
            at.second()
        )
    }

    /// `19941106T084937Z`, the date of a signed AWS request; its first eight bytes are the date of the scope.
    #[must_use]
    pub fn amz_date(self) -> String {
        let at = self.to_civil();
        format!(
            "{}{:02}{:02}T{:02}{:02}{:02}Z",
            year(at.year()),
            at.month(),
            at.day(),
            at.hour(),
            at.minute(),
            at.second()
        )
    }
}
