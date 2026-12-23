//! Reading a date the way semaphore does: the layouts of its date type (RFC 3339 with or without a zone, a date), the
//! extra forms its YAML reader takes for an unquoted timestamp, and plain RFC 3339 for `currentDateTime`. The layouts
//! are those of `sr_time`.
//! An instant is whole nanoseconds since the Unix epoch, in an `i128`.

use std::str::FromStr;

use sr_time::Timestamp;

/// A `currentDateTime` of a request, in nanoseconds since the epoch: RFC 3339 with a zone and nothing else, as
/// semaphore reads it. No range limit.
#[must_use]
pub fn parse_current_date_time(text: &str) -> Option<i128> {
    Timestamp::parse_current_date_time(text)
        .ok()
        .map(Timestamp::unix_nanos)
}

/// A date or date-time. A text without a zone is UTC; the machine zone is never read.
///
/// The instant is whole nanoseconds since the Unix epoch, as `i128`: semaphore reads the years 0000 to 9999, which is
/// wider than a signed 64-bit count of nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct UtcTime(i128);

impl UtcTime {
    /// The instant, in nanoseconds since the Unix epoch (UTC).
    #[must_use]
    pub const fn unix_nanos(self) -> i128 {
        self.0
    }
}

impl FromStr for UtcTime {
    type Err = crate::ScalarError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Timestamp::parse_flag_date(text)
            .map(|at| Self(at.unix_nanos()))
            .map_err(|_| crate::ScalarError::Date)
    }
}
