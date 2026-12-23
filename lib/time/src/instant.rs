use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::TimeError;

const NANOS_PER_SECOND: i128 = 1_000_000_000;
const MIN_SECOND: i64 = -377_705_116_800;
const MAX_SECOND: i64 = 253_433_923_199;

/// An instant of the years -9999 to 10000, in seconds and nanoseconds since the Unix epoch.
///
/// The range covers every instant that a text of the years 0000 to 9999 names with any offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Timestamp {
    second: i64,
    nanos: u32,
}

impl Timestamp {
    /// The first instant of the range.
    pub const MIN: Self = Self {
        second: MIN_SECOND,
        nanos: 0,
    };
    /// The last instant of the range.
    pub const MAX: Self = Self {
        second: MAX_SECOND,
        nanos: 999_999_999,
    };
    /// 1970-01-01T00:00:00Z.
    pub const UNIX_EPOCH: Self = Self {
        second: 0,
        nanos: 0,
    };

    /// `nanos` after the whole second `second`.
    ///
    /// # Errors
    /// [`TimeError::OutOfRange`] if either part is out of range.
    pub fn new(second: i64, nanos: u32) -> Result<Self, TimeError> {
        if !(MIN_SECOND..=MAX_SECOND).contains(&second) || nanos > 999_999_999 {
            return Err(TimeError::OutOfRange);
        }
        Ok(Self { second, nanos })
    }

    /// The whole second `second`.
    ///
    /// # Errors
    /// [`TimeError::OutOfRange`].
    pub fn from_second(second: i64) -> Result<Self, TimeError> {
        Self::new(second, 0)
    }

    /// The instant that many nanoseconds after the epoch.
    ///
    /// # Errors
    /// [`TimeError::OutOfRange`].
    pub fn from_unix_nanos(nanos: i128) -> Result<Self, TimeError> {
        let second =
            i64::try_from(nanos.div_euclid(NANOS_PER_SECOND)).map_err(|_| TimeError::OutOfRange)?;
        let rest =
            u32::try_from(nanos.rem_euclid(NANOS_PER_SECOND)).map_err(|_| TimeError::OutOfRange)?;
        Self::new(second, rest)
    }

    /// The instant of a system time.
    ///
    /// # Errors
    /// [`TimeError::OutOfRange`].
    pub fn from_system_time(time: SystemTime) -> Result<Self, TimeError> {
        let nanos = match time.duration_since(UNIX_EPOCH) {
            Ok(after) => i128::try_from(after.as_nanos()),
            Err(before) => i128::try_from(before.duration().as_nanos()).map(i128::saturating_neg),
        };
        Self::from_unix_nanos(nanos.map_err(|_| TimeError::OutOfRange)?)
    }

    /// Nanoseconds since the epoch.
    #[must_use]
    pub fn unix_nanos(self) -> i128 {
        i128::from(self.second)
            .saturating_mul(NANOS_PER_SECOND)
            .saturating_add(i128::from(self.nanos))
    }

    /// The whole second at or before the instant.
    #[must_use]
    pub const fn unix_seconds(self) -> i64 {
        self.second
    }

    /// The seconds since the epoch, cut toward zero, as semaffore's `as_second` counts them.
    #[must_use]
    pub const fn as_second(self) -> i64 {
        if self.second < 0 && self.nanos > 0 {
            self.second.saturating_add(1)
        } else {
            self.second
        }
    }

    /// The nanoseconds past [`Self::unix_seconds`].
    #[must_use]
    pub const fn subsec_nanos(self) -> u32 {
        self.nanos
    }

    /// The instant `span` later, if it is in range.
    #[must_use]
    pub fn checked_add(self, span: Duration) -> Option<Self> {
        let span = i128::try_from(span.as_nanos()).ok()?;
        Self::from_unix_nanos(self.unix_nanos().checked_add(span)?).ok()
    }

    /// The instant `span` earlier, if it is in range.
    #[must_use]
    pub fn checked_sub(self, span: Duration) -> Option<Self> {
        let span = i128::try_from(span.as_nanos()).ok()?;
        Self::from_unix_nanos(self.unix_nanos().checked_sub(span)?).ok()
    }

    /// The time since `earlier`; none if `earlier` is the later one.
    #[must_use]
    pub fn duration_since(self, earlier: Self) -> Option<Duration> {
        let nanos = self.unix_nanos().checked_sub(earlier.unix_nanos())?;
        if nanos < 0 {
            return None;
        }
        let second = u64::try_from(nanos.div_euclid(NANOS_PER_SECOND)).ok()?;
        let rest = u32::try_from(nanos.rem_euclid(NANOS_PER_SECOND)).ok()?;
        Some(Duration::new(second, rest))
    }
}
