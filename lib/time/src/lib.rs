//! Instants, UTC civil time and the textual forms the relay reads and writes.

mod civil;
mod duration;
mod format;
mod instant;
mod parse;

pub use civil::Civil;
pub use duration::{format_duration, parse_duration, parse_positive_duration, DurationError};
pub use instant::Timestamp;

/// Why a date or an instant is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeError {
    /// Outside the years -9999 to 10000.
    OutOfRange,
    /// A date or time field that does not exist, such as 30 February or second 60.
    InvalidDate,
    /// The text is not of the form that is read.
    Syntax,
}

impl std::fmt::Display for TimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::OutOfRange => "time out of range",
            Self::InvalidDate => "no such date or time",
            Self::Syntax => "not a date or time",
        })
    }
}

impl std::error::Error for TimeError {}
