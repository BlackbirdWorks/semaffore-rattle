//! YAML document model of semaffore: the bootstrap file, flag set files, flag files and segments files of
//! semaphore, read into typed structs. JSON and TOML forms are refused.

// TODO: remove with the bootstrap slice, which uses the rest.
#![allow(dead_code, unused_imports)]

mod apikey;
mod bootstrap;
mod date;
mod de;
mod error;
mod flags;
mod scalar;
mod segments;
mod spanattr;
mod value;

pub use apikey::{constant_time_eq, ApiKey};
pub use bootstrap::valid_name;
pub use date::{parse_current_date_time, UtcTime};
pub use error::{ConfigError, Location, ReadFault, YamlError};
pub use flags::{
    Experimentation, Flag, FlagSpanAttributes, Flags, OnError, ProgressiveRollout,
    ProgressiveRolloutStep, Rule, ScheduledStep, UnknownKeys, Variations,
};
pub use scalar::{ByteSize, DelayOrZero, Duration, ScalarError};
pub use segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
pub use spanattr::{check_header_name, check_span_header, SpanHeaderError};
pub use value::{Mapping, Number, Value};

/// Refuse a JSON or TOML object key; only `.yaml` and `.yml` are read.
///
/// # Errors
/// [`ConfigError::NotSupported`] for any other extension.
pub fn require_yaml(key: &str) -> Result<(), ConfigError> {
    let extension = std::path::Path::new(key)
        .extension()
        .and_then(std::ffi::OsStr::to_str);
    if extension.is_some_and(|e| e.eq_ignore_ascii_case("yaml") || e.eq_ignore_ascii_case("yml")) {
        Ok(())
    } else {
        Err(ConfigError::NotSupported {
            key: format!("{key} (only YAML is read)"),
        })
    }
}
