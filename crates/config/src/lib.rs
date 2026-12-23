//! YAML document model of semaffore: the bootstrap file, flag set files, flag files and segments files of
//! semaphore, read into typed structs. JSON and TOML forms are refused.

mod apikey;
mod bootstrap;
mod connection;
mod date;
mod de;
mod error;
mod flags;
mod ignored;
mod overrides;
mod rules;
mod scalar;
mod segments;
mod setfile;
mod spanattr;
mod value;

pub use apikey::{constant_time_eq, ApiKey};
pub use bootstrap::{
    valid_name, AdminKey, Auth, Bootstrap, ChecksumMode, ConfigSync, Credentials, CredentialsKind,
    DefaultFlagSet, Evaluation, EvaluationEndpoints, Exporter, ExporterKind, ExporterRetry,
    FlagEntry, FlagSetSource, FlagSets, Listener, LogFormat, LogLevel, Logging, LruSettings,
    Metrics, Normalize, Observability, OnExhausted, Ops, OverflowPolicy, Pipelining, Pprof,
    Protocol, RedisFlagFile, Retry, Role, Sampler, Secret, SegmentResolver, SegmentTuning,
    Segments, SelfSigned, Server, Shutdown, SpanAttributes, Startup, StoreRetry, StoreSentinel,
    StoreTls, Timeouts, Tls, Tracing, ValkeyTimeouts, CONFIG_SYNC_WAIT,
    DEFAULT_CONFIG_SYNC_MIN_INTERVAL, MIN_POLL_INTERVAL, VERSION,
};
pub use connection::{
    semaphore_serves, Connection, FileConnection, S3Connection, Serves, ValkeyConnection,
};
pub use date::{parse_current_date_time, UtcTime};
pub use error::{ConfigError, Location, ReadFault, YamlError};
pub use flags::{
    Experimentation, Flag, Flags, OnError, ProgressiveRollout, ProgressiveRolloutStep, Rule,
    ScheduledStep, UnknownKeys, Variations,
};
pub use ignored::{IgnoredKey, Unread};
pub use overrides::{Given, Overrides, DEFAULT_API_ADDRESS};
pub use scalar::{ByteSize, DelayOrZero, Duration, ScalarError};
pub use segments::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentLru, SegmentOnError, SegmentVersion,
    SegmentsDocument,
};
pub use setfile::{Entry, FlagSet, FlagSetDocument, SetFile};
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
