//! The OpenTelemetry adapter: OTLP traces behind the core's tracing port.

mod ids;
mod propagator;
mod resource;
pub mod sampler;
mod variables;

pub use ids::{new_span_id, new_trace_id, IdSource, SystemIds};
pub use propagator::{build_propagator, propagator_fields};
pub use resource::{build_resource, parse_resource_attributes};
pub use variables::{Variables, NAMES};

use std::collections::BTreeMap;
use std::time::Duration;

/// How long an export may take when no variable says: ten seconds (OpenTelemetry specification).
pub const DEFAULT_EXPORT_TIMEOUT: Duration = sr_otlp::env::DEFAULT_TIMEOUT;

/// The timeout of an export from the values of the two standard variables: whole milliseconds, the signal's one first;
/// a value that is not a positive integer is ignored.
#[must_use]
pub fn export_timeout(signal: Option<&str>, general: Option<&str>) -> Duration {
    [signal, general]
        .into_iter()
        .flatten()
        .filter_map(|text| text.trim().parse::<u64>().ok())
        .find(|millis| *millis > 0)
        .map_or(DEFAULT_EXPORT_TIMEOUT, Duration::from_millis)
}

/// Parse `OTEL_EXPORTER_OTLP_*HEADERS` (`key=value,key2=value2`): entries without `=` or with an empty key are skipped,
/// later entries of a key win.
#[must_use]
pub fn parse_headers(raw: &str) -> BTreeMap<String, String> {
    sr_otlp::env::parse_headers(raw)
}

/// The URL of an OTLP signal for a base endpoint; the query and the fragment are not sent.
#[must_use]
pub fn signal_url(base: &str, path: &str) -> String {
    sr_otlp::env::signal_url(base, path)
}
