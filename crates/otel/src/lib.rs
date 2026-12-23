//! The OpenTelemetry adapter: OTLP traces behind the core's tracing port, and process and runtime metrics.

mod client;
mod export;
pub mod export_state;
mod histogram;
mod ids;
mod metrics;
mod proc;
mod processor;
mod propagator;
mod resource;
pub mod sampler;
mod settings;
mod shutdown;
mod tracer;
mod userinfo;
mod variables;

pub use export::{
    encode, EventData, ExportFailed, ExportFuture, InMemorySpanExporter, SpanData, SpanExport,
    SpanSink,
};
pub use ids::{new_span_id, new_trace_id, IdSource, SystemIds};
pub use metrics::{
    encode_metrics, metrics_enabled, otlp_metric_exporter, InMemoryMetricExporter, MetricExport,
    MetricsData, RuntimeMetrics,
};
pub use proc::{cpu_seconds, status as process_status, ticks_to_f64, Status as ProcessStatus};
pub use propagator::{build_propagator, propagator_fields};
pub use resource::{build_resource, parse_resource_attributes};
pub use settings::{enabled, signal_on, SdkSettings, Settings};
pub use shutdown::{shutdown_bounded, shutdown_pair, ShutdownOutcome, SignalShutdown};
pub use tracer::{otlp_exporter, Env, OtelTracer};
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

/// What a failed exporter build says: the endpoint can carry a user name, a password or a token, so it is never shown.
const BUILD_FAILED: &str =
    "the endpoint is not usable (check the endpoint and its variables; the value is not shown)";

/// Why the OpenTelemetry setup failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum OtelError {
    /// The OTLP exporter could not be built.
    Exporter(&'static str),
}

impl OtelError {
    const fn endpoint() -> Self {
        Self::Exporter(BUILD_FAILED)
    }

    const fn client(with_ca: bool) -> Self {
        Self::Exporter(if with_ca {
            "the CA certificate is not valid PEM"
        } else {
            "building the HTTP client failed"
        })
    }
}

impl std::fmt::Display for OtelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exporter(why) => write!(f, "building the OTLP exporter: {why}"),
        }
    }
}

impl std::error::Error for OtelError {}

/// Why shutting down a telemetry signal failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShutdownError {
    /// Flushing or stopping failed.
    Provider(String),
}

impl std::fmt::Display for ShutdownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Provider(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for ShutdownError {}
