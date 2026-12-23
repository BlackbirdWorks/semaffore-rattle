//! What the tracer is built from.

use std::time::Duration;

use sr_config::{Sampler, Tracing};

use crate::Variables;

/// What the SDK read from the environment by itself: `OTEL_BSP_*` and `OTEL_SPAN_*_COUNT_LIMIT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SdkSettings {
    max_queue_size: usize,
    max_export_batch_size: usize,
    schedule_delay: Duration,
    max_attributes: u32,
    max_events: u32,
    max_links: u32,
    metric_interval: Duration,
}

impl Default for SdkSettings {
    fn default() -> Self {
        Self::read(|_| None)
    }
}

impl SdkSettings {
    /// Read the variables through `lookup`; one that is no number is ignored.
    #[must_use]
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let size = |name: &str, default: usize| {
            lookup(name).and_then(|v| v.parse().ok()).unwrap_or(default)
        };
        let count = |name: &str| lookup(name).and_then(|v| v.parse().ok()).unwrap_or(128);
        let max_queue_size = size("OTEL_BSP_MAX_QUEUE_SIZE", 2048);
        Self {
            max_queue_size,
            max_export_batch_size: size("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", 512)
                .min(max_queue_size)
                .max(1),
            schedule_delay: lookup("OTEL_BSP_SCHEDULE_DELAY")
                .and_then(|v| v.parse().ok())
                .map_or(Duration::from_secs(5), Duration::from_millis),
            max_attributes: count("OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT"),
            max_events: count("OTEL_SPAN_EVENT_COUNT_LIMIT"),
            max_links: count("OTEL_SPAN_LINK_COUNT_LIMIT"),
            // zero would collect without end
            metric_interval: lookup("OTEL_METRIC_EXPORT_INTERVAL")
                .and_then(|v| v.parse().ok())
                .filter(|millis| *millis > 0)
                .map_or(Duration::from_secs(60), Duration::from_millis),
        }
    }

    /// Spans that may wait for export.
    #[must_use]
    pub const fn max_queue_size(&self) -> usize {
        self.max_queue_size
    }

    /// Spans in one request.
    #[must_use]
    pub const fn max_export_batch_size(&self) -> usize {
        self.max_export_batch_size
    }

    /// The longest a span waits.
    #[must_use]
    pub const fn schedule_delay(&self) -> Duration {
        self.schedule_delay
    }

    /// The time between two collections of the metrics.
    #[must_use]
    pub const fn metric_interval(&self) -> Duration {
        self.metric_interval
    }

    /// Attributes, events and links of one span.
    #[must_use]
    pub const fn span_limits(&self) -> (u32, u32, u32) {
        (self.max_attributes, self.max_events, self.max_links)
    }
}

/// What the tracer is built from.
#[derive(Debug, Clone)]
pub struct Settings {
    /// `observability.tracing.otlpEndpoint`; none: `OTEL_EXPORTER_OTLP_ENDPOINT` applies.
    pub endpoint: Option<String>,
    /// `observability.tracing.serviceName`; none: `OTEL_SERVICE_NAME`, then `semaffore`.
    pub service_name: Option<String>,
    /// `observability.tracing.sampler`; none: `OTEL_TRACES_SAMPLER`, then `parentbased_always_on`.
    pub sampler: Option<Sampler>,
    /// `observability.tracing.skipPaths`.
    pub skip_paths: Vec<String>,
    /// `observability.tracing.trustedCaller`.
    pub trusted_caller: bool,
    /// The version of the relay, reported as `service.version`.
    pub version: String,
    /// The PEM of an extra CA certificate for an `https` collector (`OTEL_EXPORTER_OTLP_CERTIFICATE`, read by the
    /// caller); none: the system roots only.
    pub ca_pem: Option<Vec<u8>>,
    /// The `OTEL_*` variables, read once by the caller.
    pub variables: Variables,
    /// The variables of the SDK itself.
    pub sdk: SdkSettings,
}

impl Settings {
    /// The settings of the `tracing` block (an absent block is the default one).
    #[must_use]
    pub fn from_bootstrap(tracing: Option<&Tracing>, version: &str, variables: Variables) -> Self {
        let filled = |text: &Option<String>| text.clone().filter(|t| !t.is_empty());
        Self {
            endpoint: tracing.and_then(|t| filled(&t.otlp_endpoint)),
            service_name: tracing.and_then(|t| filled(&t.service_name)),
            sampler: tracing.and_then(|t| t.sampler),
            skip_paths: tracing.map(|t| t.skip_paths.clone()).unwrap_or_default(),
            trusted_caller: tracing.is_some_and(|t| t.trusted_caller),
            version: version.to_owned(),
            ca_pem: None,
            variables,
            sdk: SdkSettings::default(),
        }
    }
}

/// Whether a signal is on (Go `signalOn`): `OTEL_SDK_DISABLED` not `true`, the exporter variable of the signal not
/// `none`, and an endpoint or an exporter variable set.
#[must_use]
pub fn signal_on(
    tracing: Option<&Tracing>,
    variables: &Variables,
    (endpoint_var, exporter_var): (&str, &str),
) -> bool {
    if variables
        .get("OTEL_SDK_DISABLED")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        return false;
    }
    let exporter = variables.get(exporter_var);
    exporter != Some("none")
        && (tracing.is_some_and(|t| t.otlp_endpoint.as_ref().is_some_and(|e| !e.is_empty()))
            || variables.get("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
            || variables.get(endpoint_var).is_some()
            || exporter.is_some())
}

/// Whether tracing is on (Go `Enabled`).
#[must_use]
pub fn enabled(tracing: Option<&Tracing>, variables: &Variables) -> bool {
    signal_on(
        tracing,
        variables,
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_TRACES_EXPORTER"),
    )
}
