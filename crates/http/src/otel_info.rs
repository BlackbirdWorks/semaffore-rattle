//! What `/info` says of OpenTelemetry: semaphore `model.OpenTelemetryInfo`.
//!
//! Same names and same omission rules (`omitempty` on the strings, `omitzero` on the signals; `enabled` and a signal's `exporter` and
//! `source` are always there). It holds no path, query, header or credential.

use sr_json::Writer;

/// One signal (traces or metrics) that is on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SignalInfo {
    /// `otlp`, or another exporter that `OTEL_*_EXPORTER` names.
    exporter: String,
    /// The protocol of the OTLP exporter; empty for another exporter.
    protocol: String,
    /// The host and port of the collector, nothing else.
    endpoint: String,
    /// The sampler of the traces that runs.
    sampler: String,
    /// Where the sampler comes from: `bootstrap`, `environment` or `default`.
    sampler_source: String,
    /// The sampler setting as it was written, when the sampler did not take it as it is (an unknown name, a bad ratio).
    sampler_configured: String,
    /// Where the exporter and the endpoint come from: `environment`, `bootstrap` or `default`.
    source: String,
}

/// The state of OpenTelemetry of the relay.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenTelemetryInfo {
    /// The traces, when they are on.
    traces: Option<SignalInfo>,
    /// The metrics, when they are on.
    metrics: Option<SignalInfo>,
    /// Why OpenTelemetry is off; empty when it is on.
    reason: String,
    /// The service name of the resource.
    service_name: String,
    /// Where the service name comes from: `bootstrap`, `environment` or `default`.
    service_name_source: String,
    /// The headers the propagator reads and writes.
    propagators: Vec<String>,
    /// Whether at least one signal is on.
    enabled: bool,
}

impl SignalInfo {
    /// A signal with its exporter, protocol and the place they come from (`environment`, `bootstrap` or `default`).
    ///
    /// ```
    /// use sr_http::otel_info::SignalInfo;
    ///
    /// let signal = SignalInfo::new("otlp", "http/protobuf", "default").with_endpoint("localhost:4318");
    /// assert_eq!(signal.endpoint(), "localhost:4318");
    /// ```
    #[must_use]
    pub fn new(exporter: &str, protocol: &str, source: &str) -> Self {
        Self {
            exporter: exporter.to_owned(),
            protocol: protocol.to_owned(),
            source: source.to_owned(),
            ..Self::default()
        }
    }

    /// The host and port of the collector: the caller passes nothing else of the URL.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    /// The sampler that runs, where it comes from, and the setting as written when it was not taken as it is (empty
    /// when it was).
    #[must_use]
    pub fn with_sampler(mut self, sampler: (String, String, String)) -> Self {
        (self.sampler, self.sampler_source, self.sampler_configured) = sampler;
        self
    }

    /// The exporter.
    #[must_use]
    pub fn exporter(&self) -> &str {
        &self.exporter
    }

    /// The protocol of the exporter.
    #[must_use]
    pub fn protocol(&self) -> &str {
        &self.protocol
    }

    /// The host and port of the collector.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The sampler that runs.
    #[must_use]
    pub fn sampler(&self) -> &str {
        &self.sampler
    }

    /// Where the sampler comes from.
    #[must_use]
    pub fn sampler_source(&self) -> &str {
        &self.sampler_source
    }

    /// The sampler setting as written, when the sampler did not take it as it is; empty otherwise.
    #[must_use]
    pub fn sampler_configured(&self) -> &str {
        &self.sampler_configured
    }

    /// Where the exporter and the endpoint come from.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }
}

impl OpenTelemetryInfo {
    /// OpenTelemetry is off, for `reason`.
    ///
    /// ```
    /// use sr_http::otel_info::OpenTelemetryInfo;
    ///
    /// let info = OpenTelemetryInfo::off("no endpoint or exporter configured");
    /// assert!(!info.enabled());
    /// assert_eq!(info.reason(), "no endpoint or exporter configured");
    /// ```
    #[must_use]
    pub fn off(reason: &str) -> Self {
        Self {
            reason: reason.to_owned(),
            ..Self::default()
        }
    }

    /// OpenTelemetry is on, with the service name of the resource, where it comes from, and the propagators.
    #[must_use]
    pub fn on(service: (String, &str), propagators: Vec<String>) -> Self {
        Self {
            service_name: service.0,
            service_name_source: service.1.to_owned(),
            propagators,
            enabled: true,
            ..Self::default()
        }
    }

    /// The traces signal, when it is on.
    #[must_use]
    pub fn with_traces(mut self, signal: SignalInfo) -> Self {
        self.traces = Some(signal);
        self
    }

    /// The metrics signal, when it is on.
    #[must_use]
    pub fn with_metrics(mut self, signal: SignalInfo) -> Self {
        self.metrics = Some(signal);
        self
    }

    /// The traces, when they are on.
    #[must_use]
    pub const fn traces(&self) -> Option<&SignalInfo> {
        self.traces.as_ref()
    }

    /// The metrics, when they are on.
    #[must_use]
    pub const fn metrics(&self) -> Option<&SignalInfo> {
        self.metrics.as_ref()
    }

    /// Why OpenTelemetry is off; empty when it is on.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }

    /// Whether at least one signal is on.
    #[must_use]
    pub const fn enabled(&self) -> bool {
        self.enabled
    }
}

fn text(out: &mut Writer, key: &str, value: &str) {
    out.key(key);
    out.string(value);
}

/// A member that is left out when empty (`omitempty`).
fn optional(out: &mut Writer, key: &str, value: &str) {
    if !value.is_empty() {
        text(out, key, value);
    }
}

impl SignalInfo {
    fn write(&self, out: &mut Writer) {
        out.begin_object();
        text(out, "exporter", &self.exporter);
        optional(out, "protocol", &self.protocol);
        optional(out, "endpoint", &self.endpoint);
        optional(out, "sampler", &self.sampler);
        optional(out, "samplerSource", &self.sampler_source);
        optional(out, "samplerConfigured", &self.sampler_configured);
        text(out, "source", &self.source);
        out.end_object();
    }
}

impl OpenTelemetryInfo {
    /// The object as semaphore writes it.
    pub(crate) fn write(&self, out: &mut Writer) {
        out.begin_object();
        for (key, signal) in [("traces", &self.traces), ("metrics", &self.metrics)] {
            if let Some(signal) = signal {
                out.key(key);
                signal.write(out);
            }
        }
        optional(out, "reason", &self.reason);
        optional(out, "serviceName", &self.service_name);
        optional(out, "serviceNameSource", &self.service_name_source);
        if !self.propagators.is_empty() {
            out.key("propagators");
            out.begin_array();
            for name in &self.propagators {
                out.string(name);
            }
            out.end_array();
        }
        out.key("enabled");
        out.bool(self.enabled);
        out.end_object();
    }
}
