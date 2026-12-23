//! The tracer: Go `OtelService.InitTracing` and the server span of the tracing middleware.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sr_core::ratelimit::{Elapsed, Monotonic};
use sr_core::trace::{
    Attr, Component, Parent, ServerStart, Span, SpanEnd, SpanKind as PortKind, SpanLink, Trace,
    Tracer,
};
use sr_httpclient::{Config, HttpClient, HttpSend};
use sr_log::Logger;
use sr_otlp::common::{KeyValue, Value};
use sr_otlp::env::Signal;
use sr_otlp::propagation::Propagators;
use sr_otlp::sampler::SamplerChoice;
use sr_otlp::span::{SpanContext, SpanId, TraceId, SAMPLED};
use sr_otlp::trace::{SpanKind, Status};
use sr_rt::{Handle, Timer};
use sr_tls::{ClientSettings, Rustls, TlsBackend, Version};

use crate::client::{Client, Endpoint, OtlpSpanExporter};
use crate::export::{EventData, SpanData, SpanExport, SpanSink};
use crate::export_state::{Observed, StateSpanExporter};
use crate::histogram::Durations;
use crate::ids::{new_span_id, new_trace_id, IdSource, SystemIds};
use crate::metrics::RuntimeMetrics;
use crate::processor::Batch;
use crate::settings::{SdkSettings, Settings};
use crate::userinfo::Target;
use crate::{build_propagator, build_resource, OtelError, ShutdownError, Variables};

const WORK: &str = "semaphore.work";
const COMPONENT: &str = "semaphore.component";
const SCOPE: &str = "semaphore";
const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";

/// What the caller hands in: where tasks run, the clock of waits and the log.
#[derive(Clone)]
pub struct Env {
    /// Runs the export task.
    pub handle: Handle,
    /// Times exports and the shutdown bound.
    pub timer: Arc<dyn Timer>,
    /// Takes the state lines.
    pub log: Logger,
}

enum Processor {
    Simple(Arc<dyn SpanSink>),
    Batch(Batch),
}

/// What the duration of a request is recorded with.
struct ServerMetric {
    durations: Arc<Durations>,
    clock: Arc<dyn Elapsed>,
    started: Duration,
    attributes: Vec<KeyValue>,
}

impl ServerMetric {
    fn record(mut self, status: Option<u16>) {
        let took = self.clock.elapsed().saturating_sub(self.started);
        if let Some(code) = status {
            let number = Value::Int(i64::from(code));
            self.attributes
                .push(KeyValue::new("http.response.status_code", number));
            if code >= 500 || !(100..600).contains(&code) {
                let text = Value::String(code.to_string());
                self.attributes.push(KeyValue::new("error.type", text));
            }
        }
        self.durations.record(took, self.attributes);
    }
}

struct Core {
    processor: Processor,
    sampler: SamplerChoice,
    limits: (u32, u32, u32),
    ids: Arc<dyn IdSource>,
    stopped: std::sync::atomic::AtomicBool,
}

/// The exact paths and the prefixes (`/internal/*`) that start no trace (Go `tracing.NewPathSet`).
#[derive(Debug, Default)]
struct SkipPaths {
    exact: Vec<String>,
    prefixes: Vec<String>,
}

impl SkipPaths {
    fn new(entries: &[String]) -> Self {
        let mut set = Self::default();
        for entry in entries {
            match entry.strip_suffix('*') {
                Some(prefix) => set.prefixes.push(prefix.to_owned()),
                None => set.exact.push(entry.clone()),
            }
        }
        set
    }

    fn matches(&self, path: &str) -> bool {
        self.exact.iter().any(|e| e == path)
            || self.prefixes.iter().any(|p| path.starts_with(p.as_str()))
    }
}

/// The OTLP tracer.
pub struct OtelTracer {
    core: Arc<Core>,
    timer: Arc<dyn Timer>,
    propagator: Propagators,
    export_timeout: Duration,
    trusted: bool,
    skip: SkipPaths,
    durations: Option<Arc<Durations>>,
    clock: Arc<dyn Elapsed>,
}

impl std::fmt::Debug for OtelTracer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtelTracer")
            .field("export_timeout", &self.export_timeout)
            .field("trusted", &self.trusted)
            .field("skip", &self.skip)
            .finish_non_exhaustive()
    }
}

/// The URL that is posted to, as the exporter of the SDK resolves it: `None` for one that builds and then fails every
/// request.
fn resolve_target(
    file: Option<&str>,
    signal: Signal,
    variables: &Variables,
    log: &Logger,
) -> Result<Option<Target>, OtelError> {
    use sr_otlp::env::{signal_endpoint, usable_endpoint};
    let refused = || OtelError::endpoint();
    if file.is_some_and(|e| usable_endpoint(Some(e)).is_none()) {
        log.at("semaffore_otel").warn(
            "observability.tracing.otlpEndpoint is not a URL (host:port needs the gRPC protocol, which this relay does not speak): the default OTLP endpoint is used",
            &[],
        );
    }
    let url = match signal_endpoint(file, signal, variables) {
        Some(url) => url,
        // what is left in the variables is no URL: the SDK reads them itself
        None => {
            let name = match signal {
                Signal::Traces => "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                Signal::Metrics => "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            };
            if let Some(own) = variables.get(name) {
                let authority = own.bytes().all(|b| b.is_ascii_graphic() && b != b'/');
                return if authority { Ok(None) } else { Err(refused()) };
            }
            if variables.get("OTEL_EXPORTER_OTLP_ENDPOINT").is_some() {
                return Err(refused());
            }
            format!("http://localhost:4318/{}", signal.path())
        }
    };
    Target::parse(&url).map(Some).ok_or_else(refused)
}

/// The HTTP client of both exporters: rustls with the system roots, plus the CA certificate of the settings.
pub(crate) fn http_client(settings: &Settings, env: &Env) -> Result<Arc<dyn HttpSend>, OtelError> {
    let ca = settings.ca_pem.as_deref().unwrap_or_default();
    let tls = Rustls
        .client(&ClientSettings::new(true, ca, &[], Version::Tls13))
        .map_err(|_| OtelError::client(!ca.is_empty()))?;
    Ok(Arc::new(HttpClient::new(
        env.handle.clone(),
        Arc::clone(&env.timer),
        Some(tls),
        Config::default(),
    )))
}

/// The sender of one signal to its endpoint, and what it sees of each answer.
pub(crate) fn otlp_client(
    settings: &Settings,
    env: &Env,
    http: Arc<dyn HttpSend>,
    signal: Signal,
) -> Result<(Client, Arc<Observed>), OtelError> {
    let target = resolve_target(
        settings.endpoint.as_deref(),
        signal,
        &settings.variables,
        &env.log,
    )?;
    let observed = Arc::new(Observed::default());
    let client = Client {
        http,
        endpoint: Endpoint {
            target,
            headers: sr_otlp::env::export_headers(signal, &settings.variables),
            timeout: sr_otlp::env::timeout(signal, &settings.variables),
        },
        timer: Arc::clone(&env.timer),
        observed: Arc::clone(&observed),
    };
    Ok((client, observed))
}

/// The OTLP/HTTP exporter of the traces over `http`, without batches and state lines, and what it sees of each answer.
///
/// # Errors
/// [`OtelError::Exporter`] when the endpoint cannot be used.
pub fn otlp_exporter(
    settings: &Settings,
    env: &Env,
    http: Arc<dyn HttpSend>,
) -> Result<(Arc<dyn SpanExport>, Arc<Observed>), OtelError> {
    let (client, observed) = otlp_client(settings, env, http, Signal::Traces)?;
    let exporter = OtlpSpanExporter {
        client,
        resource: build_resource(
            settings.service_name.as_deref(),
            &settings.version,
            &settings.variables,
        ),
    };
    Ok((Arc::new(exporter), observed))
}

impl OtelTracer {
    /// The tracer that exports over OTLP/HTTP (protobuf) in batches.
    ///
    /// # Errors
    /// [`OtelError::Exporter`] when the exporter cannot be built.
    pub fn otlp(settings: &Settings, env: &Env) -> Result<Self, OtelError> {
        let http = http_client(settings, env)?;
        let (exporter, observed) = otlp_exporter(settings, env, http)?;
        let exporter = StateSpanExporter::with_clock(
            exporter,
            observed,
            Arc::new(Monotonic::start()),
            &env.log,
        );
        let mut tracer = Self::with_exporter(settings, env, Arc::new(exporter));
        tracer.export_timeout = sr_otlp::env::timeout(Signal::Traces, &settings.variables);
        Ok(tracer)
    }

    /// The tracer that batches for an exporter of the caller's choice.
    #[must_use]
    pub fn with_exporter(settings: &Settings, env: &Env, exporter: Arc<dyn SpanExport>) -> Self {
        let batch = Batch::start(&env.handle, Arc::clone(&env.timer), exporter, &settings.sdk);
        Self::build(settings, env, Processor::Batch(batch))
    }

    /// The tracer that hands each span over as it ends (a test reads them right after the request).
    #[must_use]
    pub fn with_simple_exporter(settings: &Settings, env: &Env, sink: Arc<dyn SpanSink>) -> Self {
        Self::build(settings, env, Processor::Simple(sink))
    }

    fn build(settings: &Settings, env: &Env, processor: Processor) -> Self {
        let sampler = crate::sampler::resolve(
            settings.sampler,
            settings.variables.get("OTEL_TRACES_SAMPLER"),
            settings.variables.get("OTEL_TRACES_SAMPLER_ARG"),
        )
        .unwrap_or_default();
        Self {
            core: Arc::new(Core {
                processor,
                sampler,
                limits: SdkSettings::span_limits(&settings.sdk),
                ids: Arc::new(SystemIds),
                stopped: std::sync::atomic::AtomicBool::new(false),
            }),
            timer: Arc::clone(&env.timer),
            propagator: build_propagator(settings.variables.get("OTEL_PROPAGATORS"), &env.log),
            export_timeout: crate::DEFAULT_EXPORT_TIMEOUT,
            trusted: settings.trusted_caller,
            skip: SkipPaths::new(&settings.skip_paths),
            durations: None,
            clock: Arc::new(Monotonic::start()),
        }
    }

    /// Record `http.server.request.duration` into the metrics of `metrics`.
    #[must_use]
    pub fn with_meter_provider(mut self, metrics: &RuntimeMetrics) -> Self {
        self.durations = Some(metrics.durations());
        self
    }

    /// Measure the durations of requests with `clock`.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Elapsed>) -> Self {
        self.clock = clock;
        self
    }

    /// The export timeout of the OTLP exporter.
    #[must_use]
    pub const fn export_timeout(&self) -> Duration {
        self.export_timeout
    }

    /// The sorted header field names of the configured propagator.
    #[must_use]
    pub fn propagator_fields(&self) -> Vec<String> {
        self.propagator
            .fields()
            .into_iter()
            .map(str::to_owned)
            .collect()
    }

    /// Spans that found the queue full.
    #[must_use]
    pub fn dropped_spans(&self) -> u64 {
        match &self.core.processor {
            Processor::Batch(batch) => batch.dropped(),
            Processor::Simple(_) => 0,
        }
    }

    /// Flush the spans that are queued and stop the exporter, within `bound`.
    ///
    /// # Errors
    /// [`ShutdownError::Provider`]: the flush ran out of time, or the tracer was shut down before.
    pub async fn shutdown(&self, bound: Duration) -> Result<(), ShutdownError> {
        let already = || ShutdownError::Provider("Shutdown already invoked".to_owned());
        if self
            .core
            .stopped
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(already());
        }
        match &self.core.processor {
            Processor::Simple(_) => Ok(()),
            Processor::Batch(batch) => match batch.shutdown(&*self.timer, bound).await {
                Some(true) => Ok(()),
                Some(false) => Err(ShutdownError::Provider(format!(
                    "Operation failed: Shutdown errors: [Timeout({bound:?})]"
                ))),
                None => Err(already()),
            },
        }
    }
}

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_nanos()).ok())
        .unwrap_or(0)
}

/// What a new span is started with.
struct Start {
    name: String,
    kind: SpanKind,
    scope: &'static str,
    attributes: Vec<KeyValue>,
    links: Vec<SpanContext>,
    parent: Option<SpanContext>,
}

/// Keep at most `limit` items and count the rest.
fn capped<T>(mut items: Vec<T>, limit: u32) -> (Vec<T>, u32) {
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let over = items.len().saturating_sub(limit);
    items.truncate(limit);
    (items, u32::try_from(over).unwrap_or(u32::MAX))
}

impl Core {
    fn start(self: &Arc<Self>, start: Start) -> Box<OtelSpan> {
        let parent = start.parent.filter(SpanContext::is_valid);
        let ids = parent
            .as_ref()
            .map_or_else(|| new_trace_id(&*self.ids), |p| Some(p.trace_id()))
            .zip(new_span_id(&*self.ids));
        let (trace_id, span_id) = ids.unwrap_or((TraceId::INVALID, SpanId::INVALID));
        let sampled = ids.is_some()
            && self
                .sampler
                .samples(parent.as_ref().map(SpanContext::is_sampled), trace_id);
        let mut context =
            SpanContext::new(trace_id, span_id).with_flags(if sampled { SAMPLED } else { 0 });
        if let Some(parent) = &parent {
            context = context.with_state(parent.state().clone());
        }
        let data = sampled.then(|| {
            let (max_attributes, _, max_links) = self.limits;
            let (attributes, dropped_attributes) = capped(start.attributes, max_attributes);
            let (links, dropped_links) = capped(start.links, max_links);
            SpanData {
                scope: start.scope,
                name: start.name,
                context: context.clone(),
                parent: parent.as_ref().map(|p| (p.span_id(), p.is_remote())),
                kind: start.kind,
                start: now(),
                end: 0,
                attributes,
                events: Vec::new(),
                links,
                dropped: (dropped_attributes, 0, dropped_links),
                status: Status::default(),
            }
        });
        Box::new(OtelSpan {
            core: Arc::clone(self),
            context,
            data: Mutex::new(data),
            ended: false,
            metric: None,
        })
    }

    fn end(&self, mut span: SpanData) {
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        span.end = now();
        match &self.processor {
            Processor::Simple(sink) => sink.record(span),
            Processor::Batch(batch) => batch.push(span),
        }
    }
}

fn link_of(context: &SpanContext) -> Option<SpanLink> {
    SpanLink::new(
        context.trace_id().bytes(),
        context.span_id().bytes(),
        context.flags(),
    )
}

struct OtelSpan {
    core: Arc<Core>,
    context: SpanContext,
    /// `None` when the span does not record, or has ended.
    data: Mutex<Option<SpanData>>,
    ended: bool,
    metric: Option<ServerMetric>,
}

/// The context that children start from.
struct OtelParent {
    core: Arc<Core>,
    context: SpanContext,
}

impl Parent for OtelParent {
    fn child(&self, name: &str, kind: PortKind) -> Box<dyn Span> {
        self.core.start(Start {
            name: name.to_owned(),
            kind: match kind {
                PortKind::Internal => SpanKind::Internal,
                PortKind::Client => SpanKind::Client,
            },
            scope: SCOPE,
            attributes: Vec::new(),
            links: Vec::new(),
            parent: Some(self.context.clone()),
        })
    }

    fn link(&self) -> Option<SpanLink> {
        link_of(&self.context)
    }
}

fn value_of(value: Attr) -> Value {
    match value {
        Attr::Str(text) => Value::String(text),
        Attr::Int(number) => Value::Int(number),
        Attr::Bool(flag) => Value::Bool(flag),
        Attr::Strs(list) => Value::Array(list.into_iter().map(Value::String).collect()),
        Attr::Float(bits) => Value::Double(f64::from_bits(bits)),
    }
}

impl OtelSpan {
    fn with(&self, change: impl FnOnce(&mut SpanData)) {
        let mut data = self.data.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(data) = data.as_mut() {
            change(data);
        }
    }

    fn push(&self, key: &str, value: Value) {
        let limit = usize::try_from(self.core.limits.0).unwrap_or(usize::MAX);
        self.with(|data| {
            if data.attributes.len() < limit {
                data.attributes.push(KeyValue::new(key, value));
            } else {
                data.dropped.0 = data.dropped.0.saturating_add(1);
            }
        });
    }
}

impl Span for OtelSpan {
    fn finish(&mut self, end: SpanEnd) {
        if self.ended {
            return;
        }
        self.ended = true;
        if let Some(metric) = self.metric.take() {
            metric.record(end.status);
        }
        for (key, bytes) in [
            ("http.request.body.size", end.request_body),
            ("http.response.body.size", end.response_body),
        ] {
            if bytes > 0 {
                self.push(key, Value::Int(i64::try_from(bytes).unwrap_or(i64::MAX)));
            }
        }
        if let Some(status) = end.status {
            self.push("http.response.status_code", Value::Int(i64::from(status)));
            // a 5xx is an error, a 4xx is not; a code outside 100..=599 is invalid (Go `spanStatus`)
            if !(100..600).contains(&status) {
                self.fail(&format!("Invalid HTTP status code {status}"));
            } else if status >= 500 {
                self.fail("");
            }
        } else if end.failed {
            self.fail("");
        }
        let data = self
            .data
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(data) = data {
            self.core.end(data);
        }
    }

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(OtelParent {
            core: Arc::clone(&self.core),
            context: self.context.clone(),
        }))
    }

    fn is_recording(&self) -> bool {
        self.data
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.push(key, value_of(value));
    }

    fn set_named(&mut self, key: &str, value: Attr) {
        self.push(key, value_of(value));
    }

    fn fail(&mut self, description: &str) {
        // the SDK orders Unset < Error < Ok and never lowers a status
        self.with(|data| {
            if !matches!(data.status, Status::Ok) {
                data.status = Status::Error(description.to_owned());
            }
        });
    }

    fn ok(&mut self) {
        self.with(|data| data.status = Status::Ok);
    }

    fn link(&self) -> Option<SpanLink> {
        link_of(&self.context)
    }

    fn record_exception(&mut self, exception_type: &str, message: &str) {
        let limit = usize::try_from(self.core.limits.1).unwrap_or(usize::MAX);
        self.with(|data| {
            if data.events.len() >= limit {
                data.dropped.1 = data.dropped.1.saturating_add(1);
                return;
            }
            let text = |key: &str, value: &str| KeyValue::new(key, Value::String(value.to_owned()));
            data.events.push(EventData {
                name: "exception".to_owned(),
                time: now(),
                attributes: vec![
                    text("exception.type", exception_type),
                    text("exception.message", message),
                ],
            });
        });
    }
}

impl Drop for OtelSpan {
    fn drop(&mut self) {
        self.finish(SpanEnd::default());
    }
}

fn standard_method(method: &str) -> bool {
    matches!(
        method,
        "CONNECT" | "DELETE" | "GET" | "HEAD" | "OPTIONS" | "PATCH" | "POST" | "PUT" | "TRACE"
    )
}

/// The host name and the port of a `Host` header; a bracketed IPv6 address loses its brackets, as `otelhttp` splits it.
fn host_port(host: &str) -> (&str, Option<u16>) {
    if let Some(rest) = host.strip_prefix('[') {
        return match rest.split_once(']') {
            Some((address, after)) => (
                address,
                after.strip_prefix(':').and_then(|p| p.parse().ok()),
            ),
            None => (host, None),
        };
    }
    match host.rsplit_once(':') {
        // more than one colon without brackets is a bare IPv6 address: no port
        Some((name, port)) if !name.contains(':') => {
            port.parse().map_or((host, None), |port| (name, Some(port)))
        }
        _ => (host, None),
    }
}

fn server_attributes(start: &ServerStart<'_>) -> Vec<KeyValue> {
    let text = |key: &str, value: &str| KeyValue::new(key, Value::String(value.to_owned()));
    let number = |key: &str, value: u16| KeyValue::new(key, Value::Int(i64::from(value)));
    let mut attrs = Vec::with_capacity(14);
    let (host, port) = host_port(start.host);
    attrs.push(text("server.address", host));
    attrs.push(text("url.scheme", "http"));
    if let Some(port) = port.filter(|p| *p != 80) {
        attrs.push(number("server.port", port));
    }
    let upper = start.method.to_ascii_uppercase();
    let method = if standard_method(&upper) {
        upper.as_str()
    } else {
        "_OTHER"
    };
    attrs.push(text("http.request.method", method));
    if !start.method.is_empty() && !standard_method(start.method) {
        attrs.push(text("http.request.method_original", start.method));
    }
    let peer: Option<SocketAddr> = start.peer;
    if let Some(peer) = peer {
        attrs.push(text("network.peer.address", &peer.ip().to_string()));
        attrs.push(number("network.peer.port", peer.port()));
    }
    if let Some(agent) = start.user_agent.filter(|a| !a.is_empty()) {
        attrs.push(text("user_agent.original", agent));
    }
    let client = start
        .client
        .map(str::to_owned)
        .or_else(|| peer.map(|p| p.ip().to_string()));
    if let Some(client) = client {
        attrs.push(text("client.address", &client));
    }
    if !start.path.is_empty() {
        attrs.push(text("url.path", start.path));
    }
    attrs.push(text("network.protocol.version", start.http_version));
    if let Some(route) = start.route {
        attrs.push(text("http.route", route));
    }
    attrs.push(text(WORK, "request"));
    attrs
}

/// The attributes of the duration metric: no path and no address, which a caller chooses.
fn metric_attributes(start: &ServerStart<'_>, span: &[KeyValue]) -> Vec<KeyValue> {
    let text = |key: &str, value: &str| KeyValue::new(key, Value::String(value.to_owned()));
    let mut attributes: Vec<KeyValue> = span
        .iter()
        .filter(|kv| kv.key() == "http.request.method")
        .cloned()
        .collect();
    attributes.push(text("url.scheme", "http"));
    attributes.push(text("network.protocol.version", start.http_version));
    if let Some(route) = start.route {
        attributes.push(text("http.route", route));
    }
    attributes
}

impl Tracer for OtelTracer {
    fn trusted_caller(&self) -> bool {
        self.trusted
    }

    fn skips(&self, path: &str) -> bool {
        self.skip.matches(path)
    }

    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        let upper = start.method.to_ascii_uppercase();
        let name = match (standard_method(&upper), start.route) {
            (true, Some(route)) => format!("{upper} {route}"),
            (true, None) => upper,
            (false, Some(route)) => format!("HTTP {route}"),
            (false, None) => "HTTP".to_owned(),
        };
        let remote = self.propagator.extract(|field| match field {
            "traceparent" => start.traceparent,
            "tracestate" => start.tracestate,
            _ => None,
        });
        let remote = remote.context().cloned();
        // an untrusted caller starts a new trace; its traceparent is a link, never the parent
        let (parent, links) = if self.trusted {
            (remote, Vec::new())
        } else {
            (None, remote.into_iter().collect())
        };
        // children of this request span use the relay scope (`semaphore`), as in Go
        let attributes = server_attributes(start);
        let metric = self.durations.as_ref().map(|durations| ServerMetric {
            durations: Arc::clone(durations),
            clock: Arc::clone(&self.clock),
            started: self.clock.elapsed(),
            attributes: metric_attributes(start, &attributes),
        });
        let mut span = self.core.start(Start {
            name,
            kind: SpanKind::Server,
            scope: SERVER_SCOPE,
            attributes,
            links,
            parent,
        });
        span.metric = metric;
        span
    }

    fn dial(&self, name: &'static str) -> Option<Box<dyn Span>> {
        // a new root: a dial is never the work of the request that may run now
        Some(self.core.start(Start {
            name: name.to_owned(),
            kind: SpanKind::Client,
            scope: SCOPE,
            attributes: Vec::new(),
            links: Vec::new(),
            parent: None,
        }))
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.background_linked(component, operation, &[])
    }

    fn background_linked(
        &self,
        component: Component,
        operation: &str,
        links: &[SpanLink],
    ) -> Box<dyn Span> {
        let text = |key: &str, value: &str| KeyValue::new(key, Value::String(value.to_owned()));
        let links = links
            .iter()
            .map(|link| {
                SpanContext::new(TraceId::from(link.trace_id()), SpanId::from(link.span_id()))
                    .with_flags(link.trace_flags())
            })
            .collect();
        self.core.start(Start {
            name: format!("{} {operation}", component.name()),
            kind: SpanKind::Internal,
            scope: SCOPE,
            attributes: vec![text(WORK, "background"), text(COMPONENT, component.name())],
            links,
            parent: None,
        })
    }
}
