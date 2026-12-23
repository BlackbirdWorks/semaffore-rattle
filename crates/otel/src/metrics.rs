//! Runtime metrics over OTLP: process memory, CPU, threads and the runtime (Go `OtelService.InitMetrics`), and the
//! reader that collects them every interval.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_config::Tracing;
use sr_httpclient::HttpSend;
use sr_otlp::common::{KeyValue, Resource, Value};
use sr_otlp::env::Signal;
use sr_otlp::metrics::{encode_request, Instrument, Metric, Number, NumberPoint, ScopeMetrics};
use sr_rt::{race2, Handle, JoinHandle, Notify, Race2, Timer};

use crate::export::{ExportFailed, ExportFuture};
use crate::export_state::StateMetricExporter;
use crate::histogram::Durations;
use crate::settings::{signal_on, Settings};
use crate::tracer::{http_client, now, otlp_client, Env};
use crate::{build_resource, proc, OtelError, ShutdownError, Variables};

const RUNTIME_SCOPE: &str = "semaffore.runtime";
const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";

/// Whether the metrics go out (Go `metricsEnabled`: the same rule as the traces with the metrics variables).
#[must_use]
pub fn metrics_enabled(tracing: Option<&Tracing>, variables: &Variables) -> bool {
    signal_on(
        tracing,
        variables,
        (
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "OTEL_METRICS_EXPORTER",
        ),
    )
}

/// One collection: the metrics of each scope, in the order the scopes were made.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsData {
    /// Scope and its metrics.
    pub scopes: Vec<(&'static str, Vec<Metric>)>,
}

/// The body of one `POST /v1/metrics`.
#[must_use]
pub fn encode_metrics(resource: &Resource, data: &MetricsData) -> Vec<u8> {
    let scopes: Vec<ScopeMetrics> = data
        .scopes
        .iter()
        .map(|(scope, metrics)| ScopeMetrics::new(scope, metrics.clone()))
        .collect();
    encode_request(resource, &scopes)
}

/// Takes collections of metrics.
pub trait MetricExport: Send + Sync {
    /// Deliver `data`.
    ///
    /// # Errors
    /// [`ExportFailed`] when it was not delivered.
    fn export(&self, data: MetricsData) -> ExportFuture<'_>;
}

impl<T: MetricExport + ?Sized> MetricExport for Arc<T> {
    fn export(&self, data: MetricsData) -> ExportFuture<'_> {
        (**self).export(data)
    }
}

/// Keeps what it is given, for tests.
#[derive(Debug, Default)]
pub struct InMemoryMetricExporter(Mutex<Vec<MetricsData>>);

impl InMemoryMetricExporter {
    /// The collections so far.
    #[must_use]
    pub fn finished_metrics(&self) -> Vec<MetricsData> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl MetricExport for InMemoryMetricExporter {
    fn export(&self, data: MetricsData) -> ExportFuture<'_> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(data);
        Box::pin(std::future::ready(Ok(())))
    }
}

struct OtlpMetricExporter {
    client: crate::client::Client,
    resource: Resource,
}

impl MetricExport for OtlpMetricExporter {
    fn export(&self, data: MetricsData) -> ExportFuture<'_> {
        Box::pin(async move {
            self.client
                .post(encode_metrics(&self.resource, &data))
                .await
        })
    }
}

struct Source {
    handle: Handle,
    start: u64,
    durations: Arc<Durations>,
}

impl Source {
    fn collect(&self) -> MetricsData {
        let time = now();
        let point = |value| NumberPoint::new(value, self.start, time);
        let count = |n: usize| Number::Int(i64::try_from(n).unwrap_or(i64::MAX));
        let status = proc::status(Path::new("/"));
        let single = |value: Option<i64>| value.map(|v| point(Number::Int(v)));
        let cpu = proc::cpu_seconds(Path::new("/")).map_or_else(Vec::new, |(user, system)| {
            [("user", user), ("system", system)]
                .into_iter()
                .map(|(state, seconds)| {
                    let state = Value::String(state.to_owned());
                    point(Number::Double(seconds))
                        .with_attributes(vec![KeyValue::new("process.cpu.state", state)])
                })
                .collect()
        });
        let observed = [
            (
                Instrument::MemoryUsage,
                single(status.resident).into_iter().collect(),
            ),
            (
                Instrument::MemoryVirtual,
                single(status.virtual_size).into_iter().collect(),
            ),
            (Instrument::CpuTime, cpu),
            (
                Instrument::ThreadCount,
                single(status.threads).into_iter().collect(),
            ),
            (
                Instrument::Workers,
                vec![point(count(self.handle.workers()))],
            ),
            (
                Instrument::AliveTasks,
                vec![point(count(self.handle.alive_tasks()))],
            ),
            (
                Instrument::GlobalQueueDepth,
                vec![point(count(self.handle.queue_depth()))],
            ),
        ];
        let runtime = observed
            .into_iter()
            .filter(|(_, points): &(_, Vec<NumberPoint>)| !points.is_empty())
            .map(|(instrument, points)| instrument.metric(points))
            .collect();
        let mut scopes = vec![(RUNTIME_SCOPE, runtime)];
        if let Some(metric) = self.durations.metric(time) {
            scopes.push((SERVER_SCOPE, vec![metric]));
        }
        MetricsData { scopes }
    }
}

struct Shared {
    source: Source,
    exporter: Arc<dyn MetricExport>,
    wake: Notify,
    stopping: AtomicBool,
}

impl Shared {
    async fn collect_and_export(&self) -> Result<(), ExportFailed> {
        self.exporter.export(self.source.collect()).await
    }
}

async fn run(shared: Arc<Shared>, timer: Arc<dyn Timer>, interval: Duration) {
    let mut due = timer.now().checked_add(interval);
    loop {
        let Some(at) = due else {
            return;
        };
        let woken = race2(shared.wake.notified(), timer.sleep_until(at)).await;
        let stopping = shared.stopping.load(Ordering::Acquire);
        if !stopping && matches!(woken, Race2::First(())) {
            continue;
        }
        let started = timer.now();
        // the exporter tells its own state
        let _told = shared.collect_and_export().await;
        if stopping {
            return;
        }
        due = started.checked_add(interval);
    }
}

/// The meter provider of the runtime metrics and its periodic reader.
pub struct RuntimeMetrics {
    shared: Arc<Shared>,
    task: Mutex<Option<JoinHandle<()>>>,
    timer: Arc<dyn Timer>,
    export_timeout: Duration,
}

impl std::fmt::Debug for RuntimeMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeMetrics")
            .field("export_timeout", &self.export_timeout)
            .finish_non_exhaustive()
    }
}

/// The OTLP/HTTP exporter of the metrics over `http`, with its state lines.
///
/// # Errors
/// [`OtelError::Exporter`] when the endpoint cannot be used.
pub fn otlp_metric_exporter(
    settings: &Settings,
    env: &Env,
    http: Arc<dyn HttpSend>,
) -> Result<Arc<dyn MetricExport>, OtelError> {
    let (client, observed) = otlp_client(settings, env, http, Signal::Metrics)?;
    let exporter = OtlpMetricExporter {
        client,
        resource: build_resource(
            settings.service_name.as_deref(),
            &settings.version,
            &settings.variables,
        ),
    };
    let state = StateMetricExporter::with_clock(
        exporter,
        observed,
        Arc::new(sr_core::ratelimit::Monotonic::start()),
        &env.log,
    );
    Ok(Arc::new(state))
}

impl RuntimeMetrics {
    /// Export over OTLP/HTTP every interval of the SDK.
    ///
    /// # Errors
    /// [`OtelError::Exporter`] when the exporter cannot be built.
    pub fn otlp(settings: &Settings, env: &Env) -> Result<Self, OtelError> {
        let http = http_client(settings, env)?;
        let exporter = otlp_metric_exporter(settings, env, http)?;
        let mut metrics = Self::with_exporter(settings, env, exporter);
        metrics.export_timeout = sr_otlp::env::timeout(Signal::Metrics, &settings.variables);
        Ok(metrics)
    }

    /// Export through `exporter` every interval of the settings.
    #[must_use]
    pub fn with_exporter(settings: &Settings, env: &Env, exporter: Arc<dyn MetricExport>) -> Self {
        let start = now();
        let shared = Arc::new(Shared {
            source: Source {
                handle: env.handle.clone(),
                start,
                durations: Arc::new(Durations::new(start)),
            },
            exporter,
            wake: Notify::new(),
            stopping: AtomicBool::new(false),
        });
        let task = env.handle.spawn(run(
            Arc::clone(&shared),
            Arc::clone(&env.timer),
            settings.sdk.metric_interval(),
        ));
        Self {
            shared,
            task: Mutex::new(Some(task)),
            timer: Arc::clone(&env.timer),
            export_timeout: crate::DEFAULT_EXPORT_TIMEOUT,
        }
    }

    /// The export timeout of the OTLP exporter.
    #[must_use]
    pub const fn export_timeout(&self) -> Duration {
        self.export_timeout
    }

    pub(crate) fn durations(&self) -> Arc<Durations> {
        Arc::clone(&self.shared.source.durations)
    }

    /// Collect and export now.
    ///
    /// # Errors
    /// [`ExportFailed`] when the exporter did not deliver.
    pub async fn force_flush(&self) -> Result<(), ExportFailed> {
        self.shared.collect_and_export().await
    }

    /// Export once more and stop, within `bound`.
    ///
    /// # Errors
    /// [`ShutdownError::Provider`]: the export ran out of time (the task is then aborted), or it was shut down before.
    pub async fn shutdown(&self, bound: Duration) -> Result<(), ShutdownError> {
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(task) = task else {
            return Err(ShutdownError::Provider(
                "Shutdown already invoked".to_owned(),
            ));
        };
        self.shared.stopping.store(true, Ordering::Release);
        self.shared.wake.notify_one();
        match sr_rt::timeout(&*self.timer, bound, task).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(ShutdownError::Provider(format!(
                "Operation failed: Shutdown errors: [Timeout({bound:?})]"
            ))),
        }
    }
}
