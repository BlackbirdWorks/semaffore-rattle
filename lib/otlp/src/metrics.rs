//! `opentelemetry/proto/metrics/v1/metrics.proto` and `collector/metrics/v1/metrics_service.proto`
//! (`opentelemetry-proto` 0.33.1, `proto/tonic/opentelemetry.proto.{metrics,collector.metrics}.v1.rs`), filled as its
//! `transform/metrics.rs` fills them, and the instruments of semaffore's `metrics.rs`. Temporality is cumulative.

use crate::common::{write_attributes, write_scope, KeyValue, Resource};
use crate::pb::Writer;

const CUMULATIVE: u64 = 2;

/// The bucket bounds of `http.server.request.duration`, in seconds.
pub const DURATION_BOUNDS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// The value of a number point.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Number {
    /// `as_int`.
    Int(i64),
    /// `as_double`.
    Double(f64),
}

/// `NumberDataPoint`.
#[derive(Debug, Clone, PartialEq)]
pub struct NumberPoint {
    value: Number,
    start: u64,
    time: u64,
    attributes: Vec<KeyValue>,
}

impl NumberPoint {
    /// A value observed at `time` of a series that began at `start`, in unix nanoseconds.
    #[must_use]
    pub fn new(value: Number, start: u64, time: u64) -> Self {
        Self {
            value,
            start,
            time,
            attributes: Vec::new(),
        }
    }

    /// The same with these attributes.
    #[must_use]
    pub fn with_attributes(mut self, attributes: Vec<KeyValue>) -> Self {
        self.attributes = attributes;
        self
    }

    fn write(&self, out: &mut Writer) {
        out.fixed64(2, self.start);
        out.fixed64(3, self.time);
        // the `oneof` is written at the place of its lowest number, before the attributes
        match self.value {
            Number::Double(value) => out.double_present(4, value),
            Number::Int(value) => out.fixed64_present(6, u64::from_le_bytes(value.to_le_bytes())),
        }
        write_attributes(out, 7, &self.attributes);
    }
}

/// `HistogramDataPoint` with explicit bounds.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramPoint {
    bounds: Vec<f64>,
    counts: Vec<u64>,
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    start: u64,
    time: u64,
    attributes: Vec<KeyValue>,
}

impl HistogramPoint {
    /// An empty histogram over ascending `bounds`.
    #[must_use]
    pub fn new(bounds: Vec<f64>, start: u64, time: u64) -> Self {
        let counts = vec![0; bounds.len().saturating_add(1)];
        Self {
            bounds,
            counts,
            count: 0,
            sum: 0.0,
            min: 0.0,
            max: 0.0,
            start,
            time,
            attributes: Vec::new(),
        }
    }

    /// The same with these attributes.
    #[must_use]
    pub fn with_attributes(mut self, attributes: Vec<KeyValue>) -> Self {
        self.attributes = attributes;
        self
    }

    /// The same holding these bucket counts and summary; the count is their total.
    #[must_use]
    pub fn with_counts(mut self, counts: Vec<u64>, sum: f64, min: f64, max: f64) -> Self {
        self.count = counts
            .iter()
            .fold(0, |total: u64, n| total.saturating_add(*n));
        self.counts = counts;
        self.sum = sum;
        self.min = min;
        self.max = max;
        self
    }

    /// Count one value; a bound belongs to the bucket below it.
    pub fn record(&mut self, value: f64) {
        let bucket = self.bounds.partition_point(|bound| *bound < value);
        if let Some(slot) = self.counts.get_mut(bucket) {
            *slot = slot.saturating_add(1);
        }
        if self.count == 0 {
            self.min = value;
            self.max = value;
        }
        self.count = self.count.saturating_add(1);
        self.sum += value;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    fn write(&self, out: &mut Writer) {
        out.fixed64(2, self.start);
        out.fixed64(3, self.time);
        out.fixed64(4, self.count);
        out.double_present(5, self.sum);
        out.packed_fixed64(6, &self.counts);
        out.packed_double(7, &self.bounds);
        write_attributes(out, 9, &self.attributes);
        out.double_present(11, self.min);
        out.double_present(12, self.max);
    }
}

/// The data of a metric.
#[derive(Debug, Clone, PartialEq)]
pub enum Data {
    /// `Gauge`.
    Gauge(Vec<NumberPoint>),
    /// `Sum`.
    Sum {
        /// The points.
        points: Vec<NumberPoint>,
        /// Whether the value only grows.
        monotonic: bool,
    },
    /// `Histogram`.
    Histogram(Vec<HistogramPoint>),
}

/// `Metric`.
#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    name: &'static str,
    unit: &'static str,
    description: &'static str,
    data: Data,
}

impl Metric {
    /// A metric and its points.
    #[must_use]
    pub fn new(
        name: &'static str,
        unit: &'static str,
        description: &'static str,
        data: Data,
    ) -> Self {
        Self {
            name,
            unit,
            description,
            data,
        }
    }

    /// The name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name
    }

    /// The unit.
    #[must_use]
    pub fn unit(&self) -> &str {
        self.unit
    }

    /// The data.
    #[must_use]
    pub fn data(&self) -> &Data {
        &self.data
    }

    fn write(&self, out: &mut Writer) {
        out.string(1, self.name);
        out.string(2, self.description);
        out.string(3, self.unit);
        match &self.data {
            Data::Gauge(points) => out.message(5, |gauge| {
                for point in points {
                    gauge.message(1, |item| point.write(item));
                }
            }),
            Data::Sum { points, monotonic } => out.message(7, |sum| {
                for point in points {
                    sum.message(1, |item| point.write(item));
                }
                sum.uint(2, CUMULATIVE);
                sum.uint(3, u64::from(*monotonic));
            }),
            Data::Histogram(points) => out.message(9, |histogram| {
                for point in points {
                    histogram.message(1, |item| point.write(item));
                }
                histogram.uint(2, CUMULATIVE);
            }),
        }
    }
}

/// The runtime metrics of semaffore. The `tokio.runtime.*` names are kept so that dashboards keep working.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Instrument {
    /// Resident set size.
    MemoryUsage,
    /// Virtual memory size.
    MemoryVirtual,
    /// CPU time by `process.cpu.state`, as doubles.
    CpuTime,
    /// Threads of the process.
    ThreadCount,
    /// Worker threads of the runtime.
    Workers,
    /// Tasks not yet finished.
    AliveTasks,
    /// Tasks in the global queue.
    GlobalQueueDepth,
}

impl Instrument {
    /// The metric of this instrument holding `points`.
    #[must_use]
    pub fn metric(self, points: Vec<NumberPoint>) -> Metric {
        let sum = |points, monotonic| Data::Sum { points, monotonic };
        let (name, unit, description, data) = match self {
            Self::MemoryUsage => (
                "process.memory.usage",
                "By",
                "Resident set size of the process",
                sum(points, false),
            ),
            Self::MemoryVirtual => (
                "process.memory.virtual",
                "By",
                "Virtual memory size of the process",
                sum(points, false),
            ),
            Self::CpuTime => (
                "process.cpu.time",
                "s",
                "CPU time of the process, by state",
                sum(points, true),
            ),
            Self::ThreadCount => (
                "process.thread.count",
                "{thread}",
                "Threads of the process",
                sum(points, false),
            ),
            Self::Workers => (
                "tokio.runtime.workers",
                "{thread}",
                "Worker threads of the tokio runtime",
                Data::Gauge(points),
            ),
            Self::AliveTasks => (
                "tokio.runtime.alive_tasks",
                "{task}",
                "Tasks that were spawned and have not finished",
                Data::Gauge(points),
            ),
            Self::GlobalQueueDepth => (
                "tokio.runtime.global_queue_depth",
                "{task}",
                "Tasks in the global queue of the tokio runtime",
                Data::Gauge(points),
            ),
        };
        Metric::new(name, unit, description, data)
    }
}

/// The metrics of one instrumentation scope.
#[derive(Debug, Clone, PartialEq)]
pub struct ScopeMetrics {
    scope: &'static str,
    metrics: Vec<Metric>,
}

impl ScopeMetrics {
    /// The metrics of the scope named `scope`.
    #[must_use]
    pub fn new(scope: &'static str, metrics: Vec<Metric>) -> Self {
        Self { scope, metrics }
    }
}

/// The body of `POST /v1/metrics`: one `ExportMetricsServiceRequest`.
#[must_use]
pub fn encode_request(resource: &Resource, scopes: &[ScopeMetrics]) -> Vec<u8> {
    let mut request = Writer::new();
    request.message(1, |resource_metrics| {
        resource_metrics.message(1, |out| resource.write(out));
        for scope in scopes {
            resource_metrics.message(2, |scope_metrics| {
                write_scope(scope_metrics, scope.scope);
                for metric in &scope.metrics {
                    scope_metrics.message(2, |out| metric.write(out));
                }
            });
        }
    });
    request.finish()
}
