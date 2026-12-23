//! `http.server.request.duration`: cumulative points by attribute set, as the SDK aggregates them.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use sr_otlp::common::{KeyValue, Value};
use sr_otlp::metrics::{Data, HistogramPoint, Metric};

const BOUNDARIES: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];
/// The attribute sets the SDK keeps of one instrument; what is over goes into one overflow point.
const MAX_SETS: usize = 2000;

struct Point {
    attributes: Vec<KeyValue>,
    counts: [u64; 15],
    sum: f64,
    min: f64,
    max: f64,
}

/// The durations recorded so far.
pub(crate) struct Durations {
    start: u64,
    points: Mutex<Vec<Point>>,
}

impl Durations {
    pub(crate) fn new(start: u64) -> Self {
        Self {
            start,
            points: Mutex::default(),
        }
    }

    pub(crate) fn record(&self, took: Duration, mut attributes: Vec<KeyValue>) {
        let value = took.as_secs_f64();
        let mut points = self.points.lock().unwrap_or_else(PoisonError::into_inner);
        let mut found = points.iter().position(|p| p.attributes == attributes);
        if found.is_none() && points.len() >= MAX_SETS {
            attributes = vec![KeyValue::new("otel.metric.overflow", Value::Bool(true))];
            found = points.iter().position(|p| p.attributes == attributes);
        }
        let index = found.unwrap_or_else(|| {
            points.push(Point {
                attributes,
                counts: [0; 15],
                sum: 0.0,
                min: value,
                max: value,
            });
            points.len().saturating_sub(1)
        });
        let Some(point) = points.get_mut(index) else {
            return;
        };
        let bucket = BOUNDARIES.partition_point(|bound| *bound < value);
        if let Some(count) = point.counts.get_mut(bucket) {
            *count = count.saturating_add(1);
        }
        point.sum += value;
        point.min = point.min.min(value);
        point.max = point.max.max(value);
    }

    /// The metric at `time`; none while nothing was recorded.
    pub(crate) fn metric(&self, time: u64) -> Option<Metric> {
        let points: Vec<HistogramPoint> = self
            .points
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|p| {
                HistogramPoint::new(BOUNDARIES.to_vec(), self.start, time)
                    .with_attributes(p.attributes.clone())
                    .with_counts(p.counts.to_vec(), p.sum, p.min, p.max)
            })
            .collect();
        (!points.is_empty()).then(|| {
            Metric::new(
                "http.server.request.duration",
                "s",
                "Duration of HTTP server requests.",
                Data::Histogram(points),
            )
        })
    }
}
