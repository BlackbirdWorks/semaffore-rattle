//! A finished span and where it goes.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, PoisonError};

use sr_otlp::common::{KeyValue, Resource};
use sr_otlp::span::{SpanContext, SpanId};
use sr_otlp::trace::{encode_request, Event, Link, ScopeSpans, Span, SpanKind, Status};

/// An event of a span.
#[derive(Debug, Clone, PartialEq)]
pub struct EventData {
    /// The name.
    pub name: String,
    /// Unix nanoseconds.
    pub time: u64,
    /// The attributes.
    pub attributes: Vec<KeyValue>,
}

/// A span as it is handed to an exporter.
#[derive(Debug, Clone, PartialEq)]
pub struct SpanData {
    /// The instrumentation scope.
    pub scope: &'static str,
    /// The name.
    pub name: String,
    /// The identity of the span.
    pub context: SpanContext,
    /// The parent, and whether it is in another process.
    pub parent: Option<(SpanId, bool)>,
    /// The kind.
    pub kind: SpanKind,
    /// Start, unix nanoseconds.
    pub start: u64,
    /// End, unix nanoseconds.
    pub end: u64,
    /// The attributes.
    pub attributes: Vec<KeyValue>,
    /// The events.
    pub events: Vec<EventData>,
    /// The links.
    pub links: Vec<SpanContext>,
    /// Attributes, events and links that were over the limit.
    pub dropped: (u32, u32, u32),
    /// The status.
    pub status: Status,
}

/// The body of one `POST /v1/traces`, the spans grouped by scope in the order the scopes first appear.
#[must_use]
pub fn encode(resource: &Resource, batch: &[SpanData]) -> Vec<u8> {
    let mut scopes: Vec<(&'static str, Vec<Span>)> = Vec::new();
    for data in batch {
        let span = wire(data);
        match scopes.iter_mut().find(|(scope, _)| *scope == data.scope) {
            Some((_, spans)) => spans.push(span),
            None => scopes.push((data.scope, vec![span])),
        }
    }
    let scopes: Vec<ScopeSpans> = scopes
        .into_iter()
        .map(|(scope, spans)| ScopeSpans::new(scope, spans))
        .collect();
    encode_request(resource, &scopes)
}

fn wire(data: &SpanData) -> Span {
    let events = data
        .events
        .iter()
        .map(|e| Event::new(e.name.clone(), e.time).with_attributes(e.attributes.clone()))
        .collect();
    let links = data.links.iter().map(|c| Link::new(c.clone())).collect();
    let (attributes, event_count, link_count) = data.dropped;
    let span = Span::new(data.context.clone(), data.name.clone(), data.kind)
        .with_times(data.start, data.end)
        .with_attributes(data.attributes.clone())
        .with_events(events)
        .with_links(links)
        .with_dropped(attributes, event_count, link_count)
        .with_status(data.status.clone());
    match data.parent {
        Some((id, remote)) => span.with_parent(id, remote),
        None => span,
    }
}

/// A batch was not delivered. Why is told through [`crate::export_state::Observed`], never as a text: it could quote
/// the URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExportFailed;

impl std::fmt::Display for ExportFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the export failed")
    }
}

impl std::error::Error for ExportFailed {}

/// The future of an export.
pub type ExportFuture<'a> = Pin<Box<dyn Future<Output = Result<(), ExportFailed>> + Send + 'a>>;

/// Takes batches of spans.
pub trait SpanExport: Send + Sync {
    /// Deliver `batch`.
    ///
    /// # Errors
    /// [`ExportFailed`] when it was not delivered.
    fn export(&self, batch: Vec<SpanData>) -> ExportFuture<'_>;
}

impl<T: SpanExport + ?Sized> SpanExport for std::sync::Arc<T> {
    fn export(&self, batch: Vec<SpanData>) -> ExportFuture<'_> {
        (**self).export(batch)
    }
}

/// Takes each span as it ends.
pub trait SpanSink: Send + Sync {
    /// Keep `span`.
    fn record(&self, span: SpanData);
}

/// Keeps what it is given, for tests.
#[derive(Debug, Default)]
pub struct InMemorySpanExporter(Mutex<Vec<SpanData>>);

impl InMemorySpanExporter {
    /// The spans so far, in the order they ended.
    #[must_use]
    pub fn finished_spans(&self) -> Vec<SpanData> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl SpanSink for InMemorySpanExporter {
    fn record(&self, span: SpanData) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(span);
    }
}

impl SpanExport for InMemorySpanExporter {
    fn export(&self, batch: Vec<SpanData>) -> ExportFuture<'_> {
        for span in batch {
            self.record(span);
        }
        Box::pin(std::future::ready(Ok(())))
    }
}
