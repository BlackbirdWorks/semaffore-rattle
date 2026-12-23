//! `opentelemetry/proto/trace/v1/trace.proto` and `collector/trace/v1/trace_service.proto`
//! (`opentelemetry-proto` 0.33.1, `proto/tonic/opentelemetry.proto.{trace,collector.trace}.v1.rs`), filled as its
//! `transform/trace.rs` fills them. `prost` writes fields by number, so `flags` (16) comes last.

use crate::common::{write_attributes, write_scope, KeyValue, Resource};
use crate::pb::Writer;
use crate::span::{SpanContext, SpanId};

const HAS_IS_REMOTE: u32 = 0x100;
const IS_REMOTE: u32 = 0x200;

/// `Span.SpanKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanKind {
    /// Work inside the process.
    Internal,
    /// Serving a request.
    Server,
    /// A call to another service.
    Client,
}

impl SpanKind {
    fn number(self) -> u64 {
        match self {
            Self::Internal => 1,
            Self::Server => 2,
            Self::Client => 3,
        }
    }
}

/// `Status`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Status {
    /// Not said.
    #[default]
    Unset,
    /// Succeeded.
    Ok,
    /// Failed, with this description.
    Error(String),
}

impl Status {
    fn write(&self, out: &mut Writer) {
        match self {
            Self::Unset => {}
            Self::Ok => out.uint(3, 1),
            Self::Error(message) => {
                out.string(2, message);
                out.uint(3, 2);
            }
        }
    }
}

/// `Span.Event`.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    name: String,
    time: u64,
    attributes: Vec<KeyValue>,
    dropped_attributes: u32,
}

impl Event {
    /// An event at `time` in unix nanoseconds.
    #[must_use]
    pub fn new(name: impl Into<String>, time: u64) -> Self {
        Self {
            name: name.into(),
            time,
            attributes: Vec::new(),
            dropped_attributes: 0,
        }
    }

    /// The same with these attributes.
    #[must_use]
    pub fn with_attributes(mut self, attributes: Vec<KeyValue>) -> Self {
        self.attributes = attributes;
        self
    }

    /// The same with this count of attributes that did not fit.
    #[must_use]
    pub fn with_dropped_attributes(mut self, count: u32) -> Self {
        self.dropped_attributes = count;
        self
    }

    fn write(&self, out: &mut Writer) {
        out.fixed64(1, self.time);
        out.string(2, &self.name);
        write_attributes(out, 3, &self.attributes);
        out.uint(4, u64::from(self.dropped_attributes));
    }
}

/// `Span.Link`.
#[derive(Debug, Clone, PartialEq)]
pub struct Link {
    context: SpanContext,
    attributes: Vec<KeyValue>,
    dropped_attributes: u32,
}

impl Link {
    /// A link to `context`.
    #[must_use]
    pub fn new(context: SpanContext) -> Self {
        Self {
            context,
            attributes: Vec::new(),
            dropped_attributes: 0,
        }
    }

    /// The same with these attributes.
    #[must_use]
    pub fn with_attributes(mut self, attributes: Vec<KeyValue>) -> Self {
        self.attributes = attributes;
        self
    }

    /// The same with this count of attributes that did not fit.
    #[must_use]
    pub fn with_dropped_attributes(mut self, count: u32) -> Self {
        self.dropped_attributes = count;
        self
    }

    fn write(&self, out: &mut Writer) {
        out.bytes(1, &self.context.trace_id().bytes());
        out.bytes(2, &self.context.span_id().bytes());
        out.string(3, &self.context.state().header());
        write_attributes(out, 4, &self.attributes);
        out.uint(5, u64::from(self.dropped_attributes));
        out.fixed32(6, flags(self.context.flags(), self.context.is_remote()));
    }
}

fn flags(trace_flags: u8, remote: bool) -> u32 {
    u32::from(trace_flags) | HAS_IS_REMOTE | if remote { IS_REMOTE } else { 0 }
}

/// A finished span.
#[derive(Debug, Clone, PartialEq)]
pub struct Span {
    context: SpanContext,
    parent: SpanId,
    parent_remote: bool,
    name: String,
    kind: SpanKind,
    start: u64,
    end: u64,
    attributes: Vec<KeyValue>,
    events: Vec<Event>,
    links: Vec<Link>,
    dropped_attributes: u32,
    dropped_events: u32,
    dropped_links: u32,
    status: Status,
}

impl Span {
    /// A root span with nothing on it.
    #[must_use]
    pub fn new(context: SpanContext, name: impl Into<String>, kind: SpanKind) -> Self {
        Self {
            context,
            parent: SpanId::INVALID,
            parent_remote: false,
            name: name.into(),
            kind,
            start: 0,
            end: 0,
            attributes: Vec::new(),
            events: Vec::new(),
            links: Vec::new(),
            dropped_attributes: 0,
            dropped_events: 0,
            dropped_links: 0,
            status: Status::Unset,
        }
    }

    /// The same as a child of `parent`, which may be in another process.
    #[must_use]
    pub fn with_parent(mut self, parent: SpanId, remote: bool) -> Self {
        self.parent = parent;
        self.parent_remote = remote;
        self
    }

    /// The same with these start and end unix nanoseconds.
    #[must_use]
    pub fn with_times(mut self, start: u64, end: u64) -> Self {
        self.start = start;
        self.end = end;
        self
    }

    /// The same with these attributes.
    #[must_use]
    pub fn with_attributes(mut self, attributes: Vec<KeyValue>) -> Self {
        self.attributes = attributes;
        self
    }

    /// The same with these events.
    #[must_use]
    pub fn with_events(mut self, events: Vec<Event>) -> Self {
        self.events = events;
        self
    }

    /// The same with these links.
    #[must_use]
    pub fn with_links(mut self, links: Vec<Link>) -> Self {
        self.links = links;
        self
    }

    /// The same with these counts of attributes, events and links that did not fit.
    #[must_use]
    pub fn with_dropped(mut self, attributes: u32, events: u32, links: u32) -> Self {
        self.dropped_attributes = attributes;
        self.dropped_events = events;
        self.dropped_links = links;
        self
    }

    /// The same with this status.
    #[must_use]
    pub fn with_status(mut self, status: Status) -> Self {
        self.status = status;
        self
    }

    fn write(&self, out: &mut Writer) {
        out.bytes(1, &self.context.trace_id().bytes());
        out.bytes(2, &self.context.span_id().bytes());
        out.string(3, &self.context.state().header());
        if self.parent.is_valid() {
            out.bytes(4, &self.parent.bytes());
        }
        out.string(5, &self.name);
        out.uint(6, self.kind.number());
        out.fixed64(7, self.start);
        out.fixed64(8, self.end);
        write_attributes(out, 9, &self.attributes);
        out.uint(10, u64::from(self.dropped_attributes));
        for event in &self.events {
            out.message(11, |item| event.write(item));
        }
        out.uint(12, u64::from(self.dropped_events));
        for link in &self.links {
            out.message(13, |item| link.write(item));
        }
        out.uint(14, u64::from(self.dropped_links));
        out.message(15, |status| self.status.write(status));
        out.fixed32(16, flags(self.context.flags(), self.parent_remote));
    }
}

/// The spans of one instrumentation scope.
#[derive(Debug, Clone, PartialEq)]
pub struct ScopeSpans {
    scope: &'static str,
    spans: Vec<Span>,
}

impl ScopeSpans {
    /// The spans that the scope named `scope` recorded.
    #[must_use]
    pub fn new(scope: &'static str, spans: Vec<Span>) -> Self {
        Self { scope, spans }
    }
}

/// The body of `POST /v1/traces`: one `ExportTraceServiceRequest`.
#[must_use]
pub fn encode_request(resource: &Resource, scopes: &[ScopeSpans]) -> Vec<u8> {
    let mut request = Writer::new();
    request.message(1, |resource_spans| {
        resource_spans.message(1, |out| resource.write(out));
        for scope in scopes {
            resource_spans.message(2, |scope_spans| {
                write_scope(scope_spans, scope.scope);
                for span in &scope.spans {
                    scope_spans.message(2, |out| span.write(out));
                }
            });
        }
    });
    request.finish()
}
