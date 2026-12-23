//! The status of the `exporter flush` span follows the flush. The original's row of a panicking sink is not portable
//! (a panic aborts, declared difference 10).

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use common::{run, tracer_env};
use sr_core::flush::{FlushSettings, Flusher};
use sr_core::poll::Waiter;
use sr_core::source::BoxFuture;
use sr_core::trace::SharedTracer;
use sr_core::usage::{AttemptId, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink};
use sr_otel::{InMemorySpanExporter, OtelTracer, Settings, SpanData, Variables};
use sr_otlp::common::Value;
use sr_otlp::trace::Status;
use sr_rt::{Handle, ManualTimer};

struct NoWait;

impl Waiter for NoWait {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[derive(Clone, Copy)]
enum Sink {
    Writes,
    ReadOnly,
    Refuses,
    /// The answer of every write is lost and the store cannot say whether it was applied.
    Unsettled,
    Hangs,
}

impl UsageSink for Sink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let sink = *self;
        Box::pin(async move {
            match sink {
                Self::Writes => Ok(()),
                Self::ReadOnly => Err(UsageError::ReadOnly),
                Self::Refuses => Err(UsageError::Refused),
                Self::Unsettled => Err(UsageError::Lost(AttemptId(1))),
                Self::Hangs => std::future::pending().await,
            }
        })
    }

    fn settle(&self, _: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async { Settlement::Unknown })
    }
}

/// A traced flusher of `sink` that owes one answer of one flag.
fn flusher(handle: &Handle, sink: Sink) -> (Flusher, Arc<InMemorySpanExporter>) {
    let spans = Arc::new(InMemorySpanExporter::default());
    let settings = Settings::from_bootstrap(None, "test", Variables::default());
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings,
        &tracer_env(handle),
        Arc::<InMemorySpanExporter>::clone(&spans),
    ));
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(sink),
        FlushSettings::default(),
        Arc::new(ManualTimer::new()),
    );
    flusher.set_tracer(tracer);
    ledger.retain("s", std::iter::once("a")).count("a", 100);
    (flusher, spans)
}

fn attributes(span: &SpanData) -> BTreeMap<String, String> {
    span.attributes
        .iter()
        .map(|pair| {
            let value = match pair.value() {
                Value::String(text) => text.clone(),
                other => format!("{other:?}"),
            };
            (pair.key().to_owned(), value)
        })
        .collect()
}

fn want_attributes(events: &str) -> BTreeMap<String, String> {
    [
        ("semaphore.work", "background"),
        ("semaphore.component", "exporter"),
        ("semaphore.exporter.name", "usage"),
        ("semaphore.exporter.kind", "valkey"),
        ("semaphore.exporter.events", events),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}

fn failed() -> Status {
    Status::Error("flush failed".to_owned())
}

#[test]
fn the_flush_span_status_follows_the_flush() {
    let cases = [
        ("writes", Sink::Writes, Status::Unset),
        ("read-only", Sink::ReadOnly, failed()),
        ("refused", Sink::Refuses, failed()),
    ];
    run(|handle| async move {
        for (name, sink, want) in cases {
            let (flusher, spans) = flusher(&handle, sink);
            flusher.flush(&NoWait).await;
            let spans = spans.finished_spans();
            assert_eq!(spans.len(), 1, "{name}");
            assert_eq!(spans[0].name, "exporter flush", "{name}");
            assert_eq!(attributes(&spans[0]), want_attributes("Int(1)"), "{name}");
            assert_eq!(spans[0].status, want, "{name}");
            assert!(spans[0].events.is_empty(), "{name}");
        }
    });
}

/// A flush whose only work is a flag set that the store cannot settle sends nothing and is an error, as the flush that
/// parked it was.
#[test]
fn a_flush_blocked_by_an_unsettled_set_is_an_error() {
    run(|handle| async move {
        let (flusher, spans) = flusher(&handle, Sink::Unsettled);
        flusher.flush(&NoWait).await;
        // nothing new is owed: the second flush only asks the store about the parked chunk
        flusher.flush(&NoWait).await;
        let got: Vec<(BTreeMap<String, String>, Status)> = spans
            .finished_spans()
            .iter()
            .map(|span| (attributes(span), span.status.clone()))
            .collect();
        assert_eq!(
            got,
            [
                (want_attributes("Int(1)"), failed()),
                (want_attributes("Int(0)"), failed())
            ]
        );
    });
}

/// A flush cut because the relay stops (future dropped) ends without an error status.
#[test]
fn a_flush_cut_by_shutdown_is_no_error() {
    run(|handle| async move {
        let (flusher, spans) = flusher(&handle, Sink::Hangs);
        {
            let mut flush = std::pin::pin!(flusher.flush(&NoWait));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(flush.as_mut().poll(&mut cx), Poll::Pending));
        }
        let spans = spans.finished_spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(attributes(&spans[0]), want_attributes("Int(1)"));
        assert_eq!(spans[0].status, Status::Unset);
        assert_eq!(spans[0].events.len(), 0);
    });
}
