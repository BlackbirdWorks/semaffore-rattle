//! The batch processor: a bounded queue, a flush at shutdown, and the bound of that flush.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

#[path = "support/run.rs"]
mod run;
mod support;

use std::sync::{mpsc, Arc};
use std::time::Duration;

use run::settings;
use sr_core::trace::{Component, Tracer};
use sr_otel::{
    Env, ExportFuture, InMemorySpanExporter, OtelTracer, SdkSettings, SpanData, SpanExport,
    Variables,
};
use sr_rt::ManualTimer;
use support::vars;

struct Stuck;

impl SpanExport for Stuck {
    fn export(&self, _batch: Vec<SpanData>) -> ExportFuture<'_> {
        Box::pin(std::future::pending())
    }
}

#[test]
fn a_full_queue_drops_and_counts_and_shutdown_flushes_what_waits() {
    run::run(|env, _log| async move {
        let mut config = settings(None, Variables::default());
        config.sdk = SdkSettings::read(|name| match name {
            "OTEL_BSP_MAX_QUEUE_SIZE" => Some("2".to_owned()),
            "OTEL_BSP_MAX_EXPORT_BATCH_SIZE" => Some("9".to_owned()),
            "OTEL_BSP_SCHEDULE_DELAY" => Some("3600000".to_owned()),
            _ => None,
        });
        assert_eq!(config.sdk.max_export_batch_size(), 2);
        let exporter = Arc::new(InMemorySpanExporter::default());
        let tracer = OtelTracer::with_exporter(&config, &env, exporter.clone());
        // the export task may take a full batch at any moment, so the count is of both
        for _ in 0..50 {
            drop(tracer.background(Component::FlagSource, "poll"));
        }
        tracer.shutdown(Duration::from_secs(30)).await.unwrap();
        let sent = u64::try_from(exporter.finished_spans().len()).unwrap();
        assert_eq!(sent + tracer.dropped_spans(), 50);
        assert!(sent >= 2);
        drop(tracer.background(Component::FlagSource, "poll"));
        let again = tracer.shutdown(Duration::from_secs(30)).await;
        assert_eq!(again.unwrap_err().to_string(), "Shutdown already invoked");
    });
}

#[test]
fn a_flush_that_does_not_end_is_cut_at_the_bound() {
    run::run(|env, _log| async move {
        let config = settings(None, vars(&[]));
        let tracer = OtelTracer::with_exporter(&config, &env, Arc::new(Stuck));
        drop(tracer.background(Component::FlagSource, "poll"));
        let ended = tracer.shutdown(Duration::from_millis(20)).await;
        assert_eq!(
            ended.unwrap_err().to_string(),
            "Operation failed: Shutdown errors: [Timeout(20ms)]"
        );
    });
}

/// Tells the size of each batch.
struct Sizes(mpsc::Sender<usize>);

impl SpanExport for Sizes {
    fn export(&self, batch: Vec<SpanData>) -> ExportFuture<'_> {
        // the receiver outlives the tracer
        let _sent = self.0.send(batch.len());
        Box::pin(std::future::ready(Ok(())))
    }
}

#[test]
fn a_span_waits_the_scheduled_delay() {
    run::run(|env, _log| async move {
        let timer = Arc::new(ManualTimer::new());
        let env = Env {
            timer: timer.clone(),
            ..env
        };
        let (sender, batches) = mpsc::channel();
        let config = settings(None, Variables::default());
        let tracer = OtelTracer::with_exporter(&config, &env, Arc::new(Sizes(sender)));
        timer.wait_for_sleepers(1);
        drop(tracer.background(Component::FlagSource, "poll"));
        timer.advance(Duration::from_millis(4999));
        assert_eq!(timer.sleepers(), 1);
        assert_eq!(batches.try_recv(), Err(mpsc::TryRecvError::Empty));
        timer.advance(Duration::from_millis(1));
        assert_eq!(batches.recv_timeout(Duration::from_secs(30)), Ok(1));
        timer.wait_for_sleepers(1);
        tracer.shutdown(Duration::from_secs(30)).await.unwrap();
    });
}

#[test]
fn a_full_batch_of_512_is_sent_at_once_and_no_batch_is_larger() {
    run::run(|env, _log| async move {
        let timer = Arc::new(ManualTimer::new());
        let env = Env {
            timer: timer.clone(),
            ..env
        };
        let (sender, batches) = mpsc::channel();
        let config = settings(None, Variables::default());
        let tracer = OtelTracer::with_exporter(&config, &env, Arc::new(Sizes(sender)));
        for _ in 0..511 {
            drop(tracer.background(Component::FlagSource, "poll"));
        }
        assert_eq!(batches.try_recv(), Err(mpsc::TryRecvError::Empty));
        drop(tracer.background(Component::FlagSource, "poll"));
        // the clock has not moved: the full batch woke the task
        assert_eq!(batches.recv_timeout(Duration::from_secs(30)), Ok(512));
        for _ in 0..700 {
            drop(tracer.background(Component::FlagSource, "poll"));
        }
        tracer.shutdown(Duration::from_secs(30)).await.unwrap();
        drop(tracer);
        let rest: Vec<usize> = batches.iter().collect();
        assert_eq!(rest.iter().sum::<usize>(), 700, "{rest:?}");
        assert!(rest.iter().all(|size| *size <= 512), "{rest:?}");
    });
}

/// Tells that it was called and never ends.
struct Held(mpsc::Sender<()>);

impl SpanExport for Held {
    fn export(&self, _batch: Vec<SpanData>) -> ExportFuture<'_> {
        // the receiver outlives the tracer
        let _sent = self.0.send(());
        Box::pin(std::future::pending())
    }
}

#[test]
fn the_queue_holds_its_size_and_counts_the_rest() {
    run::run(|env, _log| async move {
        let mut config = settings(None, Variables::default());
        config.sdk =
            SdkSettings::read(|name| (name == "OTEL_BSP_MAX_QUEUE_SIZE").then(|| "2".to_owned()));
        let (sender, called) = mpsc::channel();
        let tracer = OtelTracer::with_exporter(&config, &env, Arc::new(Held(sender)));
        for _ in 0..2 {
            drop(tracer.background(Component::FlagSource, "poll"));
        }
        // the task holds that batch, so the queue is empty and stays as it is filled
        called.recv_timeout(Duration::from_secs(30)).unwrap();
        for _ in 0..10 {
            drop(tracer.background(Component::FlagSource, "poll"));
        }
        assert_eq!(tracer.dropped_spans(), 8);
        assert!(tracer.shutdown(Duration::from_millis(20)).await.is_err());
    });
}
