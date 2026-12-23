//! The batch processor: a bounded queue, a flush at shutdown, and the bound of that flush.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

#[path = "support/run.rs"]
mod run;
mod support;

use std::sync::Arc;
use std::time::Duration;

use run::settings;
use sr_core::trace::{Component, Tracer};
use sr_otel::{
    ExportFuture, InMemorySpanExporter, OtelTracer, SdkSettings, SpanData, SpanExport, Variables,
};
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
