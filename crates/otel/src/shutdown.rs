//! Flush and stop both signals within one bound.

use sr_core::source::BoxFuture;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::Waiter;
use sr_core::ratelimit::Elapsed;
use sr_rt::{race2, Race2};

use crate::{OtelTracer, RuntimeMetrics, ShutdownError};

/// Result of shutting down a single telemetry signal (`None` when that signal was not enabled).
pub type SignalShutdown = Option<Result<(), ShutdownError>>;

/// Outcome of [`shutdown_bounded`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShutdownOutcome {
    /// Both signals finished shutting down within the bound.
    Completed {
        /// Result of shutting down the tracer, when enabled.
        traces: SignalShutdown,
        /// Result of shutting down the metrics, when enabled.
        metrics: SignalShutdown,
    },
    /// The bound expired before shutdown finished; what was still running is aborted.
    TimedOut,
}

/// Run the trace and metric shutdowns one after the other, sharing one `bound` measured by `clock`: the metrics get
/// what the traces left, and run also when the traces failed.
pub async fn shutdown_pair<T, TF, M, MF>(
    traces: Option<T>,
    metrics: Option<M>,
    bound: Duration,
    clock: &dyn Elapsed,
) -> (SignalShutdown, SignalShutdown)
where
    T: FnOnce(Duration) -> TF,
    TF: Future<Output = Result<(), ShutdownError>>,
    M: FnOnce(Duration) -> MF,
    MF: Future<Output = Result<(), ShutdownError>>,
{
    let started = clock.elapsed();
    let traces = match traces {
        Some(stop) => Some(stop(bound).await),
        None => None,
    };
    let spent = clock.elapsed().saturating_sub(started);
    let metrics = match metrics {
        Some(stop) => Some(stop(bound.saturating_sub(spent)).await),
        None => None,
    };
    (traces, metrics)
}

/// Flush and stop the tracer and the metrics, abandoned once `waiter` reaches `bound`.
pub async fn shutdown_bounded(
    traces: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    bound: Duration,
    clock: &dyn Elapsed,
    waiter: &dyn Waiter,
) -> ShutdownOutcome {
    // TODO(rattle-route): boxed to get past compiler proof bug, remove
    let run: BoxFuture<'_, ShutdownOutcome> = Box::pin(shutdown_bounded_unboxed(
        traces, metrics, bound, clock, waiter,
    ));
    run.await
}

async fn shutdown_bounded_unboxed(
    traces: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    bound: Duration,
    clock: &dyn Elapsed,
    waiter: &dyn Waiter,
) -> ShutdownOutcome {
    let both = shutdown_pair(
        traces.map(|tracer| move |left| async move { tracer.shutdown(left).await }),
        metrics.map(|metrics| move |left| async move { metrics.shutdown(left).await }),
        bound,
        clock,
    );
    match race2(both, waiter.wait(bound)).await {
        Race2::First((traces, metrics)) => ShutdownOutcome::Completed { traces, metrics },
        Race2::Second(()) => ShutdownOutcome::TimedOut,
    }
}
