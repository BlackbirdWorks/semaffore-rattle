//! One bound for the shutdown of both signals.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

#[path = "support/run.rs"]
mod run;

use std::future::{ready, Ready};
use std::io::Read;
use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use run::{run, settings};
use sr_core::poll::Waiter;
use sr_core::ratelimit::Elapsed;
use sr_core::source::BoxFuture;
use sr_core::trace::{Component, Tracer};
use sr_otel::{
    shutdown_bounded, shutdown_pair, InMemoryMetricExporter, InMemorySpanExporter, OtelTracer,
    RuntimeMetrics, ShutdownError, ShutdownOutcome, SignalShutdown, Variables,
};

#[derive(Default)]
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self, millis: u64) {
        self.0.fetch_add(millis, Ordering::SeqCst);
    }
}

impl Elapsed for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

struct PairCase {
    name: &'static str,
    traces: Option<(u64, Result<(), &'static str>)>,
    metrics: bool,
    want_bounds: (Option<u64>, Option<u64>),
}

#[test]
fn shutdown_pair_splits_the_bound_with_the_injected_clock() {
    let case = |name, traces, metrics, want_bounds| PairCase {
        name,
        traces,
        metrics,
        want_bounds,
    };
    let cases = [
        case(
            "traces takes nothing",
            Some((0, Ok(()))),
            true,
            (Some(1000), Some(1000)),
        ),
        case(
            "traces takes 400 ms",
            Some((400, Ok(()))),
            true,
            (Some(1000), Some(600)),
        ),
        case(
            "traces exceeds the bound",
            Some((1200, Ok(()))),
            true,
            (Some(1000), Some(0)),
        ),
        case(
            "traces fails after 300 ms and metrics still runs",
            Some((300, Err("trace failed"))),
            true,
            (Some(1000), Some(700)),
        ),
        case("traces absent", None, true, (None, Some(1000))),
        case(
            "metrics absent",
            Some((200, Ok(()))),
            false,
            (Some(1000), None),
        ),
        case("both absent", None, false, (None, None)),
    ];
    for case in cases {
        let clock = TestClock::default();
        let bounds = Mutex::new((None, None));
        let millis = |left: Duration| Some(u64::try_from(left.as_millis()).unwrap());
        let outcome = |result: Result<(), &str>| -> Result<(), ShutdownError> {
            result.map_err(|why| ShutdownError::Provider(why.to_owned()))
        };
        let traces = case.traces.map(|(spent, result)| {
            let (bounds, clock) = (&bounds, &clock);
            move |left| -> Ready<Result<(), ShutdownError>> {
                bounds.lock().unwrap().0 = millis(left);
                clock.advance(spent);
                ready(outcome(result))
            }
        });
        let metrics = case.metrics.then(|| {
            let bounds = &bounds;
            move |left| -> Ready<Result<(), ShutdownError>> {
                bounds.lock().unwrap().1 = millis(left);
                ready(Ok(()))
            }
        });
        let got: (SignalShutdown, SignalShutdown) = sr_rt::block_on(shutdown_pair(
            traces,
            metrics,
            Duration::from_millis(1000),
            &clock,
        ));
        assert_eq!(*bounds.lock().unwrap(), case.want_bounds, "{}", case.name);
        let want = (
            case.traces.map(|(_, result)| outcome(result)),
            case.metrics.then_some(Ok(())),
        );
        assert_eq!(got, want, "{}", case.name);
    }
}

/// Reaches the bound once the collector has the request, and records what it was asked to wait.
struct AtRequest {
    reached: Mutex<Option<sr_rt::oneshot::Receiver<()>>>,
    delays: Mutex<Vec<Duration>>,
}

impl Waiter for AtRequest {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        self.delays.lock().unwrap().push(delay);
        let reached = self.reached.lock().unwrap().take();
        Box::pin(async move {
            match reached {
                Some(reached) => {
                    let _told = reached.await;
                }
                None => std::future::pending().await,
            }
        })
    }
}

/// Takes one connection, tells that the request has begun and never answers.
fn silent_collector(told: sr_rt::oneshot::Sender<()>) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let thread = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut chunk = [0_u8; 1024];
        stream.read_exact(&mut chunk[..1]).unwrap();
        // the waiter may be gone already
        let _sent = told.send(());
        // the client closes when the shutdown is abandoned
        while stream.read(&mut chunk).is_ok_and(|n| n > 0) {}
    });
    (address, thread)
}

#[test]
fn shutdown_ends_at_the_bound_against_a_silent_collector() {
    for (name, with_metrics) in [("traces only", false), ("traces and metrics", true)] {
        let (told, reached) = sr_rt::oneshot::channel();
        let (address, collector) = silent_collector(told);
        let (ended, outcome) = mpsc::channel();
        run(|env, _log| async move {
            // neither the export timeout nor the bound may end it: only the waiter
            let variables = sr_otel::Variables::read(|key| {
                (key == "OTEL_EXPORTER_OTLP_TIMEOUT").then(|| "3600000".to_owned())
            });
            let config = settings(Some(address), variables);
            let tracer = Arc::new(OtelTracer::otlp(&config, &env).unwrap());
            let metrics = with_metrics.then(|| RuntimeMetrics::otlp(&config, &env).unwrap());
            drop(tracer.background(Component::FlagSource, "poll"));
            let waiter = AtRequest {
                reached: Mutex::new(Some(reached)),
                delays: Mutex::default(),
            };
            let bound = Duration::from_secs(3600);
            let got =
                shutdown_bounded(Some(tracer), metrics, bound, &TestClock::default(), &waiter)
                    .await;
            assert_eq!(*waiter.delays.lock().unwrap(), [bound], "{name}");
            ended.send(got).unwrap();
        });
        assert_eq!(outcome.try_recv(), Ok(ShutdownOutcome::TimedOut), "{name}");
        collector.join().unwrap();
    }
}

#[test]
fn shutdown_of_exporters_that_answer_completes_before_the_bound() {
    run(|env, _log| async move {
        let config = settings(None, Variables::default());
        let spans = Arc::new(InMemorySpanExporter::default());
        let tracer = Arc::new(OtelTracer::with_exporter(&config, &env, spans.clone()));
        let exporter = Arc::new(InMemoryMetricExporter::default());
        let metrics = RuntimeMetrics::with_exporter(&config, &env, exporter.clone());
        drop(tracer.background(Component::FlagSource, "poll"));
        let waiter = AtRequest {
            reached: Mutex::new(None),
            delays: Mutex::default(),
        };
        let got = shutdown_bounded(
            Some(tracer),
            Some(metrics),
            Duration::from_secs(3600),
            &TestClock::default(),
            &waiter,
        )
        .await;
        let want = ShutdownOutcome::Completed {
            traces: Some(Ok(())),
            metrics: Some(Ok(())),
        };
        assert_eq!(got, want);
        assert_eq!(spans.finished_spans().len(), 1);
        assert_eq!(exporter.finished_metrics().len(), 1);
    });
}
