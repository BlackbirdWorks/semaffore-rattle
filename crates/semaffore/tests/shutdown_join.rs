//! The end of the run joins its background tasks on one bound and aborts what is still running (semaphore
//! `joinLoops`), so nothing of a task that was cut runs while the telemetry stops.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::{ready, Future};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use common::run;
use semaffore::app::{
    cut_by_hard_stop, end_run, join_bounded, spawn_flusher, stop_tasks, RunError, TELEMETRY_BOUND,
};
use sr_core::flush::{FlushSettings, Flusher};
use sr_core::poll::Waiter;
use sr_core::source::BoxFuture;
use sr_core::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};
use sr_log::Logger;
use sr_rt::{race2, watch, ManualTimer, Race2, Semaphore, Timer};

const BOUND: Duration = Duration::from_millis(200);

/// A waiter that only [`ManualWaiter::tick`] ends.
struct ManualWaiter(Semaphore);

impl ManualWaiter {
    fn new() -> Arc<Self> {
        Arc::new(Self(Semaphore::new(0)))
    }

    fn tick(&self) {
        self.0.add_permits(1);
    }
}

impl Waiter for ManualWaiter {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Ok(permit) = self.0.acquire().await {
                permit.forget();
            }
        })
    }
}

/// One look at `future`: none while it is pending.
async fn look<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
    match race2(future, ready(())).await {
        Race2::First(output) => Some(output),
        Race2::Second(()) => None,
    }
}

/// Poll `stage` until `sleepers` waits of the clock are open.
async fn until_waiting<F: Future + Unpin>(
    stage: &mut F,
    timer: &ManualTimer,
    sleepers: usize,
    name: &str,
) {
    let began = Instant::now();
    loop {
        assert!(look(stage).await.is_none(), "{name}: ended too soon");
        if timer.sleepers() >= sleepers {
            return;
        }
        assert!(began.elapsed() < common::BOUND, "{name}: not waiting");
        std::thread::yield_now();
    }
}

/// Tells when it is dropped: the future that held it is gone.
struct Gone(watch::Sender<bool>);

impl Gone {
    fn new() -> (Self, watch::Receiver<bool>) {
        let (sender, receiver) = watch::channel(false);
        (Self(sender), receiver)
    }
}

impl Drop for Gone {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

/// A store call that never returns; it counts its calls.
struct StuckSink {
    calls: watch::Sender<usize>,
    gone: watch::Sender<bool>,
}

impl UsageSink for StuckSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let guard = Gone(self.gone.clone());
        let calls = *self.calls.borrow() + 1;
        self.calls.send_replace(calls);
        Box::pin(async move {
            let _guard = guard;
            std::future::pending::<Result<(), UsageError>>().await
        })
    }
}

/// A stuck sink with its count of calls and the news of a dropped call.
fn stuck_sink() -> (
    Arc<StuckSink>,
    watch::Receiver<usize>,
    watch::Receiver<bool>,
) {
    let (calls, called) = watch::channel(0);
    let (gone, dropped) = watch::channel(false);
    (Arc::new(StuckSink { calls, gone }), called, dropped)
}

/// A flusher of `answers` counted answers of one flag.
fn flusher(
    sink: Arc<dyn UsageSink>,
    answers: usize,
    drain_timeout: Duration,
    timer: &Arc<ManualTimer>,
) -> Arc<Flusher> {
    let ledger = Arc::new(UsageLedger::new());
    for _ in 0..answers {
        ledger.retain("s", std::iter::once("a")).count("a", 100);
    }
    let timer: Arc<dyn Timer> = Arc::<ManualTimer>::clone(timer);
    let settings = FlushSettings {
        drain_timeout,
        ..FlushSettings::default()
    };
    Arc::new(Flusher::new("usage", ledger, sink, settings, timer))
}

fn on(timer: &Arc<ManualTimer>) -> (Arc<dyn Timer>, Logger) {
    let timer: Arc<dyn Timer> = Arc::<ManualTimer>::clone(timer);
    (timer, Logger::disabled())
}

#[test]
fn a_flusher_stuck_in_a_store_call_is_aborted_at_the_bound_and_does_not_run_on() {
    run(|handle| async move {
        let name = "one store call that never returns";
        let timer = Arc::new(ManualTimer::new());
        let (sink, mut called, gone) = stuck_sink();
        let flusher = flusher(sink, 1, Duration::from_secs(5), &timer);
        let waiter = ManualWaiter::new();
        let (stop, stopped) = watch::channel(false);
        let task = spawn_flusher(
            &handle,
            flusher,
            Arc::<ManualWaiter>::clone(&waiter),
            stopped,
        );
        waiter.tick();
        called.wait_for(|calls| *calls == 1).await.unwrap();
        assert!(!*gone.borrow(), "{name}: the call is still held open");
        let _ = stop.send(true);
        let mut join = pin!(join_bounded(timer.as_ref(), task, BOUND));
        assert_eq!(look(&mut join).await, None, "{name}: inside the bound");
        timer.advance(BOUND);
        assert!(!join.await, "{name}: the bound cut the task");
        // the flusher and the call it held are dropped by now, not left to run: nothing of it moves again
        assert!(
            *gone.borrow(),
            "{name}: the store call was dropped with the task"
        );
        waiter.tick();
        assert_eq!(*called.borrow(), 1, "{name}: no call after the abort");
    });
}

#[test]
fn a_task_is_joined_at_the_bound_or_ended_by_itself() {
    struct Case {
        name: &'static str,
        stuck: bool,
        want: bool,
    }
    let cases = [
        Case {
            name: "a task that ends by itself",
            stuck: false,
            want: true,
        },
        Case {
            name: "a task that never ends",
            stuck: true,
            want: false,
        },
    ];
    for case in cases {
        run(|handle| async move {
            let timer = ManualTimer::new();
            let (guard, gone) = Gone::new();
            let stuck = case.stuck;
            let task = handle.spawn(async move {
                let _guard = guard;
                if stuck {
                    std::future::pending::<()>().await;
                }
            });
            let mut join = pin!(join_bounded(&timer, task, BOUND));
            let ended = match look(&mut join).await {
                Some(ended) => ended,
                None => {
                    if stuck {
                        timer.advance(BOUND);
                    }
                    join.await
                }
            };
            assert_eq!(ended, case.want, "{}", case.name);
            assert!(
                *gone.borrow(),
                "{}: the task is gone when the join returns",
                case.name
            );
        });
    }
}

/// Go `TestShutdownSecondSignalEndsTheExporterWindow`: the flusher sits in a store call that never returns, the bound
/// is a minute, and the second signal ends the stage at once.
#[test]
fn a_second_signal_ends_the_exporter_window() {
    run(|handle| async move {
        let name = "a store call that never returns, a bound of a minute";
        let bound = Duration::from_secs(60);
        let timer = Arc::new(ManualTimer::new());
        let (sink, mut called, mut gone) = stuck_sink();
        let flusher = flusher(sink, 1, bound, &timer);
        let waiter = ManualWaiter::new();
        let (stop, stopped) = watch::channel(false);
        let (hard, mut hard_rx) = watch::channel(false);
        let task = spawn_flusher(
            &handle,
            Arc::clone(&flusher),
            Arc::<ManualWaiter>::clone(&waiter),
            stopped,
        );
        waiter.tick();
        called.wait_for(|calls| *calls == 1).await.unwrap();
        let _ = stop.send(true);
        let stage = stop_tasks(
            on(&timer),
            Some((task, flusher)),
            Vec::new(),
            Vec::new(),
            bound,
        );
        let mut window = pin!(cut_by_hard_stop(stage, &mut hard_rx));
        // the window is open: nothing ends it but the second signal
        assert_eq!(
            look(&mut window).await,
            None,
            "{name}: the window ended by itself"
        );
        timer.advance(BOUND);
        assert_eq!(
            look(&mut window).await,
            None,
            "{name}: the window ended by itself"
        );
        let _ = hard.send(true);
        assert_eq!(window.await, None, "{name}: the stage was cut");
        gone.wait_for(|gone| *gone).await.unwrap();
    });
}

/// A store that takes `delay` for each write and counts the records it was given.
struct SlowSink {
    delay: Duration,
    timer: Arc<ManualTimer>,
    written: Arc<AtomicUsize>,
}

impl UsageSink for SlowSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async move {
            // the delay is the thing under test: a sink that is slower or faster than the drain time
            sr_rt::sleep(self.timer.as_ref(), self.delay).await;
            let count = records
                .iter()
                .map(|record| usize::try_from(record.count).unwrap_or(0))
                .sum::<usize>();
            self.written.fetch_add(count, Ordering::SeqCst);
            Ok(())
        })
    }
}

/// Go `drainEvents`: the store is slow, the timeout is shorter than the window, and every count is written; a flusher
/// that never ends is cut at its own window and takes nothing from the time the other tasks have.
#[test]
fn the_exporter_window_is_its_own_and_the_rest_keeps_the_timeout() {
    struct Case {
        name: &'static str,
        delay: Option<Duration>,
        window: Duration,
        remaining: Duration,
        stuck_task: bool,
        /// The advances of the clock that end the stages, each with the sleepers there are by then.
        steps: &'static [(usize, u64)],
        want: (usize, bool, Duration),
    }
    let cases = [
        Case {
            name: "a slow store, window longer than the timeout",
            delay: Some(Duration::from_secs(5)),
            window: Duration::from_secs(10),
            remaining: Duration::from_secs(2),
            stuck_task: false,
            steps: &[(3, 5)],
            want: (5, true, Duration::from_secs(5)),
        },
        Case {
            name: "a stuck store is cut at the window, a stuck task at the timeout after it",
            delay: None,
            window: Duration::from_secs(4),
            remaining: Duration::from_secs(2),
            stuck_task: true,
            steps: &[(2, 4), (1, 2)],
            want: (0, false, Duration::from_secs(6)),
        },
    ];
    for case in cases {
        run(|handle| async move {
            let timer = Arc::new(ManualTimer::new());
            let written = Arc::new(AtomicUsize::new(0));
            let sink: Arc<dyn UsageSink> = match case.delay {
                Some(delay) => Arc::new(SlowSink {
                    delay,
                    timer: Arc::clone(&timer),
                    written: Arc::clone(&written),
                }),
                None => stuck_sink().0,
            };
            let flusher = flusher(sink, 5, case.window, &timer);
            let (stop, stopped) = watch::channel(false);
            let task = spawn_flusher(&handle, Arc::clone(&flusher), ManualWaiter::new(), stopped);
            let _ = stop.send(true);
            let tasks = if case.stuck_task {
                vec![handle.spawn(std::future::pending::<()>())]
            } else {
                Vec::new()
            };
            let started = timer.now();
            let mut stage = pin!(stop_tasks(
                on(&timer),
                Some((task, flusher)),
                tasks,
                Vec::new(),
                case.remaining
            ));
            for (sleepers, seconds) in case.steps {
                // the stage is looked at until it waits for the clock: it first joins what the last advance ended
                until_waiting(&mut stage, &timer, *sleepers, case.name).await;
                timer.advance(Duration::from_secs(*seconds));
            }
            let all = stage.await;
            let elapsed = timer.now().saturating_duration_since(started);
            assert_eq!(
                (written.load(Ordering::SeqCst), all, elapsed),
                case.want,
                "{}",
                case.name
            );
        });
    }
}

/// Go `stopTelemetryBound`: the last stage has a bound of its own, whatever the shutdown timeout is.
#[test]
fn telemetry_stops_on_a_bound_of_its_own() {
    run(|handle| async move {
        let (_hard, hard_rx) = watch::channel(false);
        let seen = Arc::new(OnceLock::new());
        let taken = Arc::clone(&seen);
        let result = end_run(
            &Logger::disabled(),
            Ok(()),
            async { true },
            move |bound| async move {
                let _ = taken.set(bound);
            },
            hard_rx,
            handle.spawn(async {}),
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(seen.get(), Some(&TELEMETRY_BOUND));
        assert_eq!(TELEMETRY_BOUND, Duration::from_secs(3));
    });
}

/// Go `TestShutdownSecondSignalEndsTheLastStage` holds the core stop, which is `tasks` here; `stopTelemetry` returns
/// nothing, so a cut telemetry stage is not an error.
#[test]
fn a_second_signal_ends_the_core_stop_with_an_error_and_the_telemetry_stop_without_one() {
    struct Case {
        name: &'static str,
        hold_tasks: bool,
        want_hard_stop: bool,
    }
    let cases = [
        Case {
            name: "core stop held",
            hold_tasks: true,
            want_hard_stop: true,
        },
        Case {
            name: "telemetry stop held",
            hold_tasks: false,
            want_hard_stop: false,
        },
    ];
    for case in cases {
        run(|handle| async move {
            let (hard, hard_rx) = watch::channel(false);
            let hold_tasks = case.hold_tasks;
            let log = Logger::disabled();
            let mut ending = pin!(end_run(
                &log,
                Ok(()),
                async move {
                    if hold_tasks {
                        std::future::pending::<()>().await;
                    }
                    true
                },
                |_| std::future::pending::<()>(),
                hard_rx,
                handle.spawn(async {}),
            ));
            assert!(
                look(&mut ending).await.is_none(),
                "{}: the held stage ended by itself",
                case.name
            );
            let _ = hard.send(true);
            let result = ending.await;
            assert_eq!(
                matches!(result, Err(RunError::HardStop)),
                case.want_hard_stop,
                "{}: {result:?}",
                case.name
            );
            assert!(
                result.is_ok() != case.want_hard_stop,
                "{}: only the hard stop is an error",
                case.name
            );
        });
    }
}

#[test]
fn a_stop_that_is_never_polled_aborts_its_tasks() {
    run(|handle| async move {
        let name = "one task that never ends";
        let timer = Arc::new(ManualTimer::new());
        let (ends, mut gone) = Gone::new();
        let task = handle.spawn(async move {
            let _ends = ends;
            std::future::pending::<()>().await;
        });
        drop(stop_tasks(on(&timer), None, vec![task], Vec::new(), BOUND));
        assert!(gone.wait_for(|gone| *gone).await.is_ok(), "{name}");
    });
}
