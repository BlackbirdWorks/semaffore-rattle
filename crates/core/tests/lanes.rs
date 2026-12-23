//! Every place is polled by a lane of its own (semaphore `polling.lane`): a place that hangs or fails delays no
//! other place, an asked pass wakes the lane of its place only, and what the lanes serve is merged in the order of the
//! configuration, never in the order they end.
//!
//! The sources are in-memory doubles that the test holds, hangs or fails. The schedule and the bound of a pass have
//! waiters that the test ticks: no real time passes and nothing sleeps. A wait on a pass counts what the double saw.
//! A panic ends the process, so semaffore's rows of a place that panics are not here.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sr_core::cache::{SetRecord, SnapshotCache};
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::{PollSettings, Spread, TimerWaiter, Waiter};
use sr_core::ratelimit::{Elapsed, Monotonic};
use sr_core::refresh::Places;
use sr_core::report::IncompleteSource;
use sr_core::secret::decode_base64;
use sr_core::segments::{CallBound, ConnStates, SegmentSetup, Ticker};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{Readiness, Registry, Status};
use sr_core::supervisor::{run_lanes, LaneCount, Schedule};
use sr_rt::{watch, Handle, JoinHandle, ManualTimer, Semaphore};
use support::{logger, run_workers, within, ManualWaiter};

struct StillTicker;

impl Ticker for StillTicker {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

fn lines_with(logs: &sr_log::Capture, part: &str) -> usize {
    logs.text()
        .lines()
        .filter(|line| line.contains(part))
        .count()
}

const SET: &str = "name: x\nflags:\n  - key: f.yaml\n";
const ONE: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const TWO: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\ntwo:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(60);
const SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";
/// API keys, in base64.
const SERVED_KEY: &str = "b2xkLWtleQ==";
const OTHER_KEY: &str = "bmV3LWtleQ==";

/// A flag source that the test steers.
struct Double {
    files: Mutex<BTreeMap<String, String>>,
    lists: watch::Sender<u64>,
    /// Listings of anything else: the requests for flag files.
    file_lists: AtomicU64,
    hang: AtomicBool,
    fail: AtomicBool,
    /// A prefix that can never be listed.
    denied: Mutex<Option<&'static str>>,
    gated: AtomicBool,
    gate: Semaphore,
    /// The listing parks its thread (a synchronous wait, not a task wait) until the test lets it go.
    block: AtomicBool,
    parked: watch::Sender<u64>,
    let_go: Mutex<std::sync::mpsc::Receiver<()>>,
    go: std::sync::mpsc::Sender<()>,
    /// The drop of a hung listing parks its thread until the test lets it go: its lane cannot be joined meanwhile.
    hold_drop: AtomicBool,
    dropping: watch::Sender<u64>,
    /// What every read of a flag file answers instead of the file.
    read_fails: Mutex<Option<fn() -> SourceError>>,
    /// A file whose next read never ends.
    hang_read: Mutex<Option<&'static str>>,
    /// Files that cannot be read, by name.
    unreadable: Mutex<Vec<&'static str>>,
    /// What the listing of the flag set files answers instead of the files.
    list_fails: Mutex<Option<fn() -> SourceError>>,
}

/// Held by a hung listing of a double with `hold_drop`.
struct HeldDrop<'a>(&'a Double);

impl Drop for HeldDrop<'_> {
    fn drop(&mut self) {
        self.0.dropping.send_modify(|n| n.saturating_add(1));
        let _ = self
            .0
            .let_go
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv_timeout(GUARD);
    }
}

impl Double {
    fn new(set: &str, flags: &str) -> Arc<Self> {
        let files = BTreeMap::from([
            ("sets/x.yaml".to_owned(), set.to_owned()),
            ("f.yaml".to_owned(), flags.to_owned()),
        ]);
        let (go, let_go) = std::sync::mpsc::channel();
        Arc::new(Self {
            block: AtomicBool::new(false),
            parked: watch::channel(0).0,
            let_go: Mutex::new(let_go),
            go,
            hold_drop: AtomicBool::new(false),
            dropping: watch::channel(0).0,
            read_fails: Mutex::new(None),
            unreadable: Mutex::new(Vec::new()),
            hang_read: Mutex::new(None),
            list_fails: Mutex::new(None),
            files: Mutex::new(files),
            lists: watch::channel(0).0,
            file_lists: AtomicU64::new(0),
            hang: AtomicBool::new(false),
            fail: AtomicBool::new(false),
            denied: Mutex::new(None),
            gated: AtomicBool::new(false),
            gate: Semaphore::new(0),
        })
    }

    fn files(&self) -> MutexGuard<'_, BTreeMap<String, String>> {
        self.files.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn put(&self, key: &str, text: &str) {
        self.files().insert(key.to_owned(), text.to_owned());
    }

    fn lists(&self) -> u64 {
        *self.lists.borrow()
    }

    async fn listed(&self, count: u64) {
        let mut seen = self.lists.subscribe();
        let reached = within(GUARD, seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    async fn steer(&self) -> Result<(), SourceError> {
        if self.block.load(Ordering::SeqCst) {
            self.parked.send_modify(|n| n.saturating_add(1));
            // a thread that is blocked, bounded: the test lets it go
            let _ = self
                .let_go
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(GUARD);
        }
        if self.hang.load(Ordering::SeqCst) {
            let _held = self
                .hold_drop
                .load(Ordering::SeqCst)
                .then(|| HeldDrop(self));
            self.parked.send_modify(|n| n.saturating_add(1));
            std::future::pending::<()>().await;
        }
        if self.gated.load(Ordering::SeqCst) {
            if let Ok(permit) = self.gate.acquire().await {
                permit.forget();
            }
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(SourceError::failed("down"));
        }
        Ok(())
    }

    async fn dropping(&self) {
        let mut seen = self.dropping.subscribe();
        let reached = within(GUARD, seen.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the hung listing was never dropped");
    }

    async fn parked(&self) {
        let mut seen = self.parked.subscribe();
        let reached = within(GUARD, seen.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the listing never blocked its thread");
    }

    fn let_go(&self) {
        self.block.store(false, Ordering::SeqCst);
        let _ = self.go.send(());
    }

    fn info(key: &str, text: &str) -> ObjectInfo {
        ObjectInfo {
            key: key.to_owned(),
            version: Version::new(format!("{:x}", text.len())),
            size: None,
            modified: None,
        }
    }
}

impl Source for Double {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if *self.denied.lock().unwrap_or_else(PoisonError::into_inner) == Some(prefix) {
                return Err(SourceError::Denied);
            }
            // only the listing of the flag set files is a pass of the place; the listing of a flag file is part of it
            if prefix.starts_with("set") {
                self.lists.send_modify(|n| n.saturating_add(1));
                self.steer().await?;
                let fails = *self
                    .list_fails
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(error) = fails {
                    return Err(error());
                }
            }
            if !prefix.starts_with("set") {
                self.file_lists.fetch_add(1, Ordering::SeqCst);
            }
            let files = self.files();
            Ok(files
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| Self::info(key, text))
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let hangs = self
                .hang_read
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take_if(|name| *name == key);
            if hangs.is_some() {
                self.parked.send_modify(|n| n.saturating_add(1));
                std::future::pending::<()>().await;
            }
            let fails = *self
                .read_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(error) = fails.filter(|_| !key.starts_with("sets/")) {
                return Err(error());
            }
            if self
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&key)
            {
                return Err(SourceError::failed("down"));
            }
            let text = self
                .files()
                .get(key)
                .cloned()
                .ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(format!("{:x}", text.len())),
                body: text.into_bytes(),
            })
        })
    }
}

/// A relay's poll loop over doubles, on waiters the test ticks.
struct Rig {
    registry: Arc<Registry>,
    status: Arc<Status>,
    schedule: Arc<ManualWaiter>,
    bound: Arc<ManualWaiter>,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    places: Arc<Places>,
    count: LaneCount,
    sources: watch::Sender<Vec<SetSource>>,
    logs: sr_log::Capture,
}

impl Rig {
    /// A loader for the doubles at `which`, each one a place (connection `c<index>`).
    fn loader(
        handle: &Handle,
        doubles: &[Arc<Double>],
        which: &[usize],
        registry: &Arc<Registry>,
        status: &Arc<Status>,
    ) -> Loader {
        let sources: BTreeMap<String, Arc<dyn Source>> = doubles
            .iter()
            .enumerate()
            .map(|(i, double)| {
                let source: Arc<dyn Source> = Arc::<Double>::clone(double);
                (format!("c{i}"), source)
            })
            .collect();
        let cfg = LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: which
                .iter()
                .map(|i| SetSource {
                    connection: format!("c{i}"),
                    prefix: Some("sets/".to_owned()),
                    key: None,
                })
                .collect(),
            default_set: None,
        };
        Loader::new(
            handle,
            cfg,
            sources,
            Arc::clone(registry),
            Arc::clone(status),
        )
        .with_refused_span_headers(&["x-team".to_owned()])
        .with_segments(SegmentSetup {
            states: ConnStates::default(),
            call: CallBound::new(
                None,
                Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
            ),
            stores: BTreeMap::new(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(StillTicker),
            lru: None,
            max_id: 0,
        })
    }

    fn start(handle: &Handle, doubles: &[Arc<Double>]) -> Self {
        let which: Vec<usize> = (0..doubles.len()).collect();
        Self::start_with(handle, doubles, &which)
    }

    fn start_with(handle: &Handle, doubles: &[Arc<Double>], which: &[usize]) -> Self {
        Self::start_cached(handle, doubles, which, None)
    }

    fn start_cached(
        handle: &Handle,
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Saved>,
    ) -> Self {
        let (log, logs) = logger();
        let registry = Arc::new(Registry::new().with_logger(log));
        let status = Arc::new(Status::new());
        let schedule = Arc::new(ManualWaiter::new());
        let bound = Arc::new(ManualWaiter::new());
        let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
        let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&schedule);
        let places = Arc::new(Places::new(
            handle,
            doubles.len().saturating_add(1),
            Duration::ZERO,
            &clock,
            &waiter,
        ));
        let (sources, changed) = watch::channel(Vec::new());
        let mut loader = Self::loader(handle, doubles, which, &registry, &status)
            .with_place_map(places.map())
            .with_reload(changed);
        if let Some(cache) = cache {
            loader = loader.with_cache(Box::new(cache));
        }
        let (stop, stopped) = watch::channel(false);
        let count = LaneCount::default();
        let owner = handle.clone();
        let task = owner.spawn({
            let counted = count.clone();
            let (schedule, bound, places) = (
                Arc::<ManualWaiter>::clone(&schedule),
                Arc::<ManualWaiter>::clone(&bound),
                Arc::clone(&places),
            );
            async move {
                let (schedule, bound): (Arc<dyn Waiter>, Arc<dyn Waiter>) = (schedule, bound);
                run_lanes(
                    loader,
                    Schedule {
                        settings: PollSettings::default(),
                        waits: (schedule, bound),
                        spread: Spread::new(7),
                        timer: Arc::new(ManualTimer::new()),
                    },
                    stopped,
                    Some(places),
                    Some(counted),
                )
                .await;
            }
        });
        Self {
            registry,
            status,
            schedule,
            bound,
            stop,
            task,
            places,
            count,
            sources,
            logs,
        }
    }

    async fn passes(&self, count: u64) {
        let mut seen = self.status.subscribe();
        let reached = within(GUARD, seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    fn flags_of_x(&self) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == "x")
            .map(|set| set.flags.len())
    }

    fn serves(&self, name: &str) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.flags.len())
    }

    fn segmented(&self, name: &str) -> bool {
        self.registry
            .load()
            .sets()
            .any(|set| set.name == name && set.segments.as_ref().is_some_and(|h| h.0.defines("s")))
    }

    /// Tick the schedule until `done` holds: a tick releases one lane, whichever waits first.
    async fn tick_until(&self, what: &str, done: impl Fn() -> bool) {
        for _ in 0..60 {
            if done() {
                return;
            }
            let before = self.status.passes();
            self.schedule.tick();
            self.passes(before.saturating_add(1)).await;
        }
        assert!(done(), "{what}");
    }

    /// Another spelling of the prefix: a new place that covers the flag set files of the first one.
    fn respell(&self) {
        self.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: Some("sets".to_owned()),
            key: None,
        }]);
    }

    async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = within(GUARD, self.task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "every lane is joined at the stop"
        );
    }
}

#[test]
fn a_hanging_place_does_not_delay_the_others() {
    run_workers(4, |handle| async move {
        let (a, b) = (
            Double::new(SET, ONE),
            Double::new("name: y\nflags:\n  - key: f.yaml\n", TWO),
        );
        a.hang.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.listed(1).await;
        b.listed(1).await;
        rig.passes(1).await;
        for round in 2..=4 {
            rig.schedule.tick();
            b.listed(round).await;
        }
        assert_eq!(
            a.lists(),
            1,
            "the place that hangs is one attempt, never a pile"
        );
        assert!(b.lists() >= 4, "the other place kept its schedule");
        assert!(
            rig.registry.load().sets().any(|set| set.name == "y"),
            "the flag set of the other place serves while this place was never read"
        );
        assert_eq!(
            rig.status.readiness(),
            Readiness::NotReady("flag-source-unread"),
            "a place never read keeps the relay unready"
        );
        rig.stopped().await;
    });
}

#[test]
fn a_failing_place_leaves_the_others_unaffected() {
    run_workers(4, |handle| async move {
        let (a, b) = (
            Double::new(SET, ONE),
            Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
        );
        a.fail.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        b.listed(1).await;
        rig.passes(2).await;
        b.put("f.yaml", TWO);
        let registry = Arc::clone(&rig.registry);
        rig.tick_until("the change of the healthy place arrives", || {
            registry
                .load()
                .sets()
                .any(|set| set.name == "y" && set.flags.len() == 2)
        })
        .await;
        assert!(a.lists() >= 1);
        rig.stopped().await;
    });
}

#[test]
fn a_pass_past_its_bound_is_abandoned_and_the_lane_reads_again() {
    run_workers(4, |handle| async move {
        let (a, b) = (
            Double::new(SET, ONE),
            Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
        );
        a.hang.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.parked().await;
        b.listed(1).await;
        rig.passes(1).await;
        a.hang.store(false, Ordering::SeqCst);
        rig.bound.tick();
        // both lanes wait on the one bound waiter: the tick is taken by the abandoned pass before a schedule tick lets the
        // other lane start a pass that could take it
        rig.passes(2).await;
        let registry = Arc::clone(&rig.registry);
        rig.tick_until("the abandoned place reads again", || {
            registry.load().sets().any(|set| set.name == "x")
        })
        .await;
        assert!(a.lists() >= 2);
        rig.stopped().await;
    });
}

/// Go `lane.guardedPass` and `merged.failed`: a pass that runs past its bound is a failed pass of its place, so a
/// relay whose every place fails its first look says `flag-source-unread` (not `starting`) and has ended its start.
#[test]
fn a_first_pass_that_is_abandoned_leaves_the_place_unread() {
    run_workers(4, |handle| async move {
        let a = Double::new(SET, ONE);
        a.hang.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a)]);
        a.parked().await;
        rig.bound.tick();
        rig.passes(1).await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
        assert!(
            rig.status.started(),
            "/startupz is 200 once the first look has ended"
        );
        assert!(!rig.status.flag_sources_read(), "the place is still unread");
        rig.stopped().await;
    });
}

/// A place that served flags and then is abandoned on every pass keeps serving them and shows as degraded.
#[test]
fn a_place_that_served_and_then_fails_every_pass_is_degraded() {
    run_workers(4, |handle| async move {
        let a = Double::new(SET, ONE);
        let rig = Rig::start(&handle, &[Arc::clone(&a)]);
        rig.passes(1).await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("serving"),
            "before"
        );
        let before = rig.status.passes();
        rig.schedule.tick();
        rig.passes(before.saturating_add(1)).await;
        let before = rig.status.passes();
        // one scheduled pass hangs and runs past its bound
        a.hang.store(true, Ordering::SeqCst);
        rig.schedule.tick();
        a.parked().await;
        rig.bound.tick();
        rig.passes(before.saturating_add(1)).await;
        assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
        assert_eq!(rig.flags_of_x(), Some(1), "still served");
        rig.stopped().await;
    });
}

#[test]
fn the_first_definition_wins_whichever_place_ends_first() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            a_first: bool,
        }
        let cases = [
            Case {
                name: "the first place ends first",
                a_first: true,
            },
            Case {
                name: "the first place ends last",
                a_first: false,
            },
        ];
        for case in cases {
            let (a, b) = (Double::new(SET, ONE), Double::new(SET, TWO));
            for double in [&a, &b] {
                double.gated.store(true, Ordering::SeqCst);
            }
            let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
            a.listed(1).await;
            b.listed(1).await;
            let (first, second) = if case.a_first { (&a, &b) } else { (&b, &a) };
            first.gate.add_permits(1);
            rig.passes(1).await;
            let alone = if case.a_first { 1 } else { 2 };
            assert_eq!(
                rig.flags_of_x(),
                Some(alone),
                "{}: the place that ended serves until the other one ends",
                case.name
            );
            second.gate.add_permits(1);
            rig.passes(2).await;
            assert_eq!(
                rig.flags_of_x(),
                Some(1),
                "{}: the first place in the configuration wins",
                case.name
            );
            rig.stopped().await;
        }
    });
}

#[test]
fn an_asked_pass_wakes_its_own_place_only_and_starves_nobody() {
    run_workers(4, |handle| async move {
        let (a, b) = (
            Double::new(SET, ONE),
            Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
        );
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.listed(1).await;
        b.listed(1).await;
        rig.passes(2).await;
        let gate = rig.places.get(0).unwrap().clone();
        for asked in 1..=3 {
            within(GUARD, gate.refresh_for(None))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(a.lists(), 1 + asked, "each ask is one pass of its place");
            assert_eq!(b.lists(), 1, "the other place is not touched by the asks");
        }
        let (da, db) = (Arc::clone(&a), Arc::clone(&b));
        rig.tick_until("both places read at their schedule", || {
            da.lists() >= 5 && db.lists() >= 2
        })
        .await;
        rig.stopped().await;
    });
}

/// Go `nudged` (`clearMisses`): a pass that a caller asked for looks again for a missing file, one of the schedule that
/// is inside its wait does not.
#[test]
fn an_asked_pass_looks_again_for_a_missing_file() {
    run_workers(4, |handle| async move {
        let a = Double::new(SET, ONE);
        a.files().remove("f.yaml");
        let rig = Rig::start(&handle, &[Arc::clone(&a)]);
        let asked = || a.file_lists.load(Ordering::SeqCst);
        rig.passes(1).await;
        assert_eq!(asked(), 1);
        rig.schedule.tick();
        rig.passes(2).await;
        assert_eq!(asked(), 1, "inside the wait");
        let gate = rig.places.get(0).unwrap().clone();
        // the pass has a failure or not: only that it ran counts here
        let ran = within(GUARD, gate.refresh_for(None)).await;
        assert!(ran.is_ok(), "the asked pass ended");
        assert_eq!(asked(), 2, "asked for, so looked for again");
        rig.stopped().await;
    });
}

#[test]
fn shutdown_joins_every_lane_while_one_place_hangs() {
    run_workers(4, |handle| async move {
        let (a, b) = (
            Double::new(SET, ONE),
            Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
        );
        a.hang.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.listed(1).await;
        b.listed(1).await;
        rig.stopped().await;
    });
}

const Y_SET: &str = "name: y\nflags:\n  - key: f.yaml\n";

/// A lane whose source blocks its thread holds no other lane (the lanes are tasks on all the workers).
#[test]
fn a_lane_that_blocks_its_thread_does_not_stop_another_lane() {
    run_workers(2, |handle| async move {
        let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, TWO));
        a.block.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.parked().await;
        b.listed(1).await;
        for round in 2..=4 {
            rig.schedule.tick();
            b.listed(round).await;
        }
        assert_eq!(a.lists(), 1, "the blocked lane is still in its first pass");
        assert_eq!(rig.serves("y"), Some(2), "the other lane serves");
        a.let_go();
        rig.stopped().await;
    });
}

/// The stop reaches a lane that cannot see it: after the bound the lane is aborted, after a second bound it is left
/// behind and `run_lanes` returns (a blocked thread cannot be stopped, and must not hold the shutdown).
#[test]
fn shutdown_returns_when_a_lane_is_stuck_on_a_blocked_thread() {
    run_workers(2, |handle| async move {
        let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
        a.block.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.parked().await;
        b.listed(1).await;
        rig.stop.send_replace(true);
        // ticks are not lost: the waits of the stop (the bound, then the second bound) take them whenever they ask
        let returned = within(GUARD, async {
            while !rig.task.is_finished() {
                rig.bound.tick();
                sr_rt::yield_now().await;
            }
        })
        .await;
        assert!(returned.is_ok(), "run_lanes returns with the lane stuck");
        assert!(
            rig.count.live() >= 1,
            "the lane that did not stop is counted"
        );
        a.let_go();
    });
}

/// The lane that was aborted ends once its thread is free, within the first bound.
#[test]
fn shutdown_joins_a_lane_whose_thread_is_freed_after_the_stop() {
    run_workers(2, |handle| async move {
        let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
        a.block.store(true, Ordering::SeqCst);
        let rig = Rig::start(&handle, &[Arc::clone(&a), Arc::clone(&b)]);
        a.parked().await;
        b.listed(1).await;
        rig.stop.send_replace(true);
        a.let_go();
        let joined = within(GUARD, rig.task).await;
        assert!(matches!(joined, Ok(Ok(()))), "run_lanes returns");
    });
}

/// Semaphore `laneSet.follow`: a place that stays keeps its lane, a removed one is joined and what it served goes at
/// once, unless a new place covers its flag set file, which then holds it until that place has answered.
#[test]
fn a_changed_source_list_replaces_the_lanes_of_the_places_that_changed() {
    run_workers(1, |handle| async move {
        struct Case {
            name: &'static str,
            sources: Vec<(usize, &'static str)>,
            hang: &'static [usize],
            /// The flags of the flag sets `x` and `y`.
            want: (Option<usize>, Option<usize>),
            /// The lanes that were spawned so far and the ones that run.
            lanes: (u64, usize),
        }
        let cases = [
            Case {
                name: "a place added",
                sources: vec![(0, "sets/"), (1, "sets/")],
                hang: &[],
                want: (Some(1), Some(2)),
                lanes: (2, 2),
            },
            Case {
                name: "the same places in another order",
                sources: vec![(1, "sets/"), (0, "sets/")],
                hang: &[],
                want: (Some(1), Some(2)),
                lanes: (2, 2),
            },
            Case {
                name: "a place removed",
                sources: vec![(1, "sets/")],
                hang: &[],
                want: (None, Some(2)),
                lanes: (2, 1),
            },
            Case {
                name: "a place replaced by one that covers its file and does not answer",
                sources: vec![(1, "sets")],
                hang: &[1],
                want: (None, Some(2)),
                lanes: (3, 1),
            },
            Case {
                name: "a place replaced by one that does not cover its file and does not answer",
                sources: vec![(0, "sets/")],
                hang: &[0],
                want: (None, None),
                lanes: (4, 1),
            },
        ];
        // public flag sets may not share a flag key: each gets a key of its own
        let doubles = [
            Double::new(&format!("{SET}apiKeys: [set-x]\n"), ONE),
            Double::new(
                &format!("{}apiKeys: [set-y]\n", SET.replace("name: x", "name: y")),
                TWO,
            ),
        ];
        let rig = Rig::start_with(&handle, &doubles, &[0]);
        rig.passes(1).await;
        for case in cases {
            for (i, double) in doubles.iter().enumerate() {
                double.hang.store(case.hang.contains(&i), Ordering::SeqCst);
            }
            let next = case
                .sources
                .iter()
                .map(|(i, prefix)| SetSource {
                    connection: format!("c{i}"),
                    prefix: Some((*prefix).to_owned()),
                    key: None,
                })
                .collect();
            rig.sources.send_replace(next);
            let reached = within(GUARD, async {
                while (rig.serves("x"), rig.serves("y")) != case.want
                    || (rig.count.started(), rig.count.live()) != case.lanes
                {
                    sr_rt::yield_now().await;
                }
            })
            .await
            .is_ok();
            assert!(
                reached,
                "{}: {:?}",
                case.name,
                (
                    rig.serves("x"),
                    rig.serves("y"),
                    rig.count.started(),
                    rig.count.live()
                )
            );
            assert!(
                matches!(rig.status.readiness(), Readiness::Ready(_)),
                "{}: ready stays",
                case.name
            );
        }
        let _ = rig.stop.send(true);
        assert!(rig.task.await.is_ok());
    });
}

/// Semaphore `Source.takenOver`: the new place says which flag set files it found. A held flag set whose file is not
/// among them goes, also when another entry of that place cannot be listed, unless what cannot be listed covers it.
#[test]
fn a_held_flag_set_goes_once_the_new_place_does_not_find_its_file() {
    run_workers(1, |handle| async move {
        struct Case {
            name: &'static str,
            /// The `apiKeys` line of the flag set `x`: none makes it the only public flag set.
            keys: &'static str,
            /// The prefix that the flag set `z` names and that cannot be listed.
            denied: &'static str,
            delete: bool,
            /// The flags of the flag set `x` once the new place has listed.
            want: Option<usize>,
        }
        let cases = [
            Case {
                name: "the file is deleted",
                keys: "apiKeys: [set-x]\n",
                denied: "bad/",
                delete: true,
                want: None,
            },
            Case {
                name: "the file is there",
                keys: "apiKeys: [set-x]\n",
                denied: "bad/",
                delete: false,
                want: Some(1),
            },
            Case {
                name: "what cannot be listed covers the deleted file",
                keys: "apiKeys: [set-x]\n",
                denied: "sets/x",
                delete: true,
                want: Some(1),
            },
            Case {
                name: "the only keyless file is deleted",
                keys: "",
                denied: "bad/",
                delete: true,
                want: None,
            },
            Case {
                name: "the only keyless file is there",
                keys: "",
                denied: "bad/",
                delete: false,
                want: Some(1),
            },
        ];
        for case in cases {
            let double = Double::new(&format!("{SET}{}", case.keys), ONE);
            double.put(
                "sets/z.yaml",
                &format!(
                    "name: z\napiKeys: [set-z]\nflags:\n  - prefix: {}\n",
                    case.denied
                ),
            );
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: before", case.name);
            *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
            if case.delete {
                double.files().remove("sets/x.yaml");
            }
            rig.sources.send_replace(vec![SetSource {
                connection: "c0".to_owned(),
                prefix: Some("sets".to_owned()),
                key: None,
            }]);
            // one report of the change itself, one of the new place
            rig.passes(3).await;
            assert_eq!(rig.serves("x"), case.want, "{}", case.name);
            let public = rig.registry.load().public().map(|set| set.flags.len());
            let want_public = case.want.filter(|_| case.keys.is_empty());
            assert_eq!(public, want_public, "{}: public", case.name);
            rig.stopped().await;
        }
    });
}

/// Semaphore `Readiness.state`: a source that cannot be listed after it was read is `degraded` also when no flag set
/// is served. A flag set whose own flag prefix is denied is not a source that could not be listed: with nothing else
/// served that is `empty` there too.
#[test]
fn a_source_denied_after_it_listed_nothing_is_degraded_not_empty() {
    run_workers(1, |handle| async move {
        struct Case {
            name: &'static str,
            /// The flag set file the source holds, none for an empty source.
            set: Option<&'static str>,
            /// The prefix denied once the source was read.
            denied: &'static str,
            want: Readiness,
        }
        let cases = [
            Case {
                name: "the listing of the flag set files is denied",
                set: None,
                denied: "sets/",
                want: Readiness::Ready("degraded"),
            },
            Case {
                name: "the listing of a flag set's own prefix is denied",
                set: Some("name: x\nflags:\n  - prefix: bad/\n"),
                denied: "bad/",
                want: Readiness::Ready("empty"),
            },
        ];
        for case in cases {
            let double = Double::new(SET, ONE);
            double.files().clear();
            if let Some(set) = case.set {
                double.put("sets/x.yaml", set);
                *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
            }
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(
                rig.status.readiness(),
                Readiness::Ready("empty"),
                "{}: before",
                case.name
            );
            *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
            rig.schedule.tick();
            rig.passes(2).await;
            assert_eq!(rig.status.readiness(), case.want, "{}: /readyz", case.name);
            rig.stopped().await;
        }
    });
}

/// A cache directory in memory: the names of the last save. Its drop tells that the writer ended.
struct Saved {
    names: watch::Sender<Vec<String>>,
    _ended: sr_rt::oneshot::Sender<()>,
}

impl SnapshotCache for Saved {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        let mut names: Vec<String> = sets.iter().map(|set| set.name.clone()).collect();
        names.sort();
        self.names.send_replace(names);
        Box::pin(async { true })
    }
}

fn three(set: &str) -> Arc<Double> {
    let file = format!("name: {set}\nflags:\n  - key: {set}.yaml\n");
    let double = Double::new(&file, ONE);
    double.put(
        &format!("{set}.yaml"),
        &ONE.replace("one:", &format!("{set}:")),
    );
    double
}

fn source_of(place: usize) -> SetSource {
    SetSource {
        connection: format!("c{place}"),
        prefix: Some("sets/".to_owned()),
        key: None,
    }
}

/// A source list that drops places while the stop comes: a check that waits for a dropped place is done, and the
/// copy is written after the last change.
#[test]
fn a_source_list_followed_around_the_stop() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            stop_meanwhile: bool,
        }
        let cases = [
            Case {
                name: "a check waits for a removed place",
                stop_meanwhile: false,
            },
            Case {
                name: "the stop comes while the removal is followed",
                stop_meanwhile: true,
            },
        ];
        for case in cases {
            let (a, b, c) = (three("a"), three("b"), three("c"));
            let names = watch::channel(Vec::new()).0;
            let (ended, mut writer_ended) = sr_rt::oneshot::channel();
            let cache = Saved {
                names: names.clone(),
                _ended: ended,
            };
            let doubles = [Arc::clone(&a), Arc::clone(&b), Arc::clone(&c)];
            let rig = Rig::start_cached(&handle, &doubles, &[0, 1, 2], Some(cache));
            rig.passes(3).await;
            let saved = within(GUARD, names.subscribe().wait_for(|n| n.len() == 3))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(saved, "{}: the first save", case.name);
            b.hang.store(true, Ordering::SeqCst);
            c.hang.store(true, Ordering::SeqCst);
            c.hold_drop.store(true, Ordering::SeqCst);
            let gate = rig.places.get(1).unwrap();
            let check = handle.spawn(async move { gate.refresh_for(None).await });
            b.parked().await;
            // an asked pass wakes the lane of its place only; a tick of the schedule goes to whichever lane waits. Its
            // answer is not waited for: the blocked thread below may hold the task that would get it
            let gate = rig.places.get(2).unwrap();
            let asked = handle.spawn(async move { gate.refresh_for(None).await });
            c.parked().await;

            rig.sources.send_replace(vec![source_of(0)]);
            c.dropping().await;
            let answer = within(GUARD, check).await;
            assert!(
                matches!(answer, Ok(Ok(Ok(())))),
                "{}: {answer:?}",
                case.name
            );
            if case.stop_meanwhile {
                rig.stop.send_replace(true);
                // the writer must not end here: the lane of the dropped place still holds its thread
                let early = sr_rt::now_or_never(&mut writer_ended);
                assert!(early.is_none(), "{}: the writer ended early", case.name);
                c.let_go();
            } else {
                c.let_go();
                let followed = within(GUARD, names.subscribe().wait_for(|n| n == &["a"]))
                    .await
                    .is_ok_and(|waited| waited.is_ok());
                assert!(followed, "{}: the removal is saved", case.name);
            }
            rig.stopped().await;
            assert_eq!(*names.borrow(), ["a"], "{}", case.name);
            // the stop of the places ends the call for the removed place
            let answered = within(GUARD, asked).await;
            assert!(matches!(answered, Ok(Ok(_))), "{}: {answered:?}", case.name);
        }
    });
}

/// A place that takes over a flag set of a removed one keeps serving it until it has read it, as a place keeps its
/// own last good flags.
#[test]
fn a_place_that_takes_over_keeps_what_it_cannot_read_yet() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            error: fn() -> SourceError,
        }
        let cases = [
            Case {
                name: "the flag file cannot be read",
                error: || SourceError::failed("down"),
            },
            Case {
                name: "the request limit cuts the pass",
                error: || SourceError::Throttled,
            },
        ];
        for case in cases {
            let a = Double::new(SET, ONE);
            let rig = Rig::start(&handle, &[Arc::clone(&a)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
            *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.error);
            let before = rig.status.passes();
            // another spelling of the prefix: a new place that covers the flag set file
            rig.sources.send_replace(vec![SetSource {
                connection: "c0".to_owned(),
                prefix: Some("sets".to_owned()),
                key: None,
            }]);
            // one report of the change itself, one of the new place
            rig.passes(before.saturating_add(2)).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: after the reload", case.name);
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: after a pass", case.name);
            rig.stopped().await;
        }
    });
}

/// What a place takes over stands in only for the flag set file it came from: another file that defines the same name
/// never gives its API keys the flags of that one.
#[test]
fn a_taken_over_flag_set_stands_in_for_its_own_file_only() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            /// Another file that defines `x`, listed before the one that was served, with its API key in base64.
            other: Option<&'static str>,
            /// The API key that is asked with, in base64.
            asked: &'static str,
            want: Option<usize>,
        }
        let cases = [
            Case {
                name: "another file of the same name takes over",
                other: Some("bmV3LWtleQ=="),
                asked: "bmV3LWtleQ==",
                want: None,
            },
            Case {
                name: "the same file under the new place",
                other: None,
                asked: "b2xkLWtleQ==",
                want: Some(1),
            },
        ];
        let decoded = |key: &str| decode_base64(key).unwrap();
        let set = |key: &str| format!("{SET}apiKeys: [{}]\n", decoded(key));
        for case in cases {
            let double = Double::new(SET, ONE);
            double.files().remove("sets/x.yaml");
            double.put("sets/z.yaml", &set("b2xkLWtleQ=="));
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
            if let Some(key) = case.other {
                double.put("sets/a.yaml", &set(key));
            }
            *double
                .read_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::failed("down"));
            let before = rig.status.passes();
            // another spelling of the prefix: a new place that covers the flag set file
            rig.sources.send_replace(vec![SetSource {
                connection: "c0".to_owned(),
                prefix: Some("sets".to_owned()),
                key: None,
            }]);
            // one report of the change itself, one of the new place
            rig.passes(before.saturating_add(2)).await;
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            let got = rig
                .registry
                .load()
                .resolve(&decoded(case.asked))
                .map(|set| set.flags.len());
            assert_eq!(got, case.want, "{}", case.name);
            rig.stopped().await;
        }
    });
}

/// A row of the content table.
struct ContentCase {
    name: &'static str,
    /// The `flags` entries of the flag set `x`.
    entries: &'static str,
    /// What the listing of the flag set files answers in the first pass of the new place.
    listing: Option<fn() -> SourceError>,
    /// What cannot be read, and the prefix that cannot be listed, in that pass.
    first: (&'static [&'static str], Option<&'static str>),
    /// What cannot be read in the pass after it.
    later: &'static [&'static str],
    /// The first flag file changes while the sources change.
    changed: bool,
    /// The flags of `x` after the first and after the later pass.
    want: (Option<usize>, Option<usize>),
}

fn content_cases() -> [ContentCase; 6] {
    const KEYS: &str = "  - key: p/f.yaml\n  - key: p/g.yaml\n";
    [
        ContentCase {
            name: "one set file of the first pass fails while another reads",
            entries: KEYS,
            listing: None,
            first: (&["sets/x.yaml"], None),
            later: &["p/f.yaml"],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "the first listing fails",
            entries: KEYS,
            listing: Some(|| SourceError::failed("down")),
            first: (&[], None),
            later: &["p/f.yaml"],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "the request limit refuses the first listing",
            entries: KEYS,
            listing: Some(|| SourceError::Throttled),
            first: (&[], None),
            later: &["p/f.yaml"],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "only some flag files fail at the new place",
            entries: KEYS,
            listing: None,
            first: (&["p/g.yaml"], None),
            later: &["p/g.yaml"],
            changed: true,
            want: (Some(3), Some(3)),
        },
        ContentCase {
            name: "the flag files cannot be listed at the new place",
            entries: "  - prefix: p/\n",
            listing: None,
            first: (&[], Some("p/")),
            later: &[],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "a segments file fails at the new place",
            entries: "  - key: p/f.yaml\n  - key: p/g.yaml\nsegments:\n  - key: seg/s.yaml\n",
            listing: None,
            first: (&["seg/s.yaml"], None),
            later: &["seg/s.yaml"],
            changed: true,
            want: (Some(3), Some(3)),
        },
    ]
}

/// Semaphore keeps the last good content of each file of a flag set, whichever place reads it: a flag set that a new
/// place takes over stays whole until that place has read its flag set file, and then each file that cannot be read
/// there keeps its last good content.
#[test]
fn a_taken_over_flag_set_keeps_the_last_good_content_of_each_file() {
    run_workers(4, |handle| async move {
        for case in content_cases() {
            let double = Double::new(&format!("name: x\nflags:\n{}", case.entries), ONE);
            double.put("seg/s.yaml", SEGMENTS);
            double.put(
                "sets/y.yaml",
                "name: y\napiKeys: [set-y]\nflags:\n  - key: f.yaml\n",
            );
            double.put("p/f.yaml", ONE);
            double.put("p/g.yaml", &ONE.replace("one:", "g:"));
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(2), "{}: served", case.name);
            *double
                .list_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = case.listing;
            *double
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = case.first.0.to_vec();
            *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.first.1;
            if case.changed {
                double.put("p/f.yaml", TWO);
            }
            let before = rig.status.passes();
            rig.respell();
            // one report of the change itself, one of the new place
            rig.passes(before.saturating_add(2)).await;
            assert_eq!(rig.serves("x"), case.want.0, "{}: first", case.name);
            let segmented = case.entries.contains("segments:");
            assert_eq!(rig.segmented("x"), segmented, "{}: segments", case.name);
            *double
                .list_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
            *double
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = case.later.to_vec();
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            assert_eq!(rig.serves("x"), case.want.1, "{}: later", case.name);
            rig.stopped().await;
        }
    });
}

/// A flag set file that the new place has read says what its flag set is, also when the name it defines now is taken
/// by another file: what was taken over for it goes, with its API keys.
#[test]
fn a_read_flag_set_file_ends_what_was_taken_over_for_it() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            /// The name that the served file and the other file define at the new place.
            renamed: &'static str,
            want: Option<usize>,
        }
        let cases = [Case {
            name: "the served file now defines a name that an earlier file takes",
            renamed: "y",
            want: None,
        }];
        let decoded = |key: &str| decode_base64(key).unwrap();
        let set = |name: &str, key: &str| {
            format!(
                "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
                decoded(key)
            )
        };
        for case in cases {
            let double = Double::new(&set("x", SERVED_KEY), ONE);
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
            double.put("sets/x.yaml", &set(case.renamed, SERVED_KEY));
            double.put("sets/a.yaml", &set(case.renamed, OTHER_KEY));
            let before = rig.status.passes();
            rig.respell();
            rig.passes(before.saturating_add(2)).await;
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            let got = rig
                .registry
                .load()
                .resolve(&decoded(SERVED_KEY))
                .map(|set| set.flags.len());
            assert_eq!(got, case.want, "{}: the old key", case.name);
            rig.stopped().await;
        }
    });
}

/// A file that leaves a taken-over flag set is forgotten, although another problem of the flag set or of the place
/// lasts: its old content never serves again.
#[test]
fn a_file_that_leaves_a_taken_over_flag_set_is_forgotten() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            /// The flag files that the flag set names at first and at the end, and after one has left.
            files: (&'static [&'static str], &'static [&'static str]),
            /// Another flag set of the place names a prefix that can never be listed.
            other_unlisted: bool,
        }
        let cases = [
            Case {
                name: "another file of the flag set never loads",
                files: (
                    &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
                    &["p/f.yaml", "p/never.yaml"],
                ),
                other_unlisted: false,
            },
            Case {
                name: "and another flag set of the place cannot be listed",
                files: (
                    &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
                    &["p/f.yaml", "p/never.yaml"],
                ),
                other_unlisted: true,
            },
        ];
        let set =
            |keys: &[&str]| format!("name: x\nflags:\n  - key: {}\n", keys.join("\n  - key: "));
        for case in cases {
            let (all, left) = case.files;
            let double = Double::new(&set(all), ONE);
            double.put("p/f.yaml", ONE);
            double.put("p/g.yaml", &ONE.replace("one:", "g:"));
            if case.other_unlisted {
                double.put("sets/w.yaml", "name: w\nflags:\n  - prefix: q/\n");
                *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("q/");
            }
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(2), "{}: served", case.name);
            let before = rig.status.passes();
            rig.respell();
            rig.passes(before.saturating_add(2)).await;
            double.put("sets/x.yaml", &set(left));
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            assert_eq!(rig.serves("x"), Some(1), "{}: the file left", case.name);
            *double
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = vec!["p/g.yaml"];
            double.put("p/g.yaml", &ONE.replace("one:", "g-again:"));
            double.put("sets/x.yaml", &set(all));
            rig.schedule.tick();
            rig.passes(before.saturating_add(4)).await;
            assert_eq!(
                rig.serves("x"),
                Some(1),
                "{}: added back while it cannot be read",
                case.name
            );
            rig.stopped().await;
        }
    });
}

/// A file that a build dropped is not handed to a place that takes the flag set over, also when that build failed the
/// flag set as a whole and it goes on serving what it served before.
#[test]
fn a_dropped_file_is_not_handed_over_by_a_flag_set_that_failed_whole() {
    run_workers(4, |handle| async move {
        let set = |flags: &str, segments: &str| {
            format!("name: x\nflags:\n{flags}segments:\n  - key: {segments}\n")
        };
        let both = "  - key: p/f.yaml\n  - key: p/g.yaml\n";
        let double = Double::new(&set(both, "seg/s.yaml"), ONE);
        double.put("seg/s.yaml", SEGMENTS);
        double.put("p/f.yaml", ONE);
        double.put("p/g.yaml", &ONE.replace("one:", "g:"));
        let rig = Rig::start(&handle, &[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(2), "served");
        double.put(
            "sets/x.yaml",
            &set("  - key: p/f.yaml\n", "seg/missing.yaml"),
        );
        rig.schedule.tick();
        rig.passes(2).await;
        assert_eq!(rig.serves("x"), Some(2), "failed whole: what was served");
        // the file comes back changed and cannot be read, and only a new place reads that
        double
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("p/g.yaml");
        double.put("p/g.yaml", &ONE.replace("one:", "g-again:"));
        double.put("sets/x.yaml", &set(both, "seg/s.yaml"));
        let before = rig.status.passes();
        rig.respell();
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), Some(1), "the dropped content is gone");
        rig.stopped().await;
    });
}

/// What was taken over stands in the way of no other flag set file: one that defines the same name is built as any new
/// one: it serves nothing while its segments cannot be listed (semaphore `resolveLoc`).
#[test]
fn a_taken_over_flag_set_does_not_hold_back_another_file_of_its_name() {
    run_workers(4, |handle| async move {
        let double = Double::new(SET, ONE);
        double.put("g.yaml", TWO);
        let rig = Rig::start(&handle, &[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(1), "served");
        double.put(
            "sets/a.yaml",
            "name: x\nflags:\n  - key: g.yaml\nsegments:\n  - prefix: seg/\n",
        );
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
        let before = rig.status.passes();
        rig.respell();
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), None, "never without its segments");
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
        let before = rig.status.passes();
        rig.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }]);
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), Some(2), "the earlier file is served");
        rig.stopped().await;
    });
}

fn decoded(key: &str) -> String {
    decode_base64(key).unwrap()
}

/// A flag set `name` with the key `SERVED_KEY` and the one flag file `f.yaml`.
fn keyed(name: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(SERVED_KEY)
    )
}

/// A flag set that was taken over and is kept unread by a bound hands its content on to the next place.
#[test]
fn a_taken_over_flag_set_kept_unread_hands_its_content_on() {
    run_workers(4, |handle| async move {
        const BOTH: &str = "name: x\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";
        let double = Double::new(BOTH, ONE);
        double.put("g.yaml", &ONE.replace("one", "other"));
        let rig = Rig::start(&handle, &[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(2), "served");
        double.put("sets/x.yaml", "name: x\nflags:\n  - key: /f.yaml\n");
        for prefix in ["sets", "sets/"] {
            let before = rig.status.passes();
            rig.sources.send_replace(vec![SetSource {
                connection: "c0".to_owned(),
                prefix: Some(prefix.to_owned()),
                key: None,
            }]);
            rig.passes(before.saturating_add(2)).await;
            assert_eq!(rig.serves("x"), Some(2), "kept at {prefix}");
        }
        double
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("f.yaml");
        double.put(
            "g.yaml",
            &TWO.replace("one", "three").replace("two", "four"),
        );
        double.put("sets/x.yaml", BOTH);
        rig.tick_until("the new content of g", || rig.serves("x") != Some(2))
            .await;
        assert_eq!(rig.serves("x"), Some(3), "and the handed-on content of f");
        rig.stopped().await;
    });
}

/// What was taken over yields its claims while the new place cannot use its flag set file (semaphore `assignClaims`,
/// phase two), and is served, and told as served, while nobody else claims them.
#[test]
fn a_taken_over_flag_set_yields_while_its_file_cannot_be_used() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            /// The flag set file at the new place; none: it cannot be read.
            content: Option<&'static str>,
            /// A later place claims the same API key.
            claimed: bool,
            /// The flags behind the key.
            want: usize,
        }
        let cases = [
            Case {
                name: "an invalid file, the key claimed by a later place",
                content: Some("{"),
                claimed: true,
                want: 2,
            },
            Case {
                name: "an empty file, the key claimed by a later place",
                content: Some(""),
                claimed: true,
                want: 2,
            },
            Case {
                name: "a file that cannot be read, the key claimed by a later place",
                content: None,
                claimed: true,
                want: 2,
            },
            Case {
                name: "an invalid file, nobody else claims the key",
                content: Some("{"),
                claimed: false,
                want: 1,
            },
        ];
        for case in cases {
            let mut doubles = vec![Double::new(&keyed("x"), ONE)];
            if case.claimed {
                doubles.push(Double::new(&keyed("z"), TWO));
            }
            let rig = Rig::start(&handle, &doubles);
            rig.passes(u64::try_from(doubles.len()).unwrap()).await;
            let key = decoded(SERVED_KEY);
            let behind = || rig.registry.load().resolve(&key).map(|set| set.flags.len());
            assert_eq!(behind(), Some(1), "{}: served", case.name);
            match case.content {
                Some(content) => doubles[0].put("sets/x.yaml", content),
                None => doubles[0]
                    .unreadable
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push("sets/x.yaml"),
            }
            let before = rig.status.passes();
            let sources = (0..doubles.len()).map(|at| SetSource {
                connection: format!("c{at}"),
                prefix: Some(if at == 0 { "sets" } else { "sets/" }.to_owned()),
                key: None,
            });
            rig.sources.send_replace(sources.collect());
            // the change publishes once, then the new place and each place that stays publish a pass each, in any order: the
            // report is ahead of what is served until its pass is told, so wait for all of them, not for what it says
            rig.passes(before + 1 + u64::try_from(doubles.len()).unwrap())
                .await;
            assert_eq!(behind(), Some(case.want), "{}: the key", case.name);
            let kept: Vec<bool> = rig
                .status
                .report()
                .place
                .invalid
                .iter()
                .filter(|file| file.file == "c0/sets/x.yaml")
                .map(|file| file.kept_previous)
                .collect();
            assert_eq!(kept, [true], "{}: told as kept", case.name);
            rig.stopped().await;
        }
    });
}

/// A refusal that another flag set of the pass stored for a flag file does not hide the content that was taken over.
#[test]
fn a_refusal_of_another_set_does_not_hide_the_taken_over_content() {
    run_workers(4, |handle| async move {
        struct Case {
            name: &'static str,
            broken: &'static str,
        }
        let cases = [
            Case {
                name: "the shared file is not YAML",
                broken: "{",
            },
            Case {
                name: "the shared file is not a map of flags",
                broken: "- a\n",
            },
        ];
        for case in cases {
            let double = Double::new(
                "name: x\nflags:\n  - key: p/f.yaml\n  - key: p/g.yaml\n",
                ONE,
            );
            double.put("p/f.yaml", ONE);
            double.put("p/g.yaml", &ONE.replace("one:", "g:"));
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            assert_eq!(rig.serves("x"), Some(2), "{}: served", case.name);
            double.put("sets/a.yaml", "name: a\nflags:\n  - key: p/g.yaml\n");
            double.put("p/g.yaml", case.broken);
            let before = rig.status.passes();
            rig.respell();
            rig.passes(before.saturating_add(2)).await;
            assert_eq!(rig.serves("x"), Some(2), "{}: first", case.name);
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            assert_eq!(rig.serves("x"), Some(2), "{}: later", case.name);
            rig.stopped().await;
        }
    });
}

/// The unknown fields go with the content that is taken over: they are not told as cleared while they are served.
#[test]
fn unknown_fields_go_with_what_is_taken_over() {
    run_workers(1, |handle| async move {
        struct Case {
            name: &'static str,
            /// The flag file and the flag set file change while the sources change.
            change: &'static [(&'static str, &'static str)],
            /// How many lines say that the unknown fields are cleared.
            want: usize,
        }
        let cases = [
            Case {
                name: "an unchanged file",
                change: &[],
                want: 0,
            },
            Case {
                name: "a flag set file that is not usable at the new place",
                change: &[("sets/x.yaml", "{")],
                want: 0,
            },
            Case {
                name: "the field leaves the file",
                change: &[("f.yaml", ONE)],
                want: 1,
            },
        ];
        for case in cases {
            let double = Double::new(SET, &format!("{ONE}  nope: 1\n"));
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            // a pass is counted before its lines are written
            let told = within(GUARD, async {
                while lines_with(&rig.logs, "unknown fields in flag files") == 0 {
                    sr_rt::yield_now().await;
                }
            });
            assert!(told.await.is_ok(), "{}: a line", case.name);
            assert_eq!(
                lines_with(&rig.logs, "unknown fields in flag files"),
                1,
                "{}: told",
                case.name
            );
            for (key, text) in case.change {
                double.put(key, text);
            }
            let before = rig.status.passes();
            rig.respell();
            rig.passes(before.saturating_add(2)).await;
            rig.schedule.tick();
            rig.passes(before.saturating_add(3)).await;
            assert_eq!(
                lines_with(&rig.logs, "unknown fields cleared"),
                case.want,
                "{}: cleared",
                case.name
            );
            rig.stopped().await;
        }
    });
}

/// A segments prefix that cannot be listed is told, in the log and on `/info`, as a flag prefix is.
#[test]
fn a_segments_prefix_that_cannot_be_listed_is_told() {
    run_workers(1, |handle| async move {
        struct Case {
            name: &'static str,
            /// The prefix is listed once before it fails.
            built: bool,
        }
        let cases = [
            Case {
                name: "it never listed",
                built: false,
            },
            Case {
                name: "it fails after the flag set was built",
                built: true,
            },
        ];
        for case in cases {
            let double = Double::new(&format!("{SET}segments:\n  - prefix: seg/\n"), ONE);
            double.put("seg/s.yaml", SEGMENTS);
            let deny =
                || *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
            if !case.built {
                deny();
            }
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            if case.built {
                deny();
                rig.schedule.tick();
                rig.passes(2).await;
            }
            assert_eq!(
                rig.status.report().place.incomplete,
                [IncompleteSource {
                    source: "c0/seg/".to_owned(),
                    code: "unavailable",
                }],
                "{}: /info",
                case.name
            );
            assert_eq!(
                lines_with(&rig.logs, "a flag source could not be listed"),
                1,
                "{}: log",
                case.name
            );
            rig.stopped().await;
        }
    });
}

/// The count of the rejected flags is of one build: what an abandoned pass had counted is not added to the next.
#[test]
fn an_abandoned_pass_leaves_no_rejected_count_behind() {
    run_workers(4, |handle| async move {
        let asks = format!(
            "{ONE}asks:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  spanAttributes: {{requestHeaders: [x-team]}}\n"
        );
        let double = Double::new("name: x\nflags:\n  - key: f.yaml\n  - key: g.yaml\n", &asks);
        double.put("g.yaml", &ONE.replace("one:", "g:"));
        *double
            .hang_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
        let rig = Rig::start(&handle, &[Arc::clone(&double)]);
        double.parked().await;
        rig.bound.tick();
        rig.passes(1).await;
        rig.tick_until("the place is read", || rig.serves("x") == Some(2))
            .await;
        let rejected: Vec<_> = rig
            .status
            .report()
            .sets
            .iter()
            .map(|set| set.rejected)
            .collect();
        assert_eq!(rejected, [1]);
        rig.stopped().await;
    });
}

/// A segments file that a taken-over flag set serves and that has not changed stays listed on `/info`.
#[test]
fn a_taken_over_segments_file_stays_listed() {
    run_workers(4, |handle| async move {
        let double = Double::new(
            "name: x\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
            ONE,
        );
        double.put("seg/s.yaml", SEGMENTS);
        let rig = Rig::start(&handle, &[Arc::clone(&double)]);
        rig.passes(1).await;
        let listed = || {
            rig.status
                .report()
                .place
                .objects
                .iter()
                .map(|object| object.name.clone())
                .collect::<Vec<_>>()
        };
        let before = listed();
        assert!(
            before.iter().any(|name| name.starts_with("s-")),
            "{before:?}"
        );
        let passes = rig.status.passes();
        rig.respell();
        rig.passes(passes.saturating_add(2)).await;
        rig.schedule.tick();
        rig.passes(passes.saturating_add(3)).await;
        assert_eq!(listed(), before);
        rig.stopped().await;
    });
}

/// `/info` keeps naming the segments file of a set after a build that drops it is not served.
#[test]
fn a_build_that_is_not_served_keeps_the_segments_file_listed() {
    run_workers(4, |handle| async move {
        const SEGMENTED: &str =
            "name: x\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
        struct Case {
            name: &'static str,
            // the edit that drops the segments file
            edit: &'static str,
        }
        let cases = [
            Case {
                name: "the flags are not usable",
                edit: "name: x\nflags:\n  - key: gone.yaml\n",
            },
            Case {
                name: "the API keys are not valid",
                edit: "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
            },
        ];
        for case in cases {
            let double = Double::new(SEGMENTED, ONE);
            double.put("seg/s.yaml", SEGMENTS);
            let rig = Rig::start(&handle, &[Arc::clone(&double)]);
            rig.passes(1).await;
            let listed = || {
                rig.status
                    .report()
                    .place
                    .objects
                    .iter()
                    .map(|object| (object.kind.word(), object.key.clone()))
                    .filter(|(kind, _)| *kind == "segments")
                    .collect::<Vec<_>>()
            };
            let before = listed();
            assert_eq!(before.len(), 1, "{}: first load", case.name);
            double.put("sets/x.yaml", case.edit);
            rig.schedule.tick();
            rig.passes(2).await;
            double.put("sets/x.yaml", SEGMENTED);
            *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
            rig.schedule.tick();
            rig.passes(3).await;
            assert_eq!(listed(), before, "{}: the listing fails", case.name);
            rig.stopped().await;
        }
    });
}
