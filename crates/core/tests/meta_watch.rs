//! The metadata watcher: one task for each connection reads the metadata of the segment writer off the flag pass
//! (semaphore `segmentruntime` poll of a binding, `valkeysegment` `RefreshMeta`), one call for each binding (the
//! segments of one flag set), with the state of the connection shared by all flag sets.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod seg_support;
mod support;

use seg_support::{probe_store, segments_file, watch_pass};
use seg_support::{run_single, Passes};
use support::ManualWaiter;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use seg_support::{logger, ManualTicker, MemoryStore};
use sr_config::SegmentsDocument;
use sr_core::poll::{run_meta_watch, MetaWatch};
use sr_core::segments::{
    Command, ConnStates, MetaRead, Reply, SdkMeta, SegmentSetup, Store, StoreError,
};
use sr_core::source::BoxFuture;
use sr_core::state::{FlagSetState, Registry, SegmentsHandle, Snapshot};
use sr_eval::Queries;
use sr_rt::watch;

const ONE: &str = "segments:\n  - {name: sa, connection: a, mode: snapshot}\n";
const ONE_B: &str = "segments:\n  - {name: sb, connection: b, mode: snapshot}\n";

fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
    })
}

fn key_of(name: &str) -> String {
    sr_core::segments::meta_key("", name)
}

/// A store whose metadata read never answers. Optionally signals when entered.
struct Hangs(Option<Arc<sr_rt::Notify>>);

impl Store for Hangs {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn metadata<'a>(&'a self, _: &'a [String]) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if let Some(entered) = &self.0 {
                entered.notify_one();
            }
            std::future::pending().await
        })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

fn setup(stores: &[(&str, Arc<dyn Store>)], states: ConnStates) -> SegmentSetup {
    SegmentSetup {
        call: seg_support::bound(),
        states,
        stores: stores
            .iter()
            .map(|(name, store)| ((*name).to_owned(), Arc::clone(store)))
            .collect::<BTreeMap<_, _>>(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    }
}

/// A registry whose flag sets each hold the segments of one document.
fn registry(setup: &SegmentSetup, documents: &[&str]) -> (Arc<Registry>, Vec<SegmentsHandle>) {
    logged_registry(setup, documents, sr_log::Logger::disabled())
}

/// [`registry`], whose own lines go to `log`.
fn logged_registry(
    setup: &SegmentSetup,
    documents: &[&str],
    log: sr_log::Logger,
) -> (Arc<Registry>, Vec<SegmentsHandle>) {
    let handles: Vec<SegmentsHandle> = documents
        .iter()
        .map(|yaml| {
            let doc = SegmentsDocument::from_yaml(&segments_file(yaml)).unwrap();
            SegmentsHandle(Arc::new(setup.build(&doc.segments)))
        })
        .collect();
    let sets = handles
        .iter()
        .enumerate()
        .map(|(at, handle)| {
            FlagSetState::new(
                format!("set{at}"),
                Vec::new(),
                (BTreeMap::new(), Queries::default()),
                "v".to_owned(),
                Arc::new(AtomicU64::new(0)),
            )
            .with_segments(BTreeMap::new(), Some(handle.clone()))
        })
        .collect();
    let registry = Arc::new(Registry::new().with_logger(log));
    registry.store(Snapshot::new(sets));
    (registry, handles)
}

/// Let the watcher run until it waits for its next tick.
async fn settled(waiter: &ManualWaiter, waits: u64) {
    while waiter.waits() < waits {
        sr_rt::yield_now().await;
    }
}

/// `ticks` ticks of the watcher (100 ms each), waiting for it after each one.
async fn advance(waiter: &ManualWaiter, passes: &Passes, ticks: u64) {
    for _ in 0..ticks {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        settled(waiter, next).await;
        passes.idle().await;
    }
}

#[test]
fn a_version_bump_is_seen_after_one_tick_with_no_flag_pass() {
    run_single(|rt| async move {
        let store = Arc::new(MemoryStore::new());
        store.put_meta(&key_of("sa"), announced(1));
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let setup = setup(&[("a", shared)], ConnStates::default());
        let (registry, handles) = registry(&setup, &[ONE]);
        assert_eq!(
            handles.first().unwrap().0.refresh().await,
            0,
            "the first load"
        );
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter, hook) =
                (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
            rt.spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |_| Duration::ZERO,
                    stopped,
                )
                .await;
            })
        };
        settled(&waiter, 1).await;
        // the first poll is due at once (semaphore `segview_test.go`: "the first poll is due at once, the next one five
        // seconds later"): the first tick arms the binding, with no spread here, and reads
        advance(&waiter, &passes, 1).await;
        assert_eq!(store.meta_calls(), 1, "the first poll is not skipped");
        let seen = handles.first().unwrap().0.meta_of("sa").unwrap();
        assert_eq!(seen.meta.version, Some(1));
        store.put_meta(&key_of("sa"), announced(2));
        advance(&waiter, &passes, 49).await;
        assert_eq!(store.meta_calls(), 1, "not due before the interval");
        advance(&waiter, &passes, 1).await;
        let seen = handles.first().unwrap().0.meta_of("sa").unwrap();
        assert_eq!(seen.meta.version, Some(2), "seen after one interval");
        assert_eq!(store.meta_calls(), 2, "one call for each due time");
        // the shutdown ends the task
        let _ = stop.send(true);
        task.await.unwrap();
    });
}

#[test]
fn two_flag_sets_on_one_connection_share_the_state_of_the_connection() {
    run_single(|rt| async move {
        let (told, log) = logger();
        let store = Arc::new(MemoryStore::new());
        store.put_meta(&key_of("sa"), MetaRead::Denied);
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let states = ConnStates::logged(told.clone());
        let setup = setup(&[("a", shared)], states.clone());
        let (registry, handles) = logged_registry(&setup, &[ONE, ONE], told);
        for handle in &handles {
            assert_eq!(handle.0.refresh().await, 0, "the first load");
        }
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter, hook) =
                (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
            rt.spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |_| Duration::ZERO,
                    stopped,
                )
                .await;
            })
        };
        settled(&waiter, 1).await;
        advance(&waiter, &passes, 151).await;
        assert_eq!(
            store.meta_calls(),
            1,
            "the first read is denied for both flag sets, then off until the retry is due"
        );
        assert_eq!(log.lines_with("may not read the metadata"), 1);
        assert!(states.of("a").is_off());
        // a state made new (the connection settings changed) starts again
        assert!(!ConnStates::default().of("a").is_off());
        let _ = stop.send(true);
        task.await.unwrap();
    });
}

/// Port of semaphore `TestSegmentPollPasses` and `TestSegmentPassThatHangsIsReported` (`segbinding_test.go`): the loop
/// never waits for a pass, a connection whose pass still runs is not started twice, a store that hangs delays no other
/// connection, and a pass that runs for more than twice the pull deadline is reported once as hung.
#[test]
fn a_store_that_hangs_delays_no_other_connection_and_no_flag_pass() {
    run_single(|rt| async move {
        let (told, log) = logger();
        let fine = Arc::new(MemoryStore::new());
        fine.put_meta(&key_of("sb"), announced(7));
        let (hung, fine_dyn): (Arc<dyn Store>, Arc<dyn Store>) =
            (Arc::new(Hangs(None)), Arc::<MemoryStore>::clone(&fine));
        let setup = setup(
            &[("a", hung), ("b", fine_dyn)],
            ConnStates::logged(told.clone()),
        );
        let (registry, handles) = logged_registry(&setup, &[ONE, ONE_B], told);
        for handle in &handles {
            assert_eq!(handle.0.refresh().await, 0, "the first load");
        }
        let (wait_a, wait_b) = (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new()));
        let (passes_a, passes_b) = (Arc::new(Passes::default()), Arc::new(Passes::default()));
        let (stop, stopped) = watch::channel(false);
        let mut tasks = Vec::new();
        for (name, waiter, hook) in [
            ("a", &wait_a, passes_a.hook()),
            ("b", &wait_b, passes_b.hook()),
        ] {
            let (registry, waiter, stopped) =
                (Arc::clone(&registry), Arc::clone(waiter), stopped.clone());
            tasks.push(rt.spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: name.to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |limit| limit / 2,
                    stopped,
                )
                .await;
            }));
        }
        settled(&wait_a, 1).await;
        settled(&wait_b, 1).await;
        // the first tick arms both bindings with half a second of spread (the injected source): none is due yet
        advance(&wait_a, &passes_a, 1).await;
        advance(&wait_b, &passes_b, 1).await;
        assert_eq!(passes_a.started() + passes_b.started(), 0);
        // the first poll comes at the sixth tick: `a` hangs inside its pass, `b` is read
        advance(&wait_b, &passes_b, 5).await;
        for _ in 0..5 {
            let next = wait_a.waits().saturating_add(1);
            wait_a.tick();
            settled(&wait_a, next).await;
        }
        let seen = handles.get(1).unwrap().0.meta_of("sb").unwrap();
        assert_eq!(seen.meta.version, Some(7), "`b` is read while `a` hangs");
        assert_eq!(passes_a.started(), 1);
        // the clock goes on while the read hangs: the interval passes and the pass is not started twice; more than twice the
        // pull deadline (one minute) after it started the pass is hung, and it is told once
        for _ in 0..1300 {
            let next = wait_a.waits().saturating_add(1);
            wait_a.tick();
            settled(&wait_a, next).await;
        }
        assert_eq!(
            passes_a.started(),
            1,
            "the pass that still runs is not started twice"
        );
        assert_eq!(
            log.lines_with(
                "a segment pass is hung: a store call does not return, its sets go stale"
            ),
            1
        );
        // the connection counts as down: its state line follows the hung line, once (semaphore `TestSegmentPassThatHangsIsReported`)
        assert_eq!(
            log.lines_with("a segment store fails: its segments are STORE_ERROR or STALE"),
            1
        );
        // a flag pass of the set that follows the hanging connection is not held by the watcher
        assert_eq!(handles.first().unwrap().0.refresh().await, 0);
        let _ = stop.send(true);
        for task in tasks {
            // the hung task is stopped by the signal as well
            let _ = within(task).await.unwrap();
        }
    });
}

#[test]
fn a_metadata_failure_is_told_once_for_each_distinct_text() {
    run_single(|rt| async move {
        let (told, log) = logger();
        let store = Arc::new(MemoryStore::new());
        store.put_meta(&key_of("sa"), announced(1));
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let setup = setup(&[("a", shared)], ConnStates::logged(told.clone()));
        let (registry, handles) = logged_registry(&setup, &[ONE], told);
        assert_eq!(
            handles.first().unwrap().0.refresh().await,
            0,
            "the first load"
        );
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter, hook) =
                (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
            rt.spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |_| Duration::ZERO,
                    stopped,
                )
                .await;
            })
        };
        settled(&waiter, 1).await;
        store.put_meta(&key_of("sa"), MetaRead::Failed);
        advance(&waiter, &passes, 101).await;
        assert_eq!(
            log.lines_with("metadata of the segment writer could not be read"),
            1
        );
        store.put_meta(&key_of("sa"), announced(2));
        advance(&waiter, &passes, 50).await;
        store.put_meta(&key_of("sa"), MetaRead::Failed);
        advance(&waiter, &passes, 50).await;
        assert_eq!(
            log.lines_with("metadata of the segment writer could not be read"),
            2,
            "told again after a read that worked"
        );
        let _ = stop.send(true);
        task.await.unwrap();
    });
}

/// A build reads the metadata of the segment writer once (`probeMeta`), but never waits behind a read of the watcher
/// that hangs: the connection is being read, and the watcher carries the metadata too.
#[test]
fn a_build_does_not_wait_behind_a_hanging_watcher_read() {
    run_single(|rt| async move {
        let entered = Arc::new(sr_rt::Notify::new());
        let hung: Arc<dyn Store> = Arc::new(Hangs(Some(Arc::clone(&entered))));
        let setup = setup(&[("a", hung)], ConnStates::default());
        let (_, handles) = registry(&setup, &[ONE, ONE]);
        let (watcher, builder) = (
            Arc::clone(&handles.first().unwrap().0),
            Arc::clone(&handles.get(1).unwrap().0),
        );
        let read =
            rt.spawn(
                async move { watch_pass(&watcher, "a", sr_core::segments::Due::ALL, None).await },
            );
        within(entered.notified())
            .await
            .expect("the watcher must reach the store read");
        let unread = within(builder.follow_meta())
            .await
            .expect("the build must not wait for the gate of a hanging read");
        assert_eq!(
            unread, 0,
            "a connection that is being read is the watcher's"
        );
        read.abort();
        let _ = read.await;
    });
}

/// A store whose metadata read answers when the test lets it (one permit for each read).
struct Gated(Arc<sr_rt::Semaphore>);

impl Store for Gated {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if let Ok(permit) = self.0.acquire().await {
                permit.forget();
            }
            Ok(keys.iter().map(|_| announced(1)).collect())
        })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

/// Port of semaphore `TestSerialPullsWithinTheirDeadlinesAreNotHung` (`segbinding_test.go`): three bindings of one
/// connection are read one after the other, each takes 45 s (under the 60 s pull deadline) and the pass takes 135 s in
/// all (over twice the deadline); every step tells the pass is alive, so it is not hung and no state line is told.
#[test]
fn a_pass_of_slow_reads_that_keep_moving_is_not_hung() {
    run_single(|rt| async move {
        let (told, log) = logger();
        let gate = Arc::new(sr_rt::Semaphore::new(0));
        let store: Arc<dyn Store> = Arc::new(Gated(Arc::clone(&gate)));
        let setup = setup(&[("a", store)], ConnStates::logged(told.clone()));
        let docs = [
            "segments:\n  - {name: s1, connection: a, mode: snapshot}\n",
            "segments:\n  - {name: s2, connection: a, mode: snapshot}\n",
            "segments:\n  - {name: s3, connection: a, mode: snapshot}\n",
        ];
        let (registry, handles) = logged_registry(&setup, &docs, told);
        for handle in &handles {
            assert_eq!(handle.0.refresh().await, 0, "the first load");
        }
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter, hook) =
                (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
            rt.spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |limit| limit / 2,
                    stopped,
                )
                .await;
            })
        };
        settled(&waiter, 1).await;
        ticks(&waiter, 6).await;
        assert_eq!(passes.started(), 1, "one pass reads the three bindings");
        for _ in 0..3 {
            ticks(&waiter, 450).await;
            gate.add_permits(1);
        }
        ticks(&waiter, 5).await;
        assert_eq!(
            log.lines_with("a segment pass is hung"),
            0,
            "{}",
            log.text()
        );
        assert_eq!(log.lines_with("a segment store fails"), 0);
        let _ = stop.send(true);
        task.await.unwrap();
    });
}

/// Semaphore `checkHung`: hung is what the pass is now, so a binding that ends lifts it while the pass still runs.
#[test]
fn a_hung_pass_that_moves_again_is_not_reported_hung() {
    run_single(|rt| async move {
        let (told, log) = logger();
        let gate = Arc::new(sr_rt::Semaphore::new(0));
        let store: Arc<dyn Store> = Arc::new(Gated(Arc::clone(&gate)));
        let setup = setup(&[("a", store)], ConnStates::logged(told.clone()));
        let docs = [
            "segments:\n  - {name: s1, connection: a, mode: snapshot}\n",
            "segments:\n  - {name: s2, connection: a, mode: snapshot}\n",
        ];
        let (registry, handles) = logged_registry(&setup, &docs, told);
        for handle in &handles {
            assert_eq!(handle.0.refresh().await, 0, "the first load");
        }
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter, hook) =
                (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
            rt.spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |limit| limit / 2,
                    stopped,
                )
                .await;
            })
        };
        settled(&waiter, 1).await;
        ticks(&waiter, 1300).await;
        assert_eq!(log.lines_with("a segment pass is hung"), 1);
        assert_eq!(log.lines_with("a segment store works again"), 0);
        // the first binding ends, the second still reads
        gate.add_permits(1);
        ticks(&waiter, 5).await;
        assert_eq!(
            log.lines_with("a segment store works again"),
            1,
            "{}",
            log.text()
        );
        let _ = stop.send(true);
        task.await.unwrap();
    });
}

/// Semaphore `probeMeta` returns at `metaOff`: the check after the start sends no metadata read while it is off.
#[test]
fn the_check_of_the_store_leaves_the_metadata_out_while_it_is_off() {
    run_single(|_rt| async move {
        struct Case {
            name: &'static str,
            read: MetaRead,
            want: Option<String>,
        }
        let cases = [
            Case {
                name: "followed",
                read: announced(1),
                want: Some(key_of("sa")),
            },
            Case {
                name: "denied",
                read: MetaRead::Denied,
                want: None,
            },
        ];
        for case in cases {
            let store = Arc::new(MemoryStore::new());
            store.script_init([Some(Ok(()))]);
            store.put_meta(&key_of("sa"), case.read);
            let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
            let setup = setup(&[("a", shared)], ConnStates::default());
            let (_, handles) = registry(&setup, &[ONE]);
            let segments = &handles.first().unwrap().0;
            segments.follow_meta().await;
            probe_store(segments, "a", None).await;
            let asked: Vec<Option<String>> = store
                .init_plans()
                .into_iter()
                .map(|plan| plan.meta_key)
                .collect();
            assert_eq!(asked, [case.want], "{}", case.name);
        }
    });
}

#[test]
fn a_refusal_of_the_check_left_while_off_does_not_turn_the_following_off_again() {
    run_single(|_rt| async move {
        let store = Arc::new(MemoryStore::new());
        store.put_meta(&key_of("sa"), MetaRead::Denied);
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let states = ConnStates::default();
        let ticker = Arc::new(ManualTicker::default());
        let mut setup = setup(&[("a", shared)], states.clone());
        setup.clock = Arc::<ManualTicker>::clone(&ticker);
        let (_, handles) = registry(&setup, &[ONE]);
        let segments = &handles.first().unwrap().0;
        segments.follow_meta().await;
        assert!(states.of("a").is_off());
        store.deny_meta_check();
        store.put_meta(&key_of("sa"), announced(1));
        ticker.advance(Duration::from_mins(1));
        segments.follow_meta().await;
        assert!(!states.of("a").is_off(), "the retry is answered");
        segments.follow_meta().await;
        assert!(!states.of("a").is_off(), "the old refusal was taken");
    });
}

/// `count` ticks of the watcher while a pass runs (the pass is not waited for).
async fn ticks(waiter: &ManualWaiter, count: u64) {
    for _ in 0..count {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        settled(waiter, next).await;
    }
}

/// The far ceiling of a wait that must end by itself, so that a defect fails the test instead of hanging it.
async fn within<T>(wait: impl std::future::Future<Output = T>) -> Result<T, sr_rt::Elapsed> {
    let timer = sr_rt::ThreadTimer::new().unwrap();
    sr_rt::timeout(&timer, Duration::from_secs(5), wait).await
}
