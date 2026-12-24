//! What a flag set holds, and what a build that is not served may not change.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::TimerWaiter;
use sr_core::segments::{
    CallBound, Command, ConnStates, ProbePlan, Reply, SegmentSetup, Store, StoreError,
};
use sr_core::source::{BoxFuture, Source};
use sr_core::state::{Readiness, Registry, Status};
use sr_eval::Clock;
use sr_log::Logger;
use sr_rt::{Handle, ManualTimer};
use sr_time::Timestamp;

use super::{
    defines_beta, flag_file, named, rig_over, segments_bucket, segments_rig, served, value,
    ManualTicker, Mem, Rig, BROKEN, ENTRY_SET, KEY, SEGMENTS_SET, SET, STATIC_SEGMENTS,
};
use crate::common::run;

const BOTH: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

const RULED: &str = "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'targetingKey in segment(\"beta\")', variation: b}\n  defaultRule: {name: d, variation: a}\n";

const REFUSED_WITH_OTHER_SEGMENTS: &str =
    "name: s\napiKeys: [reload-key]\nflags:\n  - key: gone.yaml\nsegments:\n  - key: other.yaml\n";

fn members(member: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [{member}]\n"
    )
}

async fn value_in(rig: &Rig, key: &str, flag: &str) -> Option<i64> {
    served(&rig.registry, key, flag).await
}

fn fail_listing(mem: &Mem, prefix: Option<&str>) {
    *mem.fail_prefix.lock().unwrap() = prefix.map(str::to_owned);
}

fn throttle(mem: &Mem, key: Option<&str>) {
    *mem.throttled.lock().unwrap() = key.map(str::to_owned);
}

fn down(mem: &Mem, key: &str) {
    mem.down.lock().unwrap().insert(key.to_owned());
}

/// The flag set files, segment providers and entry listings the loader holds.
fn held(rig: &Rig) -> (usize, usize, usize) {
    let stats = rig.loader.stats();
    (
        stats.set_files_held,
        stats.segment_providers_held,
        stats.entry_lists_held,
    )
}

/// A removed or renamed flag set, and one that names no segments file any more, leaves nothing behind (semaphore
/// keeps only what the last listing named); while the listing fails, what is held stays.
#[test]
fn a_flag_set_that_left_is_not_held() {
    run(|handle| async move {
        const PLAIN: &str = "apiKeys: [reload-key]\nflags:\n  - key: f.yaml\n";
        let with_segments = SEGMENTS_SET.replace("name: s\n", "");
        let mem = Arc::new(Mem::default());
        mem.put("f.yaml", &flag_file(1));
        mem.put("segs.yaml", STATIC_SEGMENTS);
        mem.put("sets/a.yaml", &with_segments);
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 1, 1), "first load");
        for (old, new) in [
            ("sets/a.yaml", "sets/b.yaml"),
            ("sets/b.yaml", "sets/c.yaml"),
        ] {
            mem.delete(old);
            mem.put(new, &with_segments);
            rig.loader.pass().await;
            assert_eq!(held(&rig), (1, 1, 1), "renamed to {new}");
        }
        fail_listing(&mem, Some("sets/"));
        mem.delete("sets/c.yaml");
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 1, 1), "the listing fails");
        assert!(defines_beta(&rig), "the listing fails");
        fail_listing(&mem, None);
        mem.put("sets/d.yaml", PLAIN);
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 0, 1), "another set, without segments");
        mem.put("sets/d.yaml", &with_segments);
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 1, 1), "it names segments");
        mem.put("sets/d.yaml", PLAIN);
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 0, 1), "it names segments no more");
        mem.delete("sets/d.yaml");
        rig.loader.pass().await;
        assert_eq!(held(&rig), (0, 0, 0), "no flag set is left");
    });
}

/// A build that removes `segments` and is not served keeps the segment provider: the served state still uses it, and a
/// later listing that fails must find it.
#[test]
fn a_build_that_is_not_served_keeps_the_segment_provider() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            // the flags entry of the edit, and the read that the request limit refuses in that pass
            flags: &'static str,
            throttled: Option<&'static str>,
        }
        let cases = [
            Case {
                name: "the flags are not usable",
                flags: "gone.yaml",
                throttled: None,
            },
            Case {
                name: "the request limit cuts the build",
                flags: "f.yaml",
                throttled: Some("f.yaml"),
            },
        ];
        for case in cases {
            let mem = segments_bucket();
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert!(defines_beta(&rig), "{}: first load", case.name);

            mem.put(
                "sets/s.yaml",
                &format!(
                    "name: s\napiKeys: [reload-key]\nflags:\n  - key: {}\n",
                    case.flags
                ),
            );
            mem.put("f.yaml", &flag_file(2));
            throttle(&mem, case.throttled);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}: refused", case.name);

            mem.put("sets/s.yaml", SEGMENTS_SET);
            throttle(&mem, None);
            fail_listing(&mem, Some("segs.yaml"));
            // a pass of the one place drops the listings that a cut round kept, so it sees the revert
            rig.loader.pass_place(Some(0)).await;
            assert_eq!(value(&rig, "f").await, Some(2), "{}: served", case.name);
            assert!(defines_beta(&rig), "{}: the listing fails", case.name);
        }
    });
}

/// Refuses one build of the flag set `s` of `mem` with the edit `edit`, then takes the edit back and lets the listing
/// of `failing` fail in the pass that sees it.
async fn refuse_then_revert_while_listing_fails(
    mem: &Mem,
    rig: &mut Rig,
    edit: &str,
    set: &str,
    failing: &str,
) {
    mem.put("sets/s.yaml", edit);
    rig.loader.pass().await;
    mem.put("sets/s.yaml", set);
    fail_listing(mem, Some(failing));
    rig.loader.pass_place(Some(0)).await;
}

/// The provider of a build that is not served never stands in: a segment rule keeps the answer of the served files.
#[test]
fn a_build_that_is_not_served_does_not_replace_the_segment_provider() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put("f.yaml", RULED);
        mem.put("segs.yaml", &members("user"));
        mem.put("other.yaml", &members("someone-else"));
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "first load");
        refuse_then_revert_while_listing_fails(
            &mem,
            &mut rig,
            REFUSED_WITH_OTHER_SEGMENTS,
            SEGMENTS_SET,
            "segs.yaml",
        )
        .await;
        assert_eq!(value(&rig, "f").await, Some(2), "the listing fails");
    });
}

/// The listing of a build that is not served never replaces the listing of the served entry at the same place.
#[test]
fn a_build_that_is_not_served_does_not_replace_the_listing_of_an_entry() {
    run(|handle| async move {
        let set = format!("{ENTRY_SET}a/\n");
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", &set);
        mem.put("a/f.yaml", &flag_file(1));
        mem.put("b/f.yaml", BROKEN);
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "first load");
        let edit = format!("{ENTRY_SET}b/\n");
        refuse_then_revert_while_listing_fails(&mem, &mut rig, &edit, &set, "a/").await;
        assert_eq!(value(&rig, "f").await, Some(1), "the listing fails");
    });
}

/// Semaphore keeps the last good content of a file only when what holds it is served (`Consumer.variantOf` sets
/// `pending`, `assignClaims` promotes it): the content that only a refused build read never stands in.
#[test]
fn the_content_that_a_refused_build_read_never_stands_in() {
    run(|handle| async move {
        #[derive(Clone, Copy)]
        enum Fault {
            ReadFails,
            Invalid,
            Deleted,
        }
        struct Case {
            name: &'static str,
            fault: Fault,
        }
        let cases = [
            Case {
                name: "the read fails",
                fault: Fault::ReadFails,
            },
            Case {
                name: "the file is invalid",
                fault: Fault::Invalid,
            },
            Case {
                name: "the file is deleted",
                fault: Fault::Deleted,
            },
        ];
        for case in cases {
            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", BOTH);
            mem.put("f.yaml", &flag_file(1));
            mem.put("g.yaml", &named("g", 1));
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}: first load", case.name);

            mem.put(
                "sets/s.yaml",
                &format!("{BOTH}segments:\n  - key: gone.yaml\n"),
            );
            mem.put("f.yaml", &flag_file(2));
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}: refused", case.name);

            mem.put("sets/s.yaml", BOTH);
            mem.put("f.yaml", &flag_file(1));
            match case.fault {
                Fault::ReadFails => down(&mem, "f.yaml"),
                Fault::Invalid => mem.put("f.yaml", BROKEN),
                Fault::Deleted => mem.delete("f.yaml"),
            }
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}: reverted", case.name);
        }
    });
}

/// As above for a segments file.
#[test]
fn the_segments_that_a_refused_build_read_never_stand_in() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put("f.yaml", RULED);
        mem.put("segs.yaml", &members("user"));
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "first load");

        mem.put("sets/s.yaml", &SEGMENTS_SET.replace("f.yaml", "gone.yaml"));
        mem.put("segs.yaml", &members("someone-else"));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "refused");

        mem.put("sets/s.yaml", SEGMENTS_SET);
        mem.put("segs.yaml", &members("user"));
        down(&mem, "segs.yaml");
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "the read fails");
    });
}

/// Nothing of a refused build stands in for a flag set that was never served (the Go relay serves nothing there).
#[test]
fn a_set_that_was_never_served_takes_nothing_of_a_refused_build() {
    run(|handle| async move {
        let mem = segments_bucket();
        let mut rig = segments_rig(&handle, &mem);
        mem.put(
            "sets/s.yaml",
            &format!("{SET}segments:\n  - key: gone.yaml\n"),
        );
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "refused");
        mem.put("sets/s.yaml", SET);
        mem.put("f.yaml", &flag_file(1));
        down(&mem, "f.yaml");
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "the flag file cannot be read");

        let mem = segments_bucket();
        mem.put("f.yaml", RULED);
        mem.put("other.yaml", &members("user"));
        let mut rig = segments_rig(&handle, &mem);
        refuse_then_revert_while_listing_fails(
            &mem,
            &mut rig,
            REFUSED_WITH_OTHER_SEGMENTS,
            SEGMENTS_SET,
            "segs.yaml",
        )
        .await;
        assert_eq!(
            value(&rig, "f").await,
            None,
            "never served without its segments"
        );
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, None, "nor one pass later");
        fail_listing(&mem, None);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "listed again");
        assert!(defines_beta(&rig), "the segments of the file that is named");

        // nor does the listing of the refused build, and with it the content it read
        let mem = Arc::new(Mem::default());
        mem.put("a/f.yaml", &flag_file(1));
        let mut rig = segments_rig(&handle, &mem);
        let set = format!("{ENTRY_SET}a/\n");
        let edit = format!("{set}segments:\n  - key: gone.yaml\n");
        refuse_then_revert_while_listing_fails(&mem, &mut rig, &edit, &set, "a/").await;
        assert_eq!(value(&rig, "f").await, None, "the prefix cannot be listed");
    });
}

/// A flag set that holds nothing is not served from a part of its files (semaphore `resolveLoc`: an entry that cannot
/// be listed is a problem of the flag set file).
#[test]
fn a_set_never_served_is_not_served_while_an_entry_cannot_be_listed() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            set: String,
            failing: &'static str,
        }
        let cases = [
            Case {
                name: "one of two flag prefixes",
                set: format!("{ENTRY_SET}a/\n  - prefix: b/\n"),
                failing: "b/",
            },
            Case {
                name: "a segments file",
                set: format!("{ENTRY_SET}a/\nsegments:\n  - key: segs.yaml\n"),
                failing: "segs.yaml",
            },
        ];
        for case in cases {
            let mem = segments_bucket();
            mem.put("a/f.yaml", &flag_file(1));
            mem.put("b/g.yaml", &named("g", 1));
            mem.put("sets/s.yaml", &case.set);
            fail_listing(&mem, Some(case.failing));
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, None, "{}", case.name);
            fail_listing(&mem, None);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}: listed", case.name);
        }
    });
}

/// A served set whose segments prefix is empty has no provider, and keeps what it held when the prefix cannot be
/// listed: the whole set file has a problem (semaphore `resolvePrefix`, `failPrefix`).
#[test]
fn a_served_set_with_no_segments_keeps_what_it_held_while_the_prefix_cannot_be_listed() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put(
            "sets/s.yaml",
            &format!("{SET}segments:\n  - prefix: seg/\n"),
        );
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "served");
        fail_listing(&mem, Some("seg/"));
        mem.put("f.yaml", &flag_file(2));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "the old flags");
        fail_listing(&mem, None);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "listed again");
    });
}

/// A flag file that two flag sets name stands in for each with what that set served of it.
#[test]
fn a_shared_flag_file_stands_in_for_each_set_with_what_it_served() {
    run(|handle| async move {
        let other = |segments: &str| {
            format!("name: t\napiKeys: [other-{KEY}]\nflags:\n  - key: f.yaml\n{segments}")
        };
        let other_key = format!("other-{KEY}");
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET);
        mem.put("sets/t.yaml", &other(""));
        mem.put("f.yaml", &flag_file(1));
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        mem.put("sets/t.yaml", &other("segments:\n  - key: gone.yaml\n"));
        mem.put("f.yaml", &flag_file(2));
        rig.loader.pass().await;
        let both = (
            value(&rig, "f").await,
            value_in(&rig, &other_key, "f").await,
        );
        assert_eq!(both, (Some(2), Some(1)), "one reads it, one is refused");
        mem.put("sets/t.yaml", &other(""));
        mem.put("f.yaml", &flag_file(3));
        down(&mem, "f.yaml");
        rig.loader.pass().await;
        let both = (
            value(&rig, "f").await,
            value_in(&rig, &other_key, "f").await,
        );
        assert_eq!(both, (Some(2), Some(1)), "the read fails");
    });
}

/// A clock that the test sets, in seconds.
struct Movable(AtomicI64);

impl Clock for Movable {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(self.0.load(Ordering::SeqCst)).unwrap()
    }
}

/// A scheduled step of a file that two flag sets hold is advanced once: they go on sharing its flags.
#[test]
fn a_due_step_of_a_shared_flag_file_is_advanced_once() {
    run(|handle| async move {
        // more dates than are made ready when the file is loaded
        let mut stepped = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {name: d, variation: a}\n  scheduledRollout:\n".to_owned();
        for month in 1..=8 {
            writeln!(
                stepped,
                "    - date: 2024-0{month}-01T00:00:00Z\n      defaultRule: {{name: d, variation: b}}"
            )
            .unwrap();
        }
        let other_key = format!("other-{KEY}");
        let mem = Arc::new(Mem::default());
        // a second file that stays readable: a set with no readable file keeps its state as a whole
        mem.put("sets/s.yaml", BOTH);
        mem.put(
            "sets/t.yaml",
            &format!("name: t\napiKeys: [{other_key}]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n"),
        );
        mem.put("g.yaml", &named("g", 1));
        mem.put("f.yaml", &stepped);
        let clock = Arc::new(Movable(AtomicI64::new(0)));
        let mut rig = rig_over(&handle, &mem);
        rig.loader = rig.loader.with_clock(Arc::<Movable>::clone(&clock));
        rig.loader.pass().await;
        let after: Timestamp = "2025-01-01T00:00:00Z".parse().unwrap();
        clock.0.store(after.as_second(), Ordering::SeqCst);
        // both sets then stand in with their own copy of what they served
        mem.put("f.yaml", &stepped);
        down(&mem, "f.yaml");
        rig.loader.pass().await;
        let registry = rig.registry.load();
        let one = registry.resolve(KEY).unwrap();
        let two = registry.resolve(&other_key).unwrap();
        assert!(
            Arc::ptr_eq(&one.flags["f"], &two.flags["f"]),
            "advanced once"
        );
    });
}

/// The Go relay builds only what it serves: a refused build says nothing of its rules and definitions.
#[test]
fn a_refused_build_warns_of_no_rule_and_no_definition() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put("f.yaml", RULED);
        mem.put(
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: gamma\n    connection: nowhere\n",
        );
        mem.put(
            "sets/s.yaml",
            &format!("{SEGMENTS_SET}  - key: gone.yaml\n"),
        );
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        let sink = rig.sink.clone();
        let told = || {
            (
                sink.lines_with("the rule uses a segment that is not defined"),
                sink.lines_with("dynamic segment definitions rejected"),
            )
        };
        assert_eq!(told(), (0, 0), "refused");
        mem.put("sets/s.yaml", SEGMENTS_SET);
        rig.loader.pass().await;
        assert_eq!(told(), (1, 1), "served");
        mem.put("f.yaml", RULED);
        rig.loader.pass().await;
        assert_eq!(told(), (1, 1), "built again");
    });
}

/// A build that the request limit cut does not lose the served segments file: new flags are served when the file
/// cannot be read after the edit is taken back.
#[test]
fn a_cut_build_keeps_the_served_segments_file() {
    run(|handle| async move {
        let mem = segments_bucket();
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        mem.put("sets/s.yaml", SET);
        mem.put("f.yaml", &flag_file(2));
        throttle(&mem, Some("f.yaml"));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(1), "cut");
        throttle(&mem, None);
        mem.put("sets/s.yaml", SEGMENTS_SET);
        down(&mem, "segs.yaml");
        rig.loader.pass_place(Some(0)).await;
        assert_eq!(value(&rig, "f").await, Some(2), "the read fails");
        assert!(defines_beta(&rig), "the segment is still defined");
    });
}

/// A store that keeps the plans it was told.
#[derive(Default)]
struct Recording {
    declared: Mutex<Vec<ProbePlan>>,
}

impl Store for Recording {
    fn declare(&self, plan: &ProbePlan) {
        self.declared.lock().unwrap().push(plan.clone());
    }

    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

fn setup(stores: BTreeMap<String, Arc<dyn Store>>) -> SegmentSetup {
    SegmentSetup {
        call: CallBound::new(
            None,
            Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
        ),
        states: ConnStates::logged(Logger::disabled()),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker),
        lru: None,
        max_id: 0,
    }
}

/// The stores are told the commands of what is served: a refused build does not replace them.
#[test]
fn a_refused_build_does_not_replace_the_commands_a_store_was_told() {
    run(|handle| async move {
        let lookup = |key: &str| {
            format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: beta, connection: mem, key: {key}}}\n"
            )
        };
        let mem = segments_bucket();
        mem.put("segs.yaml", &lookup("served"));
        mem.put("other.yaml", &lookup("refused"));
        let store = Arc::new(Recording::default());
        let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
        stores.insert("mem".to_owned(), Arc::<Recording>::clone(&store));
        let mut rig = rig_over(&handle, &mem);
        rig.loader = rig.loader.with_segments(setup(stores));
        let told = || {
            let plans = store.declared.lock().unwrap().clone();
            let sets = plans.iter().flat_map(|plan| &plan.sets);
            sets.map(|(key, _)| key.clone()).collect::<Vec<_>>()
        };
        rig.loader.pass().await;
        let served = told();
        assert_eq!(served.len(), 1, "first load: {served:?}");
        mem.put("sets/s.yaml", REFUSED_WITH_OTHER_SEGMENTS);
        rig.loader.pass().await;
        assert_eq!(told(), served, "refused");
        mem.put("sets/s.yaml", SEGMENTS_SET);
        rig.loader.pass().await;
        assert_eq!(told(), served, "reverted");
    });
}

fn two_buckets(handle: &Handle, mem: &Arc<Mem>, other: &Arc<Mem>) -> Rig {
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let mut sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::new();
    sources.insert("mem".to_owned(), Arc::<Mem>::clone(mem));
    sources.insert("other".to_owned(), Arc::<Mem>::clone(other));
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        handle,
        cfg,
        sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    let mut rig = rig_over(handle, mem);
    rig.loader = loader.with_segments(setup(BTreeMap::new()));
    rig.registry = registry;
    rig.status = status;
    rig
}

/// Two segments files of two connections with one key and one version are two files: the set follows the one it names.
#[test]
fn the_segments_of_another_connection_are_not_taken_for_the_served_ones() {
    run(|handle| async move {
        let set = |connection: &str| {
            format!("{SET}segments:\n  - {{connection: {connection}, key: segs.yaml}}\n")
        };
        let (mem, other) = (segments_bucket(), Arc::new(Mem::default()));
        // the same version as `segs.yaml` of the first bucket
        other.put("x", "");
        other.put("y", "");
        other.put("segs.yaml", &STATIC_SEGMENTS.replace("beta", "gamma"));
        mem.put("sets/s.yaml", &set("mem"));
        let mut rig = two_buckets(&handle, &mem, &other);
        rig.loader.pass().await;
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        assert!(defines_beta(&rig), "first load");
        mem.put("sets/s.yaml", &set("other"));
        rig.loader.pass().await;
        assert!(!defines_beta(&rig), "the file of the other connection");
    });
}
