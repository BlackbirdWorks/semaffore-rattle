//! Reload rows over an in-memory source: readiness after a first read that failed, and what a bad file tells and when.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_core::evaluation::evaluate_one_in;
use sr_core::lanes::LaneKey;
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::TimerWaiter;
use sr_core::segments::{CallBound, ConnStates, SegmentSetup, Store, Ticker};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{Readiness, Registry, Status};
use sr_core::trace::Child;
use sr_eval::{Clock, Context};
use sr_json::Value;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{Handle, ManualTimer};
use sr_time::Timestamp;

use crate::common::run;

mod held;
mod parsed;
mod wired;

const KEY: &str = "reload-key";

/// A secret-looking value is kept base64 encoded and decoded where it is used.
fn decode(text: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard.decode(text).unwrap();
    String::from_utf8(bytes).unwrap()
}

/// A clock of the segment caches that never moves.
struct ManualTicker;

impl Ticker for ManualTicker {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// A bucket in memory: put, delete, make reads fail, stop listings as the request limit does.
#[derive(Default)]
struct Mem {
    files: Mutex<BTreeMap<String, (u64, Vec<u8>)>>,
    stamp: AtomicU64,
    gets: AtomicU64,
    refuse_list: AtomicBool,
    down: Mutex<BTreeSet<String>>,
    fail_prefix: Mutex<Option<String>>,
    // a key whose read the request limit refuses
    throttled: Mutex<Option<String>>,
    // a key that the listing shows and whose read finds no object (`false`) or an empty one (`true`)
    vanished: Mutex<Option<(&'static str, bool)>>,
    forgotten: Mutex<Vec<String>>,
}

impl Mem {
    fn put(&self, key: &str, body: &str) {
        self.put_bytes(key, body.as_bytes().to_vec());
    }

    fn put_bytes(&self, key: &str, body: Vec<u8>) {
        let stamp = self.stamp.fetch_add(1, Ordering::SeqCst);
        self.files
            .lock()
            .unwrap()
            .insert(key.to_owned(), (stamp, body));
    }

    fn put_all(&self, files: &[(String, String)]) {
        let mut map = self.files.lock().unwrap();
        for (key, body) in files {
            let stamp = self.stamp.fetch_add(1, Ordering::SeqCst);
            map.insert(key.clone(), (stamp, body.as_bytes().to_vec()));
        }
    }

    fn delete(&self, key: &str) {
        self.files.lock().unwrap().remove(key);
    }
}

impl Source for Mem {
    fn forget_listing(&self, place: &str) {
        self.forgotten.lock().unwrap().push(place.to_owned());
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if self.refuse_list.load(Ordering::SeqCst) {
                return Err(SourceError::Throttled);
            }
            if self.fail_prefix.lock().unwrap().as_deref() == Some(prefix) {
                return Err(SourceError::failed("service"));
            }
            Ok(self
                .files
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, (stamp, body))| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(stamp.to_string()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            if self.throttled.lock().unwrap().as_deref() == Some(key) {
                return Err(SourceError::Throttled);
            }
            let down = self.down.lock().unwrap().contains(key);
            if down {
                return Err(SourceError::failed("service"));
            }
            let vanished = *self.vanished.lock().unwrap();
            if let Some((_, empty)) = vanished.filter(|(gone, _)| *gone == key) {
                return Err(if empty {
                    SourceError::Empty
                } else {
                    SourceError::NotFound
                });
            }
            let found = self.files.lock().unwrap().get(key).cloned();
            let (stamp, body) = found.ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(stamp.to_string()),
                body,
            })
        })
    }
}

struct Rig {
    loader: Loader,
    registry: Arc<Registry>,
    status: Arc<Status>,
    sink: Capture,
}

fn rig_over(handle: &Handle, mem: &Arc<Mem>) -> Rig {
    rig_at(handle, mem, Some("sets/"), None)
}

/// A rig whose flag set files are found under `prefix` or named by `key`.
fn rig_at(handle: &Handle, mem: &Arc<Mem>, prefix: Option<&str>, key: Option<&str>) -> Rig {
    let sink = Capture::default();
    let log = Logger::new(Format::Text, Level::Info, Arc::new(sink.clone()));
    let source: Arc<dyn Source> = Arc::<Mem>::clone(mem);
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: prefix.map(str::to_owned),
            key: key.map(str::to_owned),
        }],
        default_set: None,
    };
    let registry = Arc::new(Registry::new().with_logger(log));
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        handle,
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    Rig {
        loader,
        registry,
        status,
        sink,
    }
}

const TOLD: &str = "is not usable";

const SET: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n";

fn flag_file(value: i64) -> String {
    format!("f:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
}

/// What a step does to the bucket before one pass.
enum Step {
    Put(&'static str, String),
    Delete(&'static str),
    Refuse(bool),
}

use Step::{Delete, Put, Refuse};

const BROKEN: &str = "f: [not a flag";
// a text that is YAML and does not fit the model: its reason has no line, unlike the syntax error of BROKEN
const BROKEN_OTHER: &str = "g: {variations: [not, a, map]}";
const NOT_FAILING: &str = "is not failing any more";
const VALID_AGAIN: &str = "is valid again";
const CAP_SUMMARY: &str = "more flag set files are not usable than this log names";

fn put(key: &'static str, body: &str) -> Step {
    Put(key, body.to_owned())
}

/// `TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`, `TestLogs_ABadFlagSetFileIsToldOnceAfterItSettles` (invalid
/// `TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`, `TestLogs_ABadFlagSetFileIsToldOnceAfterItSettles` (invalid
/// content and a missing file wait for a second complete pass), `problemKey` (a changed reason is told again) and
/// `noteSetsValidAgain` / `noteRecoveredFiles` (one line when a problem ends).
#[test]
fn what_a_bad_file_tells_and_when() {
    run(|handle| async move {
        struct Row {
            name: &'static str,
            steps: Vec<Step>,
            told: usize,
            recovered: usize,
            valid_again: usize,
        }
        let good = flag_file(1);
        let rows = vec![
            Row {
                name: "broken stays broken over three polls",
                steps: vec![
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                ],
                told: 1,
                recovered: 0,
                valid_again: 0,
            },
            Row {
                name: "broken for one pass only is never told (settling)",
                steps: vec![put("f.yaml", BROKEN), put("f.yaml", &good)],
                told: 0,
                recovered: 0,
                valid_again: 0,
            },
            Row {
                name: "broken, fixed, broken again: told again, one recovery line",
                steps: vec![
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                    put("f.yaml", &good),
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                ],
                told: 2,
                recovered: 1,
                valid_again: 0,
            },
            Row {
                name: "another reason of the same kind is told again",
                steps: vec![
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN_OTHER),
                    put("f.yaml", BROKEN_OTHER),
                ],
                told: 2,
                recovered: 1, // as semaphore's noteRecoveredFiles: the old key ends while the new one settles
                valid_again: 0,
            },
            Row {
                name: "a listing the limit stopped judges nobody",
                steps: vec![
                    Refuse(true),
                    put("f.yaml", BROKEN),
                    Refuse(true),
                    Refuse(false),
                    Refuse(false),
                ],
                told: 1,
                recovered: 0,
                valid_again: 0,
            },
            Row {
                name: "a problem that stays is not told again after a partial pass",
                steps: vec![
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                    Refuse(true),
                    Refuse(false),
                ],
                told: 1,
                recovered: 0,
                valid_again: 0,
            },
            Row {
                name: "missing then invalid is a new problem",
                steps: vec![
                    Delete("f.yaml"),
                    Delete("f.yaml"),
                    put("f.yaml", BROKEN),
                    put("f.yaml", BROKEN),
                ],
                told: 2,
                recovered: 1, // the same quirk
                valid_again: 0,
            },
            Row {
                name: "a missing file that comes back is one recovery",
                steps: vec![Delete("f.yaml"), Delete("f.yaml"), put("f.yaml", &good)],
                told: 1,
                recovered: 1,
                valid_again: 0,
            },
            Row {
                name: "an invalid flag set file is told once and reported valid again",
                steps: vec![
                    put("sets/s.yaml", "not: [a set"),
                    put("sets/s.yaml", "not: [a set"),
                    put("sets/s.yaml", SET),
                ],
                told: 1,
                recovered: 0,
                valid_again: 1,
            },
        ];
        for row in rows {
            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", SET);
            mem.put("f.yaml", &good);
            let mut rig = rig_over(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(
                rig.sink.lines_with(TOLD),
                0,
                "{}: a good start tells nothing",
                row.name
            );
            let mut partial_told = None;
            for step in row.steps {
                match step {
                    Put(key, body) => mem.put(key, &body),
                    Delete(key) => mem.delete(key),
                    Refuse(on) => mem.refuse_list.store(on, Ordering::SeqCst),
                }
                rig.loader.pass().await;
                if mem.refuse_list.load(Ordering::SeqCst) {
                    partial_told = Some(rig.sink.lines_with(TOLD));
                }
            }
            if row.name == "a listing the limit stopped judges nobody" {
                assert_eq!(
                    partial_told,
                    Some(0),
                    "{}: no line before the read is complete",
                    row.name
                );
            }
            let all = rig.sink.text();
            assert_eq!(rig.sink.lines_with(TOLD), row.told, "{}: {all}", row.name);
            assert_eq!(
                rig.sink.lines_with(NOT_FAILING),
                row.recovered,
                "{}: {all}",
                row.name
            );
            assert_eq!(
                rig.sink.lines_with(VALID_AGAIN),
                row.valid_again,
                "{}: {all}",
                row.name
            );
        }
    });
}

/// `TestLogs_ManyBadFilesAreSummarised`, `TestLogs_FilesPastTheCapAreNamedWhenSlotsFree`,
/// `TestLogs_AnUnchangedPassNamesNothingNew`: at most twenty files are named, one summary line says how many are not,
/// an unchanged pass names nothing new, and a file past the cap is named when a slot is free.
#[test]
fn many_bad_files_are_summarised_and_named_when_slots_free() {
    run(|handle| async move {
        const SETS: usize = 25;
        let mem = Arc::new(Mem::default());
        for i in 0..SETS {
            mem.put(
                &format!("sets/s{i:02}.yaml"),
                &format!("name: s{i:02}\napiKeys: [key-{i:02}]\nflags:\n  - key: f{i:02}.yaml\n"),
            );
            mem.put(&format!("f{i:02}.yaml"), &flag_file(1));
        }
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        for i in 0..SETS {
            mem.put(&format!("f{i:02}.yaml"), BROKEN);
        }
        rig.loader.pass().await;
        assert_eq!(
            rig.sink.lines_with(TOLD),
            0,
            "the first pass that sees a problem tells nothing"
        );
        rig.loader.pass().await;
        assert_eq!(rig.sink.lines_with(TOLD), 20, "twenty are named");
        assert_eq!(rig.sink.lines_with(CAP_SUMMARY), 1, "one summary line");
        rig.loader.pass().await;
        rig.loader.pass().await;
        assert_eq!(
            rig.sink.lines_with(TOLD),
            20,
            "an unchanged pass names nothing new"
        );
        assert_eq!(
            rig.sink.lines_with(CAP_SUMMARY),
            1,
            "the summary is not repeated"
        );
        for i in 0..3 {
            mem.put(&format!("f{i:02}.yaml"), &flag_file(2));
        }
        rig.loader.pass().await;
        assert_eq!(rig.sink.lines_with(NOT_FAILING), 3, "three recoveries");
        assert_eq!(
            rig.sink.lines_with(TOLD),
            23,
            "the three that were past the cap take the free slots at once"
        );
        assert_eq!(
            rig.sink.lines_with(CAP_SUMMARY),
            2,
            "the summary says the new count"
        );
        rig.loader.pass().await;
        assert_eq!(
            rig.sink.lines_with(TOLD),
            23,
            "the last two stay unnamed while no slot is free"
        );
        assert_eq!(rig.sink.lines_with(CAP_SUMMARY), 2);
    });
}

fn two_files() -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", SET_AB.to_owned()),
        ("a.yaml", named("fa", 1)),
        ("b.yaml", named("fb", 1)),
    ]
}

const SET_AB: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n";

fn named(flag: &str, value: i64) -> String {
    format!(
        "{flag}:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
}

struct FixedClock(Timestamp);

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        self.0
    }
}

async fn value(rig: &Rig, flag: &str) -> Option<i64> {
    served(&rig.registry, KEY, flag).await
}

async fn served(registry: &Registry, key: &str, flag: &str) -> Option<i64> {
    let set = registry.load().resolve(key)?;
    let ctx = Context {
        key: "user".to_owned(),
        anonymous: false,
        attributes: BTreeMap::new(),
    };
    let clock = FixedClock("2025-06-15T12:00:00Z".parse().unwrap());
    evaluate_one_in(&set, flag, &ctx, &clock, &mut Child::default())
        .await
        .and_then(|o| o.value)
        .and_then(|value| match value.as_ref() {
            Value::Number(number) => number.as_i64(),
            _ => None,
        })
}

/// A bad flag file holds only itself: the other files serve what they read now, a file that never loaded is left out,
/// A bad flag file holds only itself: the other files serve what they read now, a file that never loaded is left out,
/// and the flag set fails as a whole only when none of its files is readable and valid now (it serves its last good
/// version then, or nothing). `Consumer.variantOf` / `Consumer.serve`; `TestConsumer_Handle_FailedFileOfASet`,
/// `TestFileStore_HalfWrittenFlagFileKeepsTheLastGoodVersion`, `TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion`,
/// `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`.
#[test]
fn a_bad_flag_file_holds_only_itself() {
    run(|handle| async move {
        struct Row {
            name: &'static str,
            first: Vec<(&'static str, String)>,
            passes: Vec<Vec<Step>>,
            want_a: Option<i64>,
            want_b: Option<i64>,
            want: Readiness,
            recovered: usize,
        }
        let broken = |key| Put(key, BROKEN.to_owned());
        let rows = vec![
            Row {
                name: "a changes to good while b breaks: new a, old b",
                first: two_files(),
                passes: vec![vec![Put("a.yaml", named("fa", 2)), broken("b.yaml")]],
                want_a: Some(2),
                want_b: Some(1),
                want: Readiness::Ready("serving"),
                recovered: 0,
            },
            Row {
                name: "first read with one of two files broken: the other serves",
                first: vec![
                    ("sets/s.yaml", SET_AB.to_owned()),
                    ("a.yaml", named("fa", 1)),
                    ("b.yaml", BROKEN.to_owned()),
                ],
                passes: vec![],
                want_a: Some(1),
                want_b: None,
                want: Readiness::Ready("serving"),
                recovered: 0,
            },
            Row {
                name: "first read with every file broken: nothing is served, the relay is ready",
                first: vec![
                    ("sets/s.yaml", SET_AB.to_owned()),
                    ("a.yaml", BROKEN.to_owned()),
                    ("b.yaml", BROKEN.to_owned()),
                ],
                passes: vec![],
                want_a: None,
                want_b: None,
                want: Readiness::Ready("empty"),
                recovered: 0,
            },
            Row {
                name: "a broken file recovers: its new content, one recovery line",
                first: two_files(),
                passes: vec![
                    vec![broken("b.yaml")],
                    vec![broken("b.yaml")],
                    vec![Put("b.yaml", named("fb", 3))],
                ],
                want_a: Some(1),
                want_b: Some(3),
                want: Readiness::Ready("serving"),
                recovered: 1,
            },
            Row {
                name: "a file is deleted while another changes: old b stays, new a serves",
                first: two_files(),
                passes: vec![vec![Delete("b.yaml"), Put("a.yaml", named("fa", 2))]],
                want_a: Some(2),
                want_b: Some(1),
                want: Readiness::Ready("serving"),
                recovered: 0,
            },
            Row {
                name: "every file breaks after a good read: the last good version serves",
                first: two_files(),
                passes: vec![vec![broken("a.yaml"), Delete("b.yaml")]],
                want_a: Some(1),
                want_b: Some(1),
                want: Readiness::Ready("serving"),
                recovered: 0,
            },
            Row {
                name: "the only file is missing on a first read: nothing is served",
                first: vec![("sets/s.yaml", SET_AB.to_owned())],
                passes: vec![],
                want_a: None,
                want_b: None,
                want: Readiness::Ready("empty"),
                recovered: 0,
            },
        ];
        for row in rows {
            let mem = Arc::new(Mem::default());
            for (key, body) in &row.first {
                mem.put(key, body);
            }
            let mut rig = rig_over(&handle, &mem);
            rig.loader.pass().await;
            for edits in row.passes {
                for step in edits {
                    match step {
                        Put(key, body) => mem.put(key, &body),
                        Delete(key) => mem.delete(key),
                        Refuse(on) => mem.refuse_list.store(on, Ordering::SeqCst),
                    }
                }
                rig.loader.pass().await;
            }
            assert_eq!(value(&rig, "fa").await, row.want_a, "{}: a", row.name);
            assert_eq!(value(&rig, "fb").await, row.want_b, "{}: b", row.name);
            assert_eq!(rig.status.readiness(), row.want, "{}", row.name);
            assert_eq!(
                rig.sink.lines_with(NOT_FAILING),
                row.recovered,
                "{}",
                row.name
            );
        }
    });
}

/// A flag set file is read up to 1 MiB (`polling.DefaultMaxSetFileBytes`): at exactly the limit it is served, one byte
/// over and at 1.5 MiB it is refused like an unusable file. A refused file is ready and `empty` at the first load, and at
/// a reload the last good set stays and the relay says `serving`. Rows of a run of the Go relay.
#[test]
fn a_flag_set_file_over_one_mib_is_refused_like_an_unusable_one() {
    run(|handle| async move {
        struct Row {
            name: &'static str,
            size: usize,
            first: Option<i64>,
            first_readiness: Readiness,
            reload: Option<i64>,
            reload_readiness: Readiness,
        }
        const MIB: usize = 1 << 20;
        let padded = |size: usize| {
            let head = format!("{SET}# ");
            let tail = size - head.len() - 1;
            format!("{head}{}\n", "x".repeat(tail))
        };
        let rows = [
            Row {
                name: "exactly the limit",
                size: MIB,
                first: Some(1),
                first_readiness: Readiness::Ready("serving"),
                reload: Some(1),
                reload_readiness: Readiness::Ready("serving"),
            },
            Row {
                name: "one byte over",
                size: MIB + 1,
                first: None,
                first_readiness: Readiness::Ready("empty"),
                reload: Some(1),
                reload_readiness: Readiness::Ready("serving"),
            },
            Row {
                name: "1.5 MiB",
                size: MIB + MIB / 2,
                first: None,
                first_readiness: Readiness::Ready("empty"),
                reload: Some(1),
                reload_readiness: Readiness::Ready("serving"),
            },
        ];
        for row in rows {
            let set = padded(row.size);
            assert_eq!(set.len(), row.size, "{}: the file has its size", row.name);
            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", &set);
            mem.put("f.yaml", &flag_file(1));
            let mut rig = rig_over(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(
                value(&rig, "f").await,
                row.first,
                "{}: first load",
                row.name
            );
            assert_eq!(
                rig.status.readiness(),
                row.first_readiness,
                "{}: first load",
                row.name
            );

            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", SET);
            mem.put("f.yaml", &flag_file(1));
            let mut rig = rig_over(&handle, &mem);
            rig.loader.pass().await;
            mem.put("sets/s.yaml", &set);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, row.reload, "{}: reload", row.name);
            assert_eq!(
                rig.status.readiness(),
                row.reload_readiness,
                "{}: reload",
                row.name
            );
        }
    });
}

/// The reasons and the wording of the warning for a refused file, as the Go relay logs them (run on Go: the reason with
/// the kind and the `flags <place>:` prefix, the key errors, a set whose only flag file is refused is not served).
#[test]
fn a_refused_file_tells_the_words_of_the_go_relay() {
    run(|handle| async move {
        struct Row {
            name: &'static str,
            files: Vec<(&'static str, String)>,
            want: Vec<&'static str>,
        }
        let bad = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n";
        let four = (1..=4).fold(String::new(), |mut all, i| {
            let _ = write!(
                all,
                "b{i}:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n"
            );
            all
        });
        let query = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n  targeting:\n    - query: \"(((\"\n      variation: a\n";
        let set = |keys: &str, files: &[&str]| {
            let flags = files.iter().fold(String::new(), |mut all, f| {
                let _ = writeln!(all, "  - key: {f}");
                all
            });
            format!("name: s\napiKeys: [{keys}]\nflags:\n{flags}")
        };
        let rows = [
        Row {
            name: "the only flag file is refused: the set is not served, the reason names kind and place",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                ("bad.yaml", bad.to_owned()),
            ],
            want: vec![
                "flags mem/bad.yaml: the object is not valid: 1 problems, first problem: undeclared-variation, in flags \"f\"",
                "the flag set is not served until the file is fixed",
            ],
        },
        Row {
            name: "four flags are named three and one more",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                ("bad.yaml", four),
            ],
            want: vec![
                "the object is not valid: 4 problems, first problem: undeclared-variation, in flags \"b1\", \"b2\", \"b3\" and 1 more",
            ],
        },
        Row {
            name: "a query that does not parse is a flag check failure",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                ("bad.yaml", query.to_owned()),
            ],
            want: vec!["the object is not valid: 1 flags do not pass the flag check: \"f\""],
        },
        Row {
            name: "one of two flag files is refused: the other is served",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml", "good.yaml"])),
                ("bad.yaml", bad.to_owned()),
                ("good.yaml", flag_file(1).replace("f:", "g:")),
            ],
            want: vec![
                "the file is not served until it is fixed, the other files of the flag set are served",
            ],
        },
        Row {
            name: "a bad date is told with its path, the expected form and the line",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                (
                    "bad.yaml",
                    "f:\n  variations:\n    a: 1\n    b: 2\n  defaultRule:\n    variation: a\n  scheduledRollout:\n    - date: notadate\n".to_owned(),
                ),
            ],
            want: vec![
                "the object is not a valid document: f.scheduledRollout[0].date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 8",
            ],
        },
        Row {
            name: "a date as a variation value names the flag",
            files: vec![
                ("sets/s.yaml", set("k1", &["bad.yaml"])),
                (
                    "bad.yaml",
                    "f:\n  variations:\n    a: 2001-01-01\n  defaultRule:\n    variation: a\n".to_owned(),
                ),
            ],
            want: vec![
                "the object is not valid: 1 problems, first problem: invalid-value, in flags \"f\"",
            ],
        },
        Row {
            name: "a repeated key",
            files: vec![
                ("sets/s.yaml", set("k1, k1", &["f.yaml"])),
                ("f.yaml", flag_file(1)),
            ],
            want: vec![
                "flag set: flagspec: invalid document: documents[0].flagSets[0].apiKeys[1]: duplicate of documents[0].flagSets[0].apiKeys[0]",
            ],
        },
        Row {
            name: "an empty key",
            files: vec![
                ("sets/s.yaml", set("k1, \"\"", &["f.yaml"])),
                ("f.yaml", flag_file(1)),
            ],
            want: vec![
                "flag set: flagspec: invalid document: documents[0].flagSets[0].apiKeys[1]: apiKeys holds an empty entry",
            ],
        },
    ];
        for row in rows {
            let mem = Arc::new(Mem::default());
            for (key, body) in &row.files {
                mem.put(key, body);
            }
            let mut rig = rig_over(&handle, &mem);
            rig.loader.pass().await;
            rig.loader.pass().await;
            let logged = rig.sink.text().replace("\\\"", "\"");
            for want in row.want {
                assert!(
                    logged.contains(want),
                    "{}: {want} is not in {logged}",
                    row.name
                );
            }
        }
    });
}

/// A flag file named by its key whose LISTING failed is not a missing object (the store was down): the other file
/// serves, the relay is ready and degraded, and the next complete pass tells nothing about a missing file.
#[test]
fn a_failed_listing_of_a_flag_file_is_not_a_missing_object() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        for (key, body) in two_files() {
            mem.put(key, &body);
        }
        *mem.fail_prefix.lock().unwrap() = Some("a.yaml".to_owned());
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, None);
        assert_eq!(value(&rig, "fb").await, Some(1));
        assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
        rig.loader.pass().await;
        rig.loader.pass().await;
        assert_eq!(rig.sink.lines_with("does not exist"), 0);
        *mem.fail_prefix.lock().unwrap() = None;
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(1));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

/// `TestConsumer_Run_UnreadSources`: the listing works and every flag set file is refused by the store: not read, so
/// not ready; one file of several unreadable: read. `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`:
/// content that does not parse was read.
#[test]
fn readiness_after_a_first_read_that_failed() {
    run(|handle| async move {
        // every flag set file is unreadable
        let mem = Arc::new(Mem::default());
        mem.put("sets/a.yaml", SET);
        mem.down.lock().unwrap().insert("sets/a.yaml".to_owned());
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
        // the store answers: ready and serving
        mem.down.lock().unwrap().clear();
        mem.put("f.yaml", &flag_file(1));
        rig.loader.pass().await;
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        // one of two unreadable on a first read: read
        let mem = Arc::new(Mem::default());
        mem.put("sets/a.yaml", SET);
        mem.put(
            "sets/b.yaml",
            "name: b\napiKeys: [other-key]\nflags:\n  - key: f.yaml\n",
        );
        mem.put("f.yaml", &flag_file(1));
        mem.down.lock().unwrap().insert("sets/b.yaml".to_owned());
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
        // content that does not parse: read, nothing served
        let mem = Arc::new(Mem::default());
        mem.put("sets/a.yaml", "not: [a set");
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
    });
}

/// flag set next to it keeps updating.
#[test]
fn an_unusable_flag_set_file_holds_its_flag_set_whole() {
    run(|handle| async move {
        const OTHER: &str = "name: o\napiKeys: [other-key]\nflags:\n  - key: o.yaml\n";
        const BAD_SET: &str = "name: s\napiKeys: [reload-key]\nflags: [not a list";
        for (name, down) in [("invalid document", false), ("unreadable document", true)] {
            let mem = Arc::new(Mem::default());
            for (key, body) in two_files() {
                mem.put(key, &body);
            }
            mem.put("sets/o.yaml", OTHER);
            mem.put("o.yaml", &named("fo", 1));
            let mut rig = rig_over(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "fa").await, Some(1), "{name}");
            if down {
                mem.put("sets/s.yaml", &format!("{SET_AB}# touched\n"));
                mem.down.lock().unwrap().insert("sets/s.yaml".to_owned());
            } else {
                mem.put("sets/s.yaml", BAD_SET);
            }
            mem.put("a.yaml", &named("fa", 2));
            mem.put("o.yaml", &named("fo", 2));
            rig.loader.pass().await;
            assert_eq!(value(&rig, "fa").await, Some(1), "{name}: held whole");
            assert_eq!(value(&rig, "fb").await, Some(1), "{name}");
            assert_eq!(
                served(&rig.registry, "other-key", "fo").await,
                Some(2),
                "{name}: the other flag set serves its update"
            );
            mem.down.lock().unwrap().clear();
            mem.put("sets/s.yaml", SET_AB);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "fa").await, Some(2), "{name}: valid again");
        }
    });
}

const ENTRY_SET: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - prefix: ";

/// A listing that fails is stood in for by the last listing of the SAME entry only: when the set file moves the entry
/// to another prefix and the new prefix cannot be listed, the flags of the old prefix are not served.
#[test]
fn a_failed_listing_does_not_reuse_the_listing_of_another_entry() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", &format!("{ENTRY_SET}a/\n"));
        mem.put("a/f.yaml", &named("fa", 1));
        mem.put("b/f.yaml", &named("fb", 5));
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(1));
        mem.put("sets/s.yaml", &format!("{ENTRY_SET}b/\n"));
        *mem.fail_prefix.lock().unwrap() = Some("b/".to_owned());
        rig.loader.pass().await;
        assert_eq!(
            value(&rig, "fa").await,
            None,
            "the old prefix is not served"
        );
        assert_eq!(value(&rig, "fb").await, None);
        *mem.fail_prefix.lock().unwrap() = None;
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fb").await, Some(5));
        assert_eq!(value(&rig, "fa").await, None);
    });
}

/// The version of a flag set follows the content it serves (`Consumer.add`: the object name of a served file carries
/// the checksum of its served content): while a changed file is unreadable and its last good content stands in, the
/// set is not versioned by the new object, so the pass that reads it gives another version.
#[test]
fn the_version_follows_the_served_content_of_a_file() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        for (key, body) in two_files() {
            mem.put(key, &body);
        }
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        let version = |rig: &Rig| rig.registry.load().resolve(KEY).map(|s| s.version.clone());
        mem.put("a.yaml", &named("fa", 2));
        mem.put("b.yaml", &named("fb", 5));
        mem.down.lock().unwrap().insert("a.yaml".to_owned());
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(1), "old a stands in");
        assert_eq!(value(&rig, "fb").await, Some(5));
        let held = version(&rig);
        mem.down.lock().unwrap().clear();
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(2), "a recovers");
        assert_ne!(version(&rig), held, "the version changes with the content");
    });
}

const SEGMENTS_SET: &str =
    "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n";
const STATIC_BODY: &str = "segments:\n  - name: beta\n    members: [alice]\n";
const STATIC_SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n";

fn segments_rig(handle: &Handle, mem: &Arc<Mem>) -> Rig {
    let mut rig = rig_over(handle, mem);
    rig.loader = rig.loader.with_segments(SegmentSetup {
        call: CallBound::new(
            None,
            Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
        ),
        states: ConnStates::logged(Logger::disabled()),
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker),
        lru: None,
        max_id: 0,
    });
    rig
}

const SEGMENT_SET: &str = "name: s\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n";
const SNAPSHOT: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: snap, connection: mem, mode: snapshot, version: {key: snap-version}}\n";
const GATED: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in, query: 'userId in segment(\"snap\")', variation: a}\n  defaultRule: {name: d, variation: b}\n";

/// The segment setup over `stores`, telling the states of the connections to `log`.
fn setup_with(stores: BTreeMap<String, Arc<dyn Store>>, log: Logger) -> SegmentSetup {
    SegmentSetup {
        call: CallBound::new(
            None,
            Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
        ),
        states: ConnStates::logged(log),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker),
        lru: None,
        max_id: 0,
    }
}

fn defines_beta(rig: &Rig) -> bool {
    rig.registry
        .load()
        .resolve(KEY)
        .and_then(|s| s.segments.clone())
        .is_some_and(|h| h.0.defines("beta"))
}

fn segments_bucket() -> Arc<Mem> {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENTS_SET);
    mem.put("f.yaml", &flag_file(1));
    mem.put("segs.yaml", STATIC_SEGMENTS);
    mem
}

/// A segments file that the flag set names by its key and that is deleted keeps its last good document, as a flag
/// file does (`Consumer.serve` falls back for any problem of a file, flag or segments).
#[test]
fn a_deleted_segments_file_keeps_its_last_good_document() {
    run(|handle| async move {
        let mem = segments_bucket();
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        assert!(defines_beta(&rig));
        mem.delete("segs.yaml");
        mem.put("f.yaml", &flag_file(2));
        rig.loader.pass().await;
        assert!(defines_beta(&rig), "the segment is still defined");
        assert_eq!(value(&rig, "f").await, Some(2), "the flags update");
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

/// A segments file that no longer decodes keeps its last good document, and the readiness stays `serving` on every
/// pass: a refused file is not a source in trouble (the flag files and the flag set files behave so).
#[test]
fn a_refused_segments_file_leaves_the_readiness_serving_on_every_pass() {
    run(|handle| async move {
        let mem = segments_bucket();
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        mem.put("segs.yaml", "segments: [not, a, document]");
        for pass in 1..=3 {
            rig.loader.pass().await;
            assert!(
                defines_beta(&rig),
                "pass {pass}: the segment is still defined"
            );
            assert_eq!(
                rig.status.readiness(),
                Readiness::Ready("serving"),
                "pass {pass}"
            );
        }
    });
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
/// The listing of an entry that a served set file no longer has is not held.
#[test]
fn the_listing_of_a_removed_entry_is_not_held() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        for prefix in ["a", "b", "c"] {
            mem.put(&format!("{prefix}/f.yaml"), &named(prefix, 1));
        }
        mem.put(
            "sets/s.yaml",
            &format!("{ENTRY_SET}a/\n  - prefix: b/\n  - prefix: c/\n"),
        );
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 0, 3), "three entries");
        mem.put("sets/s.yaml", &format!("{ENTRY_SET}a/\n"));
        rig.loader.pass().await;
        assert_eq!(held(&rig), (1, 0, 1), "one entry");
    });
}

/// Lanes share their sources: a place is forgotten only when no lane names it any more.
#[test]
fn a_place_that_another_lane_names_is_not_forgotten() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("shared/f.yaml", &flag_file(1));
        mem.put("own/f.yaml", &flag_file(1));
        let set = |name: &str, prefix: &str| {
            format!("name: {name}\napiKeys: [{name}-{KEY}]\nflags:\n  - prefix: {prefix}\n")
        };
        mem.put("one/s.yaml", &set("one", "shared/"));
        mem.put("two/s.yaml", &set("two", "shared/"));
        let rig = rig_over(&handle, &mem);
        let lane = |place: usize, prefix: &str| {
            let spec = SetSource {
                connection: "mem".to_owned(),
                prefix: Some(prefix.to_owned()),
                key: None,
            };
            rig.loader.lane_of(LaneKey::Source(spec), place)
        };
        let (mut one, mut two) = (lane(0, "one/"), lane(1, "two/"));
        one.pass().await;
        two.pass().await;
        let told = || std::mem::take(&mut *mem.forgotten.lock().unwrap());
        mem.put("one/s.yaml", &set("one", "own/"));
        one.pass().await;
        assert_eq!(told(), Vec::<String>::new(), "the other lane names it");
        drop(one);
        let mut left = told();
        left.sort();
        assert_eq!(left, ["one/", "own/"], "the first lane ends");
        drop(two);
        let mut left = told();
        left.sort();
        assert_eq!(left, ["shared/", "two/"], "no lane names it");
    });
}

/// The source is told of a place that no flag set names any more, so it drops what it kept of a listing of it.
#[test]
fn a_place_that_no_flag_set_names_is_forgotten() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("f.yaml", &flag_file(1));
        mem.put("g/f.yaml", &flag_file(1));
        mem.put(
            "sets/s.yaml",
            "apiKeys: [reload-key]\nflags:\n  - prefix: g/\n",
        );
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        let told = || std::mem::take(&mut *mem.forgotten.lock().unwrap());
        assert_eq!(told(), Vec::<String>::new(), "first load");
        mem.put("sets/s.yaml", SET);
        rig.loader.pass().await;
        assert_eq!(told(), ["g/"], "the entry changed");
        drop(rig);
        let mut left = told();
        left.sort();
        assert_eq!(left, ["f.yaml", "sets/"], "the loader ends");
    });
}

/// `pass.go` (`strings.HasSuffix(item.Key, "/")`): a prefix listing skips a key that ends in `/` (the folder marker
/// that S3 lists), for flag set files and for flag files. The file connection cannot hold such a key, so the bucket is in
/// memory; the dot rule has its own row in `loader.rs`.
#[test]
fn a_key_ending_in_a_slash_of_a_prefix_listing_is_not_read() {
    run(|handle| async move {
        let (key, folder) = (decode("cmVsb2FkLWtleQ=="), decode("Zm9sZGVy"));
        let mem = Arc::new(Mem::default());
        mem.put(
            "sets/s.yaml",
            &format!("name: s\napiKeys: [{key}]\nflags:\n  - prefix: fl/\n"),
        );
        mem.put(
            "sets/folder.yaml/",
            &format!("name: folder\napiKeys: [{folder}]\nflags:\n  - key: fl/shown.yaml\n"),
        );
        mem.put("fl/shown.yaml", &flag_file(1));
        mem.put(
            "fl/folder.yaml/",
            "other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
        );
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        let flags: Vec<String> = rig
            .registry
            .load()
            .resolve(&key)
            .map_or_else(Vec::new, |set| set.flags.keys().cloned().collect());
        assert_eq!(flags, ["f"], "the flag file with a slash is not read");
        assert!(
            rig.registry.load().resolve(&folder).is_none(),
            "the flag set file with a slash is not read"
        );
    });
}

/// `flagspec.UnmarshalSegments`: a segments file names its `apiVersion` and its `kind`; without either the file is
/// refused and, as nothing was ever read from it, the flag set is not served (Go answers 401 and `empty`, run on each
/// of these files). A document built in memory may leave them empty; a file may not.
#[test]
fn a_segments_file_without_its_header_is_refused() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            text: &'static str,
            served: bool,
        }
        let cases = [
            Case {
                name: "both keys",
                text: "apiVersion: semaphore/v1\nkind: Segments\n",
                served: true,
            },
            Case {
                name: "neither key",
                text: "",
                served: false,
            },
            Case {
                name: "apiVersion only",
                text: "apiVersion: semaphore/v1\n",
                served: false,
            },
            Case {
                name: "kind only",
                text: "kind: Segments\n",
                served: false,
            },
        ];
        for case in cases {
            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", SEGMENTS_SET);
            mem.put("f.yaml", &flag_file(1));
            mem.put("segs.yaml", &format!("{}{STATIC_BODY}", case.text));
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(
                rig.registry.load().resolve(KEY).is_some(),
                case.served,
                "{}",
                case.name
            );
            assert_eq!(
                rig.status.readiness(),
                Readiness::Ready(if case.served { "serving" } else { "empty" }),
                "{}",
                case.name
            );
        }
    });
}

/// Segments files as the Go relay read them (run on each): the header may come through a merge key, what no field asks
/// for does not refuse the file, and a member or a name is a string and nothing else.
#[test]
fn a_segments_file_is_read_as_the_go_relay_reads_it() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            input: String,
            want: bool,
        }
        const HEADER: &str = "apiVersion: semaphore/v1\nkind: Segments\n";
        let body = |extra: &str| format!("{HEADER}{STATIC_BODY}{extra}");
        let definition = |text: &str| format!("{HEADER}segments:\n  - name: beta\n    {text}\n");
        let merged = "<<: {apiVersion: semaphore/v1, kind: Segments}\n";
        let nested = format!("extra: {}{}\n", "[".repeat(200), "]".repeat(200));
        let aliases = (1..5).fold("x0: &a0 [1,1,1,1,1,1,1,1,1]\n".to_owned(), |text, n| {
            let of = vec![format!("*a{}", n - 1); 9].join(",");
            format!("{text}x{n}: &a{n} [{of}]\n")
        });
        let served = [
            ("header by a merge key", format!("{merged}{STATIC_BODY}")),
            (
                "header by a merged alias",
                format!(
                    "x: &h {{apiVersion: semaphore/v1, kind: Segments}}\n<<: *h\n{STATIC_BODY}"
                ),
            ),
            ("unknown: a repeated key", body("extra: {a: 1, a: 2}\n")),
            (
                "unknown: a huge integer",
                body("extra: 123456789012345678901234567890\n"),
            ),
            ("unknown: two nan keys", body("extra: {.nan: 1, .NaN: 2}\n")),
            ("unknown: deep nesting", body(&nested)),
            ("unknown: a bad int", body("extra: !!int abc\n")),
            ("unknown: a bad bool", body("extra: !!bool maybe\n")),
            ("unknown: many aliases", body(&aliases)),
            ("a byte order mark", format!("\u{feff}{}", body(""))),
            ("no segments key", HEADER.to_owned()),
            (
                "members by a merge key",
                format!("{HEADER}x: &m {{members: [u]}}\nsegments:\n  - name: beta\n    <<: *m\n"),
            ),
        ];
        let refused = [
            (
                "a YAML 1.2 directive",
                format!("%YAML 1.2\n---\n{}", body("")),
            ),
            ("a null member", definition("members: [u, ~]")),
            ("a number as member", definition("members: [u, 12]")),
            ("a null name", body("  - name: null\n    members: [u]\n")),
            ("a number as key", body("1: x\n")),
            ("only a comment", "# nothing\n".to_owned()),
        ];
        let cases = served
            .into_iter()
            .map(|row| (row, true))
            .chain(refused.into_iter().map(|row| (row, false)))
            .map(|((name, input), want)| Case { name, input, want });
        for case in cases {
            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", SEGMENTS_SET);
            mem.put("f.yaml", &flag_file(1));
            mem.put("segs.yaml", &case.input);
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(
                rig.registry.load().resolve(KEY).is_some(),
                case.want,
                "{}",
                case.name
            );
        }
    });
}

/// `Consumer.finish`: a flag set with no flag file to serve is not served, however good its segments file is (Go answers
/// 401 and `empty` for each).
#[test]
fn a_flag_set_without_a_readable_flag_file_is_not_served() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            input: &'static str,
        }
        let cases = [
            Case {
                name: "an empty flag file",
                input: "",
            },
            Case {
                name: "a flag file that does not parse",
                input: "f: [",
            },
            Case {
                name: "a flag file that does not pass the flag check",
                input: "f: {variations: {a: 1}}\n",
            },
        ];
        for Case { name, input } in cases {
            let mem = Arc::new(Mem::default());
            mem.put("sets/s.yaml", SEGMENTS_SET);
            mem.put("f.yaml", input);
            mem.put(
                "segs.yaml",
                &format!("apiVersion: semaphore/v1\nkind: Segments\n{STATIC_BODY}"),
            );
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            rig.loader.pass().await;
            assert!(rig.registry.load().resolve(KEY).is_none(), "{name}");
            assert_eq!(rig.status.readiness(), Readiness::Ready("empty"), "{name}");
            let all = rig.sink.text();
            assert!(
                all.contains("the flag set is not served until the file is fixed"),
                "{name}: {all}"
            );
        }
    });
}

/// `relaycore.unknownFields` for a segments file: the unknown keys are told once, with the kind `segments`, the count,
/// and the paths under the name of the object, the keys of each mapping sorted. The line and the name are what the Go
/// relay logged for this file; a pass that reads the same file again tells nothing.
#[test]
fn unknown_keys_of_a_segments_file_are_told_once() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put(
        "segs.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nextra: 1\nsegments:\n  - {name: beta, members: [alice], onEror: member}\n  - {name: two, members: [b], zed: 1, aa: 2}\n",
    );
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        rig.loader.pass().await;
        let all = rig.sink.text();
        let lines: Vec<&str> = all
            .lines()
            .filter(|line| line.contains("unknown fields"))
            .collect();
        assert_eq!(lines.len(), 1, "{all}");
        for piece in [
            "kind=\"segments\"".to_owned(),
            "count=4".to_owned(),
            format!(
                "fields={:?}",
                [
                    "extra",
                    "segments[0].onEror",
                    "segments[1].aa",
                    "segments[1].zed"
                ]
                .map(|path| format!("f-81015e1935ba-a2de205e/{path}"))
            ),
        ] {
            assert!(lines[0].contains(&piece), "{piece}: {}", lines[0]);
        }
    });
}

/// A segments file that never loaded refuses the whole flag set, and the log says so: the flag set is not served, not
/// "the other files are served" (`Consumer.variantOf` returns the first problem as the problem of the flag set file).
#[test]
fn a_never_loaded_segments_file_is_told_as_the_whole_flag_set_not_served() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENTS_SET);
        mem.put("f.yaml", &flag_file(1));
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        rig.loader.pass().await;
        let all = rig.sink.text();
        assert_eq!(rig.sink.lines_with(TOLD), 1, "{all}");
        assert!(
            all.contains("the flag set is not served until the file is fixed"),
            "{all}"
        );
        assert!(!all.contains("the other files of the flag set"), "{all}");
        assert!(rig.registry.load().resolve(KEY).is_none(), "not served");
    });
}

/// A segments listing that fails does not drop the documents it showed: when the listing is back and the document
/// is unchanged but a read would fail, the cached document is used and the flag files keep updating (the flag set is
/// not held for a document the relay already knows).
#[test]
fn a_failed_segments_listing_keeps_the_known_documents() {
    run(|handle| async move {
        let mem = segments_bucket();
        let mut rig = segments_rig(&handle, &mem);
        rig.loader.pass().await;
        *mem.fail_prefix.lock().unwrap() = Some("segs.yaml".to_owned());
        rig.loader.pass().await;
        *mem.fail_prefix.lock().unwrap() = None;
        mem.down.lock().unwrap().insert("segs.yaml".to_owned());
        mem.put("f.yaml", &flag_file(2));
        rig.loader.pass().await;
        assert_eq!(value(&rig, "f").await, Some(2), "the flags update");
        assert!(defines_beta(&rig));
    });
}
