//! Rows against the gopherstack AWS emulator 1.10.4, the port of semaffore's `tests/emulator.rs` as far as the source
//! and the loader go (its OFREP rows need the binary). A test cannot start a process, so the server is named by
//! `SEMAFFORE_S3_EMULATOR=127.0.0.1:<port>` (`docker run --rm -d -p 127.0.0.1::8000
//! ghcr.io/blackbirdworks/gopherstack:1.10.4`); without it every row says that it is skipped.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;
mod emulator_support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use emulator_support::{
    denying_proxy, emulator, flags, flaky_proxy, set_file, Admin, Rig, TENANT_KEY,
};
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::ratelimit::{Elapsed, Limit};
use sr_core::source::{ObjectInfo, Source, SourceError};
use sr_core::state::{Readiness, Registry, Status};

const SOURCE_OBJECTS: [(&str, &str); 5] = [
    ("conf/a.yaml", "first"),
    ("conf/b.yaml", "second, longer"),
    ("conf/sub/c.yaml", "third"),
    ("confx.yaml", "fourth"),
    ("other/d.yaml", "fifth"),
];

/// A clock that only moves when the test says so.
struct Stepped(Arc<Mutex<Duration>>);

impl Elapsed for Stepped {
    fn elapsed(&self) -> Duration {
        *self.0.lock().expect("clock")
    }
}

fn stepped() -> (Arc<Mutex<Duration>>, Arc<Stepped>) {
    let now = Arc::new(Mutex::new(Duration::ZERO));
    (Arc::clone(&now), Arc::new(Stepped(now)))
}

fn keys(found: Result<Vec<ObjectInfo>, SourceError>) -> Result<Vec<String>, SourceError> {
    found.map(|found| found.into_iter().map(|o| o.key).collect())
}

fn owned(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).to_owned()).collect()
}

/// `semaffore-testhelpers` `conformance::source`.
#[test]
fn the_s3_source_passes_the_source_rows() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "conformance");
    for (key, body) in SOURCE_OBJECTS {
        admin.put(key, body.as_bytes());
    }
    for page in [1000, 1] {
        let source = admin.source("").with_page_size(page);
        admin.world.rt.block_on(async {
            let listings: [(&str, &str, &[&str]); 4] = [
                (
                    "everything, sorted",
                    "",
                    &[
                        "conf/a.yaml",
                        "conf/b.yaml",
                        "conf/sub/c.yaml",
                        "confx.yaml",
                        "other/d.yaml",
                    ],
                ),
                (
                    "a folder",
                    "conf/",
                    &["conf/a.yaml", "conf/b.yaml", "conf/sub/c.yaml"],
                ),
                (
                    "a plain string prefix",
                    "conf",
                    &[
                        "conf/a.yaml",
                        "conf/b.yaml",
                        "conf/sub/c.yaml",
                        "confx.yaml",
                    ],
                ),
                ("nothing below the prefix", "none/", &[]),
            ];
            for (name, prefix, want) in listings {
                let listed = keys(source.list(prefix).await);
                assert_eq!(listed, Ok(owned(want)), "list, {name}, pages of {page}");
            }
            let heads: [(&str, &str, &[&str]); 3] = [
                ("an object", "conf/a.yaml", &["conf/a.yaml"]),
                ("only the start of a key", "conf/a", &[]),
                ("a missing object", "conf/none.yaml", &[]),
            ];
            for (name, key, want) in heads {
                assert_eq!(
                    keys(source.head(key).await.0),
                    Ok(owned(want)),
                    "head, {name}"
                );
            }
            for (key, body) in SOURCE_OBJECTS {
                let read = source.read(key).await.expect(key);
                assert_eq!(
                    (read.key.as_str(), read.body.as_slice()),
                    (key, body.as_bytes())
                );
                let listed = source.head(key).await.0.expect("head");
                assert_eq!(
                    listed
                        .iter()
                        .map(|o| (&o.version, o.size))
                        .collect::<Vec<_>>(),
                    [(&read.version, u64::try_from(body.len()).ok())],
                    "stamp and size of {key}"
                );
            }
            assert_eq!(
                source.read("conf/none.yaml").await.map(|o| o.key),
                Err(SourceError::NotFound)
            );
            let (mut found, mut token) = (Vec::new(), None::<String>);
            loop {
                let answered = source
                    .list_folder("conf/", token.as_deref())
                    .await
                    .expect("list_folder");
                found.extend(answered.entries.into_iter().map(|o| o.key));
                token = answered.next;
                if token.is_none() {
                    break;
                }
            }
            assert_eq!(found, ["conf/a.yaml", "conf/b.yaml"], "list_folder");
        });
        drop(source);
    }
    admin.settled();
}

/// Keys that XML or a query string escape come back as they were written. A control character is left out: S3 sends it
/// as a reference, which no XML reader takes, and gopherstack sends `U+FFFD` in its place.
#[test]
fn a_key_with_odd_characters_is_listed_and_read() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "odd");
    let cases = [
        ("a space", "odd/a b.yaml"),
        ("a plus", "odd/a+b.yaml"),
        ("a percent", "odd/100%.yaml"),
        ("markup", "odd/<&>.yaml"),
        ("not ascii", "odd/é€.yaml"),
        ("a line break", "odd/a\nb.yaml"),
        ("query marks", "odd/a?b=c#d.yaml"),
    ];
    for (_, key) in cases {
        admin.put(key, b"x");
    }
    let source = admin.source("");
    admin.world.rt.block_on(async {
        let listed = keys(source.list("odd/").await).expect("list");
        for (name, key) in cases {
            assert!(listed.iter().any(|k| k == key), "{name}: {listed:?}");
            let read = source.read(key).await.map(|o| o.body);
            assert_eq!(read, Ok(b"x".to_vec()), "{name}");
        }
        assert_eq!(listed.len(), cases.len(), "{listed:?}");
    });
    drop(source);
    admin.settled();
}

#[test]
fn first_load_unchanged_poll_and_one_changed_file() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "poll");
    admin.seed(5);
    let mut rig = Rig::new(&admin, 2, "");
    let report = rig.pass();
    assert_eq!((report.sets, report.flags, report.failures), (5, 5, 0));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    // 5 set files and 5 flag files read once; pages of 2
    assert_eq!(rig.stats.gets(), 10);
    assert!(rig.stats.lists() >= 3, "pagination: {}", rig.stats.lists());
    let before: Vec<_> = (0..5).map(|i| rig.served(i).expect("served")).collect();
    let gets = rig.stats.gets();
    let parsed = rig.loader.stats().queries_parsed;
    rig.pass();
    assert_eq!(
        rig.stats.gets(),
        gets,
        "an unchanged poll downloads nothing"
    );
    assert_eq!(rig.loader.stats().queries_parsed, parsed);
    admin.put("flags/f3.yaml", &flags(99));
    rig.pass();
    assert_eq!(
        rig.stats.gets(),
        gets + 1,
        "only the changed object is read"
    );
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    for (i, before) in before.iter().enumerate() {
        assert_eq!(Some(before) != rig.served(i).as_ref(), i == 3, "set {i}");
    }
    drop(rig);
    admin.settled();
}

#[test]
fn a_deleted_set_file_withdraws_the_set_and_a_new_one_appears() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "gone");
    admin.seed(2);
    let mut rig = Rig::new(&admin, 2, "");
    rig.pass();
    assert!(rig.served(1).is_some());
    admin.delete("sets/s1.yaml");
    rig.pass();
    assert!(rig.served(1).is_none(), "withdrawn: its key is unknown");
    assert!(rig.served(0).is_some());
    admin.put("flags/f9.yaml", &flags(9));
    admin.put("sets/s9.yaml", &set_file(9, "flags/f9.yaml"));
    rig.pass();
    assert!(rig.served(9).is_some());
    drop(rig);
    admin.settled();
}

/// Broken and empty content keeps the last good state (`polling/load.go`).
#[test]
fn broken_and_empty_objects_keep_the_last_good_state() {
    let Some(address) = emulator() else { return };
    let cases: [(&str, &[u8], Option<usize>); 2] = [
        ("broken yaml", b"f: [not a flag", None),
        ("a zero byte object", b"", Some(0)),
    ];
    for (name, content, failures) in cases {
        let admin = Admin::new(&address, "broken");
        admin.seed(1);
        let mut rig = Rig::new(&admin, 2, "");
        rig.pass();
        assert_eq!(rig.variation(0), Some(0), "{name}");
        admin.put("flags/f0.yaml", content);
        let report = rig.pass();
        if let Some(failures) = failures {
            assert_eq!(report.failures, failures, "{name}");
        }
        assert_eq!(rig.variation(0), Some(0), "{name}: last good flags");
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("serving"),
            "{name}"
        );
        admin.put("flags/f0.yaml", &flags(7));
        rig.pass();
        assert_eq!(rig.variation(0), Some(7), "{name}: repaired");
        drop(rig);
        admin.settled();
    }
}

#[test]
fn an_oversized_object_is_refused_and_the_last_good_state_kept() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "big");
    admin.seed(1);
    let mut rig = Rig::new(&admin, 2, "");
    rig.pass();
    let mut big = flags(1);
    big.extend(vec![b'#'; 17 * 1024 * 1024]);
    admin.put("flags/f0.yaml", &big);
    let gets = rig.stats.gets();
    let report = rig.pass();
    assert_eq!(report.failures, 1);
    assert_eq!(
        rig.stats.gets(),
        gets,
        "the listing says it is over the limit"
    );
    assert_eq!(rig.variation(0), Some(0));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    // the source itself refuses the read with a bounded body
    let source = admin.source("");
    let read = admin.world.rt.block_on(source.read("flags/f0.yaml"));
    assert_eq!(read.map(|o| o.key), Err(SourceError::TooLarge));
    drop((source, rig));
    admin.settled();
}

#[test]
fn an_unreachable_endpoint_is_not_ready_until_it_answers() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "late");
    let mut dead = Rig::at(&admin, "http://127.0.0.1:9", 2, "");
    dead.pass();
    assert_eq!(
        dead.status.readiness(),
        Readiness::NotReady("flag-source-unread")
    );
    let mut live = Rig::new(&admin, 2, "");
    live.pass();
    assert_eq!(live.status.readiness(), Readiness::Ready("empty"));
    drop((dead, live));
    admin.settled();
}

#[test]
fn the_request_limit_allows_its_rate_under_an_injected_clock() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "limit");
    admin.seed(1);
    let (now, clock) = stepped();
    let limit = Arc::new(Limit::new(3, clock));
    let source = admin.source("").with_limit(Arc::clone(&limit));
    let stats = source.stats();
    let list = |times: u32| {
        for _ in 0..times {
            drop(admin.world.rt.block_on(source.list("sets/")));
        }
    };
    list(8);
    assert_eq!((stats.requests(), limit.refused()), (3, 5));
    // half a second later: 1.5 tokens, one more request
    *now.lock().expect("clock") = Duration::from_millis(500);
    list(4);
    assert_eq!(stats.requests(), 4);
    // the bucket is full again, never above the burst
    *now.lock().expect("clock") = Duration::from_secs(3);
    list(8);
    assert_eq!(stats.requests(), 7);
    drop((source, stats));
    admin.settled();
}

#[test]
fn a_transient_failure_is_retried_once_and_the_pass_succeeds() {
    let Some(address) = emulator() else { return };
    let cases = [
        ("the standard mode", ""),
        ("adaptive", "    client: {retryMode: adaptive}\n"),
    ];
    for (name, extra) in cases {
        let admin = Admin::new(&address, "retry");
        admin.seed(2);
        let failed = Arc::new(AtomicBool::new(false));
        let proxy = flaky_proxy(&address, Arc::clone(&failed));
        let mut rig = Rig::at(&admin, &proxy, 2, extra);
        let report = rig.pass();
        assert!(failed.load(Ordering::Acquire), "{name}");
        assert_eq!(
            (report.sets, report.flags, report.failures),
            (2, 2, 0),
            "{name}"
        );
        assert_eq!(rig.stats.retries(), 1, "{name}");
        drop(rig);
        admin.settled();
    }
}

#[test]
fn a_listing_that_the_limit_stops_resumes_after_its_last_page() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "pages");
    admin.seed(5);
    let (now, clock) = stepped();
    let limit = Arc::new(Limit::new(2, clock));
    let source = admin
        .source("")
        .with_page_size(2)
        .with_limit(Arc::clone(&limit));
    let stats = source.stats();
    admin.world.rt.block_on(async {
        let first = source.list("sets/").await;
        assert_eq!(first.map(|f| f.len()), Err(SourceError::Throttled));
        assert_eq!((stats.lists(), limit.refused()), (2, 1));
        *now.lock().expect("clock") = Duration::from_secs(1);
        let all = source.list("sets/").await.expect("all");
        assert_eq!(all.len(), 5, "the pages of both listings, once each");
        assert_eq!(stats.lists(), 3, "resumed after the last good page");
        assert!(source.read("sets/s0.yaml").await.is_ok());
        let refused = source.read("sets/s1.yaml").await;
        assert_eq!(refused.map(|o| o.key), Err(SourceError::Throttled));
        assert_eq!(limit.refused(), 2);
    });
    drop((source, stats));
    admin.settled();
}

/// Denied from the start, then accepted; nothing of the credentials reaches the log.
#[test]
fn denied_credentials_are_not_ready_until_they_are_accepted() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "denied");
    admin.seed(2);
    let deny = Arc::new(AtomicBool::new(true));
    let proxy = denying_proxy(&address, Arc::clone(&deny));
    let mut rig = Rig::at(&admin, &proxy, 2, "");
    for _ in 0..3 {
        let report = rig.pass();
        assert_eq!((report.sets, report.flags), (0, 0));
        assert!(report.failures >= 1, "the denied listing is a failure");
        assert_eq!(
            rig.status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
        assert!(rig.served(0).is_none());
    }
    let text = rig.log.text();
    assert!(!text.is_empty(), "the failure is told");
    let secret = emulator_support::secret();
    for part in [&secret[..], &secret[..8], &secret[8..], &secret[4..12]] {
        assert!(!text.contains(part), "credential fragment in: {text}");
    }
    deny.store(false, Ordering::Release);
    let report = rig.pass();
    assert_eq!((report.sets, report.flags, report.failures), (2, 2, 0));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    assert!(rig.served(1).is_some());
    drop(rig);
    admin.settled();
}

/// `TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion`, `TestConsumer_Handle_FailedFileOfASet`.
#[test]
fn key_forms_and_a_deleted_flag_file() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "forms");
    let flag = |name: &str, value: i64| {
        format!(
            "{name}:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n"
        )
        .into_bytes()
    };
    let set = format!(
        "name: s0\napiKeys: [{TENANT_KEY}-0]\nflags:\n  - key: one/a.yaml\n  - key: one/b.yaml\n  - prefix: dir/\n"
    );
    admin.put("sets/s0.yaml", set.as_bytes());
    admin.put("one/a.yaml", &flag("fa", 1));
    admin.put("one/b.yaml", &flag("fb", 1));
    admin.put("dir/c.yaml", &flag("fc", 1));
    admin.put("dir/d.yaml", &flag("fd", 1));
    admin.put("dir/ignored.txt", b"not yaml");
    let mut rig = Rig::sources(&admin, &admin.endpoint(), 2, "", "sets/s0.yaml");
    rig.pass();
    assert_eq!(rig.names(0), ["fa", "fb", "fc", "fd"]);
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    admin.delete("dir/d.yaml");
    rig.pass();
    assert_eq!(rig.names(0), ["fa", "fb", "fc"]);
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    admin.delete("one/b.yaml");
    admin.put("dir/c.yaml", &flag("fc2", 2));
    rig.pass();
    assert_eq!(rig.names(0), ["fa", "fb", "fc2"], "old b stays");
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    admin.put("one/b.yaml", &flag("fb", 3));
    rig.pass();
    assert_eq!(rig.names(0), ["fa", "fb", "fc2"]);
    drop(rig);
    admin.settled();
}

/// `TestConsumer_Run_UnreadSources`, `TestReadiness`.
#[test]
fn readiness_after_a_first_read_that_failed() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "first");
    admin.put("sets/only.yaml", b"not: [a set");
    let mut rig = Rig::new(&admin, 2, "");
    rig.pass();
    assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
    admin.put("sets/s1.yaml", &set_file(1, "flags/f1.yaml"));
    admin.put("flags/f1.yaml", &flags(1));
    rig.pass();
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    assert!(rig.served(1).is_some());
    drop(rig);
    admin.settled();
}

#[test]
fn a_round_under_the_request_limit_ends_in_thirteen_passes() {
    let Some(address) = emulator() else { return };
    let admin = Admin::new(&address, "round");
    admin.put("f.yaml", &flags(1));
    for i in 0..60 {
        let body = format!("name: r{i:02}\napiKeys: [set-{i:02}]\nflags:\n  - key: f.yaml\n");
        admin.put(&format!("round/r{i:02}.yaml"), body.as_bytes());
    }
    let (now, clock) = stepped();
    let source = admin.source("").with_limit(Arc::new(Limit::new(5, clock)));
    let stats = source.stats();
    let shared: Arc<dyn Source> = Arc::new(source);
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "store".to_owned(),
            prefix: Some("round/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let mut loader = Loader::new(
        &admin.world.rt.handle(),
        config,
        BTreeMap::from([("store".to_owned(), shared)]),
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    );
    let mut made = Vec::new();
    loop {
        let before = stats.requests();
        let report = admin.world.rt.block_on(loader.pass());
        made.push(stats.requests().saturating_sub(before));
        if report.sets == 60 || made.len() > 20 {
            break;
        }
        let mut at = now.lock().expect("clock");
        *at = at.saturating_add(Duration::from_secs(1));
    }
    assert_eq!(made, [5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 3]);
    drop((loader, stats));
    admin.settled();
}
