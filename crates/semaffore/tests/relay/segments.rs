//! OFREP rows with segment rules: files for flags and segments, an in-memory store, one prefetch per request.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use sr_config::Layout;
use sr_core::poll::TimerWaiter;
use sr_core::segments::{default_key, CallBound, ConnStates, SegmentSetup, Store, Ticker};
use sr_json::Value;
use sr_log::{Format, Level, Logger};
use sr_rt::{Handle, ManualTimer};

use crate::common::run;
use crate::rig::{prepare, Prepared, Rig};
use crate::seg_store::MemoryStore;

const SET: &str = "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n";
const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: mem, mode: lookup}\n  - {name: staff, members: [carol]}\n";
const FLAGS: &str = "
gated:
  variations: {a: A, b: B}
  targeting:
    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}
  defaultRule: {name: default, variation: b}
second:
  variations: {a: A, b: B}
  targeting:
    - {name: in-beta, query: 'org in segment(\"beta\")', variation: a}
  defaultRule: {name: default, variation: b}
staff-only:
  variations: {a: A, b: B}
  targeting:
    - {name: staff, query: 'userId in segment(\"staff\")', variation: a}
  defaultRule: {name: default, variation: b}
";

/// A clock of the segment caches that never moves.
struct Still;

impl Ticker for Still {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// The rig over `flags` and `segments` with `stores`; no pass has run.
async fn prepared(
    handle: &Handle,
    (flags, segments): (&str, &str),
    stores: BTreeMap<String, Arc<dyn Store>>,
) -> Prepared {
    let files = [
        ("flagsets/s.yaml", SET.to_owned()),
        ("flags.yaml", flags.to_owned()),
        ("segs.yaml", segments.to_owned()),
    ];
    let mut prepared = prepare(handle, &files, "").await;
    let log = Logger::new(Format::Text, Level::Info, Arc::new(prepared.sink.clone()));
    prepared.loader = prepared.loader.with_segments(SegmentSetup {
        call: CallBound::new(
            None,
            Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
        ),
        states: ConnStates::logged(log),
        stores,
        prefixes: BTreeMap::default(),
        clock: Arc::new(Still),
        lru: None,
        max_id: 0,
    });
    prepared
}

fn stores(store: &Arc<MemoryStore>) -> BTreeMap<String, Arc<dyn Store>> {
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    BTreeMap::from([("mem".to_owned(), shared)])
}

async fn rig(handle: &Handle, store: &Arc<MemoryStore>) -> Rig {
    let mut prepared = prepared(handle, (FLAGS, SEGMENTS), stores(store)).await;
    prepared.loader.pass().await;
    prepared.serve(handle)
}

fn post(rig: &Rig, path: &str, context: &str) -> Value {
    let body = format!("{{\"context\":{context}}}");
    let answer = rig.send("POST", path, "Content-Type: application/json\r\n", &body);
    sr_json::parse(answer.body.as_bytes()).unwrap()
}

fn text<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    value.get(name).and_then(Value::as_str)
}

#[test]
fn single_rows_member_non_member_static_and_store_error() {
    run(|handle| async move {
        struct Row {
            name: &'static str,
            flag: &'static str,
            user: &'static str,
            down: bool,
            want: (&'static str, Option<&'static str>, bool),
        }
        let row = |name, flag, user, down, want| Row {
            name,
            flag,
            user,
            down,
            want,
        };
        let rows = [
            row("member", "gated", "alice", false, ("a", None, false)),
            row("non member", "gated", "bob", false, ("b", None, false)),
            row(
                "static member",
                "staff-only",
                "carol",
                false,
                ("a", None, false),
            ),
            row(
                "static non member",
                "staff-only",
                "dave",
                false,
                ("b", None, false),
            ),
            row(
                "store down is not a member",
                "gated",
                "alice",
                true,
                ("b", Some("STORE_ERROR"), false),
            ),
        ];
        for row in rows {
            let store = Arc::new(MemoryStore::default());
            store.put_set(&default_key("", "beta", Layout::Set), &["alice"]);
            store.set_down(row.down);
            let rig = rig(&handle, &store).await;
            let got = post(
                &rig,
                &format!("/ofrep/v1/evaluate/flags/{}", row.flag),
                &format!("{{\"targetingKey\":\"t\",\"userId\":\"{}\"}}", row.user),
            );
            let metadata = got.get("metadata");
            let answered = (
                text(&got, "variant").unwrap_or_default(),
                metadata.and_then(|m| text(m, "semaphore_segmentStatus")),
                metadata.is_some_and(|m| m.get("semaphore_cacheable").is_some()),
            );
            assert_eq!(answered, row.want, "{}", row.name);
            rig.stop().await;
        }
    });
}

#[test]
fn bulk_prefetches_once_for_every_flag() {
    run(|handle| async move {
        let store = Arc::new(MemoryStore::default());
        store.put_set(&default_key("", "beta", Layout::Set), &["alice", "acme"]);
        let rig = rig(&handle, &store).await;
        let got = post(
            &rig,
            "/ofrep/v1/evaluate/flags",
            r#"{"targetingKey":"t","userId":"alice","org":"acme"}"#,
        );
        let variants: HashMap<&str, &str> = got
            .get("flags")
            .and_then(Value::as_array)
            .unwrap()
            .iter()
            .map(|f| (text(f, "key").unwrap(), text(f, "variant").unwrap()))
            .collect();
        assert_eq!(
            variants,
            HashMap::from([("gated", "a"), ("second", "a"), ("staff-only", "b")])
        );
        // two flags, two attributes of the same segment: one call to the store
        assert_eq!(store.calls(), 1);
        rig.stop().await;
    });
}

#[test]
fn undefined_segments_are_reported_once_and_the_rule_matches_nobody() {
    run(|handle| async move {
        let flags = FLAGS.replace("segment(\"staff\")", "segment(\"ghost\")");
        let store = Arc::new(MemoryStore::default());
        let mut prepared = prepared(&handle, (&flags, SEGMENTS), stores(&store)).await;
        prepared.loader.pass().await;
        prepared.loader.pass().await;
        let all = prepared.sink.text();
        let told: Vec<&str> = all
            .lines()
            .filter(|line| line.contains("segment that is not defined"))
            .collect();
        assert_eq!(told.len(), 1, "{all}");
        assert!(
            told[0].contains("flag_set=s flag=staff-only segment=ghost"),
            "{}",
            told[0]
        );
        let rig = prepared.serve(&handle);
        let got = post(
            &rig,
            "/ofrep/v1/evaluate/flags/staff-only",
            r#"{"targetingKey":"k","userId":"carol"}"#,
        );
        assert_eq!(text(&got, "variant"), Some("b"));
        rig.stop().await;
    });
}

/// A dynamic definition of a connection that is not there is told without the name of the segment.
#[test]
fn a_rejected_dynamic_definition_is_told_without_its_name() {
    run(|handle| async move {
        let segments = SEGMENTS.replace("connection: mem", "connection: nowhere");
        let mut prepared = prepared(&handle, (FLAGS, &segments), BTreeMap::default()).await;
        prepared.loader.pass().await;
        let all = prepared.sink.text();
        let lines: Vec<&str> = all
            .lines()
            .filter(|line| line.contains("dynamic segment definitions rejected"))
            .collect();
        assert_eq!(lines.len(), 1, "{all}");
        assert!(!lines[0].contains("beta"), "{}", lines[0]);
    });
}
