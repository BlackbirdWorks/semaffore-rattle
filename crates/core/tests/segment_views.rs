//! What the segments tell: their spans, their failure lines, `/info`, the probe plan and the texts of their errors.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod seg_support;
mod support;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use seg_support::{logged_states, text, ManualTicker, MemoryStore};
use sr_config::{Layout, MissingKey, SegmentsDocument};
use sr_core::poll::Class;
use sr_core::segments::{
    default_key, meta_key, normalize_id, segment_id, Bindings, Command, ConnStates, Due, HeldSets,
    InitError, MetaRead, Normalize, ProbePlan, ProbeSegment, Reply, SdkMeta, SegmentSetup,
    SegmentStates, Segments, SnapshotProbe, SnapshotState, Store, StoreError, TooLong,
    VersionSource, MAX_INIT_PROBES,
};
use sr_core::source::BoxFuture;
use sr_core::trace::{
    Attr, Component, Parent, ServerStart, SharedTracer, Span, SpanEnd, SpanKind, Trace, Tracer,
};
use support::run;

/// Every span as one line: its name, then each attribute and status as it was set.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<String>>>);

struct Recorded {
    into: Recorder,
    line: String,
}

impl Recorder {
    fn lines(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }

    fn open(&self, name: &str) -> Box<dyn Span> {
        Box::new(Recorded {
            into: self.clone(),
            line: name.to_owned(),
        })
    }
}

impl Parent for Recorder {
    fn child(&self, name: &str, _kind: SpanKind) -> Box<dyn Span> {
        self.open(name)
    }
}

impl Tracer for Recorder {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _path: &str) -> bool {
        false
    }

    fn server(&self, _start: &ServerStart<'_>) -> Box<dyn Span> {
        self.open("server")
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.open(&format!("{} {operation}", component.name()))
    }
}

impl Span for Recorded {
    fn finish(&mut self, end: SpanEnd) {
        if end.failed {
            self.line.push_str(" failed");
        }
    }

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(self.into.clone()))
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.line.push_str(&format!(" {key}={value:?}"));
    }

    fn fail(&mut self, description: &str) {
        self.line.push_str(&format!(" error={description}"));
    }

    fn ok(&mut self) {
        self.line.push_str(" ok");
    }
}

impl Drop for Recorded {
    fn drop(&mut self) {
        self.into.0.lock().unwrap().push(self.line.clone());
    }
}

const DOCUMENT: &str = "segments:
  - {name: looked, connection: v, mode: lookup, lru: {hold: false}}
  - {name: declared, connection: v, mode: lookup, version: {key: ver}}
  - {name: keyed, connection: v, mode: snapshot, version: {key: ver}}
  - {name: written, connection: v, mode: snapshot}
  - {name: gone, connection: v, mode: snapshot, missingKey: unknown}
";

fn setup(store: Arc<dyn Store>, states: ConnStates) -> SegmentSetup {
    SegmentSetup {
        states,
        call: seg_support::bound(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    }
}

fn filled() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    for name in ["looked", "declared", "keyed", "written"] {
        store.put_set(&default_key("", name, Layout::Set), &["alice"]);
    }
    store.put_version("ver", "1");
    store.put_meta(&meta_key("", "written"), MetaRead::Found(written()));
    store
}

fn written() -> SdkMeta {
    SdkMeta {
        version: Some(7),
        updated_at: None,
        members: Some(1),
        pending: false,
    }
}

fn segments(store: &Arc<MemoryStore>, states: ConnStates) -> Segments {
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    let setup = setup(shared, states);
    let file = Arc::new(SegmentsDocument::from_yaml(DOCUMENT).unwrap());
    setup
        .build(&file.segments)
        .checked_by_file(&setup, [&file, &file])
}

#[test]
fn info_and_bindings_tell_the_state_of_the_held_sets() {
    run(|_rt| async move {
        let store = filled();
        let segments = segments(&store, ConnStates::default());
        let held = |loaded, stale, missing, never_loaded, members| HeldSets {
            loaded,
            stale,
            missing,
            never_loaded,
            members,
        };
        let counted = |segments: &Segments| {
            let mut bindings = Bindings::default();
            bindings.add(segments);
            bindings.add(segments);
            (bindings.live(), bindings.snapshots().get("v").copied())
        };
        assert!(!segments.snapshots_ready());
        assert_eq!(counted(&segments), (1, Some(held(0, 0, 0, 3, 0))));
        assert_eq!(segments.follow_meta().await, 0);
        assert_eq!(segments.refresh().await, 0);
        assert!(segments.snapshots_ready());
        assert_eq!(counted(&segments), (1, Some(held(2, 0, 1, 0, 2))));
        let state = |name: &str, source| SnapshotState {
            name: name.to_owned(),
            source,
        };
        let sdk = |stale| VersionSource::Sdk {
            meta: written(),
            stale,
        };
        assert_eq!(
            segments.info(),
            SegmentStates {
                healthy: 5,
                store_error: 0,
                snapshots: vec![
                    state("gone", VersionSource::Unversioned),
                    state("keyed", VersionSource::Key),
                    state("written", sdk(false)),
                ],
            }
        );
        assert_eq!(segments.connections().count(), 5);
        assert_eq!(segments.meta_connections(), vec!["v".to_owned()]);
        assert_eq!(segments.counts(), (0, 5, 0));
        assert!(!segments.is_empty());
        assert_eq!(segments.rejected().count(), 0);

        store.set_down(true);
        store.put_meta(&meta_key("", "written"), MetaRead::Failed);
        assert_eq!(segments.watch_pass("v", Due::ALL).await, 5);
        assert_eq!(segments.health("v"), (true, 3, 3));
        assert_eq!(counted(&segments), (1, Some(held(0, 3, 0, 0, 2))));
    });
}

#[test]
fn a_pass_tells_each_failure_and_its_spans() {
    run(|_rt| async move {
        let store = filled();
        let (states, log) = logged_states();
        let segments = segments(&store, states);
        let recorder = Recorder::default();
        let tracer: SharedTracer = Arc::new(recorder.clone());
        assert_eq!(
            segments
                .watch_pass_traced("v", Due::ALL, Some(&tracer))
                .await,
            0
        );
        let connection = "semaphore.segment.connection=Str(\"v\")";
        assert_eq!(
            recorder.lines(),
            [
                format!("segments version check {connection}"),
                format!("segments snapshot refresh {connection}"),
            ]
        );
        assert_eq!(segments.refresh_held_traced(Some(&tracer)).await, 0);
        assert_eq!(
            recorder.lines(),
            [format!("segments hold refresh {connection}")]
        );

        store.set_down(true);
        assert!(
            segments
                .watch_pass_traced("v", Due::ALL, Some(&tracer))
                .await
                > 0
        );
        assert!(recorder
            .lines()
            .iter()
            .all(|line| line.ends_with(" failed")));
        let told = [
            "the version keys of lookup segments could not be read",
            "the metadata of the segment writer could not be read",
            "a segment could not be refreshed, it keeps the last good set",
        ];
        assert_eq!(told.map(|line| log.lines_with(line)), [1, 1, 3]);
        segments.watch_pass("v", Due::ALL).await;
        assert_eq!(
            told.map(|line| log.lines_with(line)),
            [2, 1, 3],
            "a version failure is told each time, the others once"
        );
        assert_eq!(segments.stats().meta_reads, 3);
    });
}

#[test]
fn the_lookups_of_an_evaluation_are_spans() {
    run(|_rt| async move {
        let store = filled();
        let segments = segments(&store, ConnStates::default());
        let recorder = Recorder::default();
        let trace = Trace::on(Arc::new(recorder.clone()));
        let answered = |result: &str| {
            format!(
                "segmentLookups{} semaphore.segment.connections=Strs([\"v\"]) semaphore.segment.lookups=Int(1) \
                 semaphore.segment.unanswered=Int(0) semaphore.segment.result=Str(\"{result}\")",
                if result == "failed" {
                    " error=segment lookups failed"
                } else {
                    ""
                }
            )
        };
        let operation = "MULTI SMISMEMBER EXEC";
        let size = operation.len() - 2 + default_key("", "looked", Layout::Set).len() + "bob".len();
        let client = format!(
            "{operation} db.system=Str(\"valkey\") db.operation=Str(\"{operation}\") db.stmt_size=Int({size})"
        );
        segments.prefetch_traced(&[("looked", "bob")], &trace).await;
        assert_eq!(
            recorder.lines(),
            [format!("{client} ok"), answered("answered")]
        );
        store.set_down(true);
        segments.prefetch_traced(&[("looked", "eve")], &trace).await;
        let lines = recorder.lines();
        assert!(
            lines
                .first()
                .is_some_and(|line| line.ends_with("error=the segment store is unavailable")),
            "{lines:?}"
        );
        assert!(
            lines
                .last()
                .is_some_and(|line| line.starts_with("segmentLookups error=segment lookups failed")),
            "{lines:?}"
        );
        segments.prefetch_traced(&[], &trace).await;
        assert_eq!(recorder.lines(), Vec::<String>::new());
    });
}

#[test]
fn the_watcher_is_due_after_its_spread_and_then_at_each_interval() {
    run(|_rt| async move {
        let store = filled();
        store.script_init([Some(Ok(()))]);
        let segments = segments(&store, ConnStates::default());
        let at = Duration::from_secs;
        let mut jitter = |spread: Duration| spread;
        let both = |snapshots, lookups| Due { snapshots, lookups };
        assert_eq!(
            segments.watch_due("v", at(0), &mut jitter),
            both(false, false)
        );
        assert!(segments.watch_probe("v", at(0)).is_empty());
        assert_eq!(segments.watch_due("v", at(1), &mut jitter), Due::ALL);
        assert_eq!(
            segments.watch_due("v", at(2), &mut jitter),
            both(true, false)
        );
        assert!(segments.needs_probe("v"));
        assert_eq!(segments.watch_probe("v", at(1)).len(), 1);
        assert!(
            segments.watch_probe("v", at(1)).is_empty(),
            "asked once a second"
        );
        assert!(segments.probe_store("v").await.is_empty());
        assert!(!segments.needs_probe("v"));
        assert!(!segments.awaiting_first_dial());
        segments.declare_uses();
        assert_eq!(store.declared_plans().len(), 1);
        assert_eq!(segments.held_wait(), Some(Duration::ZERO));
    });
}

/// A store that implements only what it has to.
struct Bare;

impl Store for Bare {
    fn round_trip<'a>(
        &'a self,
        _commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move { Ok(Some(key.to_owned())) })
    }
}

#[test]
fn a_store_that_implements_only_the_reads_takes_the_defaults() {
    run(|_rt| async move {
        let store = Bare;
        assert_eq!(
            (
                store.kind(),
                store.read_only(),
                store.reconnects(),
                store.take_meta_denial(),
                store.checks_after_start(),
                store.span_names(),
            ),
            ("custom", false, 0, false, false, None)
        );
        store.declare(&ProbePlan::default());
        assert_eq!(store.init(&ProbePlan::default()).await, Some(Ok(())));
        assert_eq!(store.size("k").await, Ok(None));
        let (versions, meta) = (vec!["a".to_owned()], vec!["b".to_owned()]);
        let read = store.watch(&versions, &meta).await.unwrap();
        assert_eq!(read.versions, [Ok(Some("a".to_owned()))]);
        assert_eq!(read.meta, [MetaRead::Absent]);
        assert_eq!(
            store.round_trip_traced(&[], &Trace::off()).await,
            Ok(Vec::new())
        );
    });
}

#[test]
fn the_probe_plan_reads_each_namespace_once_within_its_bound() {
    let segment = |name: &str, layout, key: &str, snapshot| ProbeSegment {
        name: name.to_owned(),
        layout,
        key: key.to_owned(),
        missing: MissingKey::Unknown,
        snapshot,
        version_key: snapshot.then(|| "ver".to_owned()),
        meta_key: None,
    };
    let plan = ProbePlan::of(&[
        segment("a", Layout::Set, "p:{a}", true),
        segment("b", Layout::Set, "p:{b}", true),
        segment("k", Layout::Keys, "m:", false),
    ]);
    assert_eq!(plan.sets, [("p:{a}".to_owned(), true)]);
    assert_eq!(plan.keys, ["m:init-probe".to_owned()]);
    assert_eq!(
        plan.snapshots,
        [
            SnapshotProbe::Scan("p:{a}".to_owned()),
            SnapshotProbe::Get("ver".to_owned()),
            SnapshotProbe::Scan("p:{b}".to_owned()),
        ]
    );
    let many: Vec<ProbeSegment> = (0..40)
        .map(|at| {
            segment(
                &format!("s{at:02}"),
                Layout::Set,
                &format!("n{at}:{{s}}"),
                true,
            )
        })
        .collect();
    let plan = ProbePlan::of(&many);
    assert_eq!(
        plan.sets.len() + plan.keys.len() + plan.snapshots.len(),
        MAX_INIT_PROBES
    );
    assert!(plan.has_lookup_commands());
}

#[test]
fn the_texts_are_those_of_semaffore() {
    let store = [
        (
            StoreError::Unavailable,
            "the segment store is unavailable",
            Class::Other,
        ),
        (
            StoreError::Unreached(Class::Dns),
            "the segment store is not connected",
            Class::Dns,
        ),
        (
            StoreError::Timeout,
            "the segment store did not answer in time",
            Class::Timeout,
        ),
        (
            StoreError::ReadOnly,
            "the segment store is read-only",
            Class::Other,
        ),
        (
            StoreError::Protocol,
            "the segment store sent a malformed reply",
            Class::Other,
        ),
        (
            StoreError::WrongType,
            "the segment store sent a malformed reply",
            Class::Other,
        ),
    ];
    for (error, want, class) in store {
        assert_eq!((error.to_string().as_str(), error.class()), (want, class));
    }
    let init = [
        (
            InitError::Command("SSCAN"),
            "the command SSCAN is not available: valkey segment: store returned an error",
        ),
        (
            InitError::Transaction("no MULTI"),
            "no MULTI: valkey segment: store returned an error",
        ),
        (
            InitError::NotConnected,
            "the segment store is not connected",
        ),
        (InitError::Unanswered, "valkey segment: store unavailable"),
    ];
    for (error, want) in init {
        assert_eq!(error.log_text("valkey"), want);
    }
    assert_eq!(TooLong.to_string(), "the id is longer than the limit");
    assert_eq!(normalize_id(Normalize::None, "abc", 2), Err(TooLong));
    assert_eq!(
        normalize_id(Normalize::TrimLower, " AB ", 2),
        Ok("ab".to_owned())
    );
    assert_eq!(normalize_id(Normalize::TrimLower, " ABC ", 2), Err(TooLong));
    assert_eq!(default_key("", "s", Layout::Keys), "semaphore:segment:s:");
    assert_eq!(meta_key("p:", "s"), "p:{s}:meta");
    let ids = [
        ("\"a\"", Some("a")),
        ("\"\"", None),
        ("7", Some("7")),
        ("-7", Some("-7")),
        ("18446744073709551615", Some("18446744073709551615")),
        ("3.0", Some("3")),
        ("3.5", None),
        ("true", None),
    ];
    for (json, want) in ids {
        let value = sr_json::parse(json.as_bytes()).unwrap();
        assert_eq!(segment_id(&value).as_deref(), want, "{json}");
    }
    assert_eq!(segment_id(&text("x")).as_deref(), Some("x"));
}

#[test]
fn static_and_rejected_definitions_answer_without_a_store() {
    run(|_rt| async move {
        let mut segments =
            Segments::new(Arc::new(ManualTicker::default()), 0, seg_support::bound());
        assert!(segments.is_empty());
        segments.add_static("vip", ["alice".to_owned()]);
        segments.add_rejected("lost", "nowhere");
        assert_eq!(segments.counts(), (1, 1, 1));
        assert_eq!(
            segments.rejected().collect::<Vec<_>>(),
            [("lost", "nowhere")]
        );
        assert!(segments.defines("vip") && segments.defines("lost") && !segments.defines("x"));
        let wanted = [
            ("vip", "alice"),
            ("vip", "bob"),
            ("lost", "alice"),
            ("x", "a"),
        ];
        let got = segments.prefetch(&wanted).await;
        let told = wanted.map(|(name, id)| {
            let answer = sr_rules::SegmentLookup::answer(&got, name, Some(&text(id)));
            (answer.state, answer.status)
        });
        use sr_rules::SegmentState::{Member, NotMember};
        use sr_rules::SegmentStatus::{Healthy, None as Unasked, NotConfigured};
        assert_eq!(
            told,
            [
                (Member, Healthy),
                (NotMember, Healthy),
                (NotMember, NotConfigured),
                (NotMember, Unasked),
            ]
        );
    });
}

#[test]
fn a_background_send_is_named_by_the_words_of_its_commands() {
    let names = sr_core::segments::SpanNames {
        system: "mine",
        members: "Query",
        exists: "GetItem",
        wrapper: None,
    };
    let recorder = Recorder::default();
    let trace = Trace::on(Arc::new(recorder.clone()));
    drop(sr_core::segments::sent_span(
        &trace,
        Some(names),
        &[vec!["GetItem", "key"], vec!["Query", "set"]],
    ));
    drop(sr_core::segments::client_span(
        &trace,
        Some(names),
        &[&Command::Exists {
            key: "k".to_owned(),
        }],
    ));
    assert_eq!(
        recorder.lines(),
        [
            "GetItem Query db.system=Str(\"mine\") db.operation=Str(\"GetItem Query\") db.stmt_size=Int(18)",
            "GetItem db.system=Str(\"mine\") db.operation=Str(\"GetItem\") db.stmt_size=Int(8)",
        ]
    );
}
