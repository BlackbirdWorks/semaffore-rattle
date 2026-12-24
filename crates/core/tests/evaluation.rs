//! What an evaluation tells about its segment lookups: the status of the answer and the attributes of its span
//! (semaphore `queryContext.lookup` and `describeStore`).

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod seg_support;
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use seg_support::{ManualTicker, MemoryStore};
use sr_config::{Flags, Layout, MissingKey, SegmentOnError};
use sr_core::evaluation::{evaluate_many_in, evaluate_one_in};
use sr_core::segments::{default_key, LookupSpec, Normalize, Segments};
use sr_core::state::{FlagSetState, SegmentsHandle, Snapshot};
use sr_core::trace::{Attr, Child, Parent, Span, SpanEnd, SpanKind, Trace};
use sr_eval::{Clock, Context, Queries};
use sr_rules::SegmentStatus;
use sr_time::Timestamp;
use support::run;

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

type Seen = Arc<Mutex<Vec<String>>>;

/// A span that keeps the attributes of the segment lookups.
struct Recorded(Seen);

impl Span for Recorded {
    fn finish(&mut self, _end: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        if let Some(name) = key.strip_prefix("semaphore.segment.") {
            let value = match value {
                Attr::Int(value) => value.to_string(),
                Attr::Str(value) => value,
                other => format!("{other:?}"),
            };
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!("{name}={value}"));
        }
    }

    fn fail(&mut self, _description: &str) {}

    fn ok(&mut self) {}
}

struct Under(Seen);

impl Parent for Under {
    fn child(&self, _name: &str, _kind: SpanKind) -> Box<dyn Span> {
        Box::new(Recorded(Arc::clone(&self.0)))
    }
}

fn span() -> (Child, Seen) {
    let seen = Seen::default();
    let trace = Trace::on(Arc::new(Under(Arc::clone(&seen))));
    (trace.child("flagEvaluation", SpanKind::Internal), seen)
}

const FLAGS: &str = r#"
asks:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment("s")', variation: on}
  defaultRule: {variation: off}
plain:
  variations: {on: true, off: false}
  defaultRule: {variation: off}
"#;

/// The flag set, over `segments` when it has a segments document.
fn flag_set(segments: Option<Segments>) -> FlagSetState {
    let flags = Flags::from_yaml(FLAGS).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .filter(|(_, terms)| !terms.is_empty())
        .collect();
    let set = FlagSetState::new(
        "a".to_owned(),
        Vec::new(),
        (flags.into_iter().collect(), queries),
        "1".to_owned(),
        Arc::default(),
    );
    set.with_segments(
        Arc::new(terms),
        segments.map(|segments| SegmentsHandle(Arc::new(segments))),
    )
}

/// The segment `s` looked up in a store where `alice` is a member.
fn looked_up(store: &Arc<MemoryStore>) -> Segments {
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0, seg_support::bound());
    segments.add_store("v", Arc::<MemoryStore>::clone(store));
    let key = default_key("", "s", Layout::Set);
    store.put_set(&key, &["alice"]);
    segments.add_lookup(
        "s",
        LookupSpec {
            connection: "v".to_owned(),
            layout: Layout::Set,
            key,
            missing: MissingKey::NotMember,
            on_error: SegmentOnError::NotMember,
            normalize: Normalize::None,
            ttl: Duration::from_secs(30),
            negative_ttl: Duration::from_secs(5),
            max_entries: 10,
            shards: 1,
            hold: false,
            meta_key: None,
            version_key: None,
            interval: sr_core::segments::DEFAULT_VERSION_INTERVAL,
        },
    );
    segments
}

fn context(key: &str) -> Context {
    Context {
        key: key.into(),
        ..Context::default()
    }
}

fn lines(seen: &Seen) -> Vec<String> {
    seen.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

#[test]
fn a_rule_over_a_flag_set_without_segments_matches_nobody_and_says_not_configured() {
    struct Case {
        name: &'static str,
        flag: &'static str,
        key: &'static str,
        want: SegmentStatus,
    }
    let cases = [
        Case {
            name: "a subject that could be a member",
            flag: "asks",
            key: "alice",
            want: SegmentStatus::NotConfigured,
        },
        Case {
            name: "no subject",
            flag: "asks",
            key: "",
            want: SegmentStatus::None,
        },
        Case {
            name: "a flag that asks nothing",
            flag: "plain",
            key: "alice",
            want: SegmentStatus::None,
        },
    ];
    run(|_| async move {
        let set = flag_set(None);
        for case in cases {
            let (mut span, seen) = span();
            let got = evaluate_one_in(&set, case.flag, &context(case.key), &Fixed, &mut span)
                .await
                .unwrap();
            assert_eq!(got.variation, "off", "{}", case.name);
            assert_eq!(got.segment_status, case.want, "{}", case.name);
            assert!(lines(&seen).is_empty(), "{}: no store", case.name);
        }
    });
}

#[test]
fn the_span_says_whether_the_store_was_asked() {
    struct Case {
        name: &'static str,
        /// Evaluate the whole flag set instead of the one flag.
        bulk: bool,
        down: bool,
        key: &'static str,
        want: &'static [&'static str],
    }
    let case = |name, bulk, down, key, want| Case {
        name,
        bulk,
        down,
        key,
        want,
    };
    let cases = [
        case(
            "asked of the store",
            false,
            false,
            "alice",
            &[
                "cache_hits=0",
                "store_lookups=1",
                "coalesced=0",
                "store_calls=1",
            ][..],
        ),
        case(
            "answered from the cache",
            false,
            false,
            "alice",
            &[
                "cache_hits=1",
                "store_lookups=0",
                "coalesced=0",
                "store_calls=0",
            ],
        ),
        case(
            "a bulk over the whole set",
            true,
            false,
            "bob",
            &[
                "cache_hits=0",
                "store_lookups=1",
                "coalesced=0",
                "store_calls=1",
            ],
        ),
        case(
            "a store that is down",
            false,
            true,
            "carol",
            &[
                "cache_hits=0",
                "store_lookups=1",
                "coalesced=0",
                "store_calls=1",
                "error_class=other",
            ],
        ),
    ];
    run(|_| async move {
        let store = Arc::new(MemoryStore::new());
        let set = flag_set(Some(looked_up(&store)));
        for case in cases {
            store.set_down(case.down);
            let (mut span, seen) = span();
            let ctx = context(case.key);
            if case.bulk {
                let wanted = BTreeSet::new();
                let got = evaluate_many_in(&set, &wanted, &ctx, &Fixed, &mut span).await;
                assert_eq!(got.len(), 2, "{}", case.name);
            } else {
                let got = evaluate_one_in(&set, "asks", &ctx, &Fixed, &mut span).await;
                assert!(got.is_some(), "{}", case.name);
            }
            assert_eq!(lines(&seen), case.want, "{}", case.name);
        }
    });
}

#[test]
fn the_public_flag_set_asks_the_segments_of_the_set_a_flag_came_from() {
    run(|_| async move {
        let store = Arc::new(MemoryStore::new());
        let with = flag_set(Some(looked_up(&store)));
        let flags =
            Flags::from_yaml("other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")
                .unwrap()
                .0;
        let queries = Queries::for_flags(flags.values());
        let without = FlagSetState::new(
            "b".to_owned(),
            Vec::new(),
            (flags.into_iter().collect(), queries),
            "1".to_owned(),
            Arc::default(),
        );
        let public = Snapshot::new(vec![with, without]).public().unwrap();
        let (mut span, seen) = span();
        let wanted = BTreeSet::new();
        let got = evaluate_many_in(&public, &wanted, &context("alice"), &Fixed, &mut span).await;
        let got: Vec<(&str, &str)> = got
            .iter()
            .map(|(key, outcome)| (*key, outcome.variation.as_ref()))
            .collect();
        assert_eq!(got, [("asks", "on"), ("other", "a"), ("plain", "off")]);
        assert!(lines(&seen).contains(&"store_calls=1".to_owned()));
    });
}
