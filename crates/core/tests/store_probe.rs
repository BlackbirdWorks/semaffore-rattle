//! The start check of a store: what the watcher is told.
//!
//! TODO: the rows that need the watcher and holder loops of `poll` and the published state are not ported yet.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod seg_support;
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use seg_support::{ManualTicker, MemoryStore};
use sr_config::SegmentsDocument;
use sr_core::segments::{ConnStates, InitError, SegmentSetup, Segments, Store};
use support::run;

const LOOKUP: &str = "segments:\n  - {name: beta, connection: a, mode: lookup}\n";

fn segments(yaml: &str, store: &Arc<MemoryStore>) -> Segments {
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: seg_support::bound(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    };
    setup.build(&SegmentsDocument::from_yaml(yaml).unwrap().segments)
}

#[test]
fn a_failed_check_is_returned_once_until_it_changes_and_nothing_is_asked_after_a_pass() {
    run(|_rt| async move {
        struct Case {
            name: &'static str,
            answer: Option<Result<(), InitError>>,
            want: Option<InitError>,
            asked: usize,
        }
        const SMISMEMBER: InitError = InitError::Command("SMISMEMBER");
        let case = |name, answer, want, asked| Case {
            name,
            answer,
            want,
            asked,
        };
        let cases = [
            case(
                "not connected: told",
                None,
                Some(InitError::NotConnected),
                1,
            ),
            case("not connected again: quiet", None, None, 2),
            case("refused: told", Some(Err(SMISMEMBER)), Some(SMISMEMBER), 3),
            case("the same again: quiet", Some(Err(SMISMEMBER)), None, 4),
            case(
                "another failure: told",
                Some(Err(InitError::Transaction("refused"))),
                Some(InitError::Transaction("refused")),
                5,
            ),
            case("passed", Some(Ok(())), None, 6),
            case(
                "after a pass nothing is asked",
                Some(Err(SMISMEMBER)),
                None,
                6,
            ),
        ];
        let store = Arc::new(MemoryStore::new());
        store.script_init(cases.iter().map(|case| case.answer));
        let segments = segments(LOOKUP, &store);
        assert!(
            !segments.needs_probe("other"),
            "a connection nothing here uses"
        );
        for case in cases {
            assert_eq!(
                segments.probe_store("a").await.first().copied(),
                case.want,
                "{}",
                case.name
            );
            assert_eq!(store.init_plans().len(), case.asked, "{}", case.name);
        }
    });
}
