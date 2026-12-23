//! `lru.shards` and `lru.maxEntries` come from a document: a huge value must not make the relay allocate by it.
//! semaphore has no bound and allocates `min(shards, maxEntries)` locks at once, so it dies the same way.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod seg_support;
mod support;

use seg_support::segments_file;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use support::run;

use seg_support::ManualTicker;
use sr_config::{Bootstrap, LruSettings, SegmentsDocument};
use sr_core::poll::TimerWaiter;
use sr_core::segments::{CallBound, Command, ConnStates, Reply, SegmentSetup, Store, StoreError};
use sr_core::source::BoxFuture;
use sr_core::trace::Trace;
use sr_rules::SegmentLookup;
use sr_rules::SegmentState::Member;

/// Every id is in every set.
struct All;

impl Store for All {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { ids, .. } => Reply::Flags(vec![true; ids.len()]),
                        Command::Exists { .. } => Reply::Exists(true),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

/// The `segments.lru` block as the bootstrap file gives it.
fn bootstrap_lru(entries: i64, shards: i64) -> LruSettings {
    let yaml = format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: .}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nsegments: {{lru: {{maxEntries: {entries}, shards: {shards}}}}}\n"
    );
    let read = Bootstrap::from_yaml(&yaml).unwrap();
    read.segments.and_then(|segments| segments.lru).unwrap()
}

const HUGE: i64 = 1_000_000_000_000_000;

#[test]
fn a_huge_cache_setting_is_not_allocated_up_front() {
    run(|_rt| async move {
        struct Case {
            name: &'static str,
            document: Option<(i64, i64)>,
            bootstrap: Option<(i64, i64)>,
        }
        let cases = [
            Case {
                name: "shards in the document",
                document: Some((10_000, HUGE)),
                bootstrap: None,
            },
            Case {
                name: "maxEntries in the document",
                document: Some((HUGE, 16)),
                bootstrap: None,
            },
            Case {
                name: "both in the document",
                document: Some((HUGE, HUGE)),
                bootstrap: None,
            },
            Case {
                name: "shards in the bootstrap key",
                document: None,
                bootstrap: Some((10_000, HUGE)),
            },
            Case {
                name: "maxEntries in the bootstrap key",
                document: None,
                bootstrap: Some((HUGE, 16)),
            },
            Case {
                name: "both in the bootstrap key",
                document: None,
                bootstrap: Some((HUGE, HUGE)),
            },
        ];
        for case in cases {
            let lru = case.document.map_or_else(String::new, |(entries, shards)| {
                format!(", lru: {{maxEntries: {entries}, shards: {shards}}}")
            });
            let yaml = format!(
                "segments:\n  - {{name: big, connection: c, mode: lookup{lru}}}\n  - {{name: other, connection: c, mode: lookup}}\n"
            );
            let definitions = SegmentsDocument::from_yaml(&segments_file(&yaml))
                .map_or_else(|_| Vec::new(), |document| document.segments);
            let store: Arc<dyn Store> = Arc::new(All);
            let setup = SegmentSetup {
                stores: BTreeMap::from([("c".to_owned(), store)]),
                prefixes: BTreeMap::new(),
                clock: Arc::new(ManualTicker::default()),
                lru: case
                    .bootstrap
                    .map(|(entries, shards)| bootstrap_lru(entries, shards)),
                max_id: 0,
                states: ConnStates::default(),
                call: CallBound::new(
                    None,
                    Arc::new(TimerWaiter::new(Arc::new(sr_rt::ManualTimer::new()))),
                ),
            };
            let segments = setup.build(&definitions);
            let got = segments
                .prefetch_traced(&[("big", "u"), ("other", "u")], &Trace::off())
                .await;
            let id = seg_support::text("u");
            assert_eq!(
                [got.state("big", Some(&id)), got.state("other", Some(&id))],
                [Member, Member],
                "{}",
                case.name
            );
        }
    });
}
