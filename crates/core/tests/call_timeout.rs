//! `segments.resolver.callTimeout` (semaphore `resolver.Options.CallTimeout`): one lookup call to a store ends at
//! the bound, and the segment then follows its `onError`.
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
use std::future::pending;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use support::run;

use seg_support::ManualTicker;
use sr_config::SegmentsDocument;
use sr_core::poll::{Class, Waiter};
use sr_core::segments::{
    CallBound, Command, ConnStates, MetaRead, Reply, SegmentSetup, Store, StoreError,
};
use sr_core::source::BoxFuture;
use sr_core::trace::Trace;
use sr_rules::SegmentLookup;
use sr_rules::SegmentState::{self, Member, NotMember};

/// A store that never answers.
struct Silent;

impl Store for Silent {
    fn round_trip<'a>(
        &'a self,
        _commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(pending())
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(pending())
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(pending())
    }

    fn metadata<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(pending())
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(pending())
    }
}

/// A timer whose every wait is over at once; it records the delays asked of it.
#[derive(Default)]
struct Over(Mutex<Vec<Duration>>);

impl Waiter for Over {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(delay);
        Box::pin(async {})
    }
}

#[test]
fn a_lookup_on_a_silent_store_ends_at_the_call_timeout_and_follows_on_error() {
    run(|_rt| async move {
        struct Case {
            name: &'static str,
            on_error: &'static str,
            configured: Option<Duration>,
            bound: Duration,
            want: SegmentState,
        }
        let case = |name, on_error, configured, seconds, want| Case {
            name,
            on_error,
            configured,
            bound: Duration::from_secs(seconds),
            want,
        };
        let cases = [
            case("default bound", "notMember", None, 2, NotMember),
            case(
                "configured bound",
                "member",
                Some(Duration::from_secs(7)),
                7,
                Member,
            ),
        ];
        for case in cases {
            let timer = Arc::new(Over::default());
            let store: Arc<dyn Store> = Arc::new(Silent);
            let setup = SegmentSetup {
                states: ConnStates::default(),
                call: CallBound::new(case.configured, Arc::<Over>::clone(&timer)),
                stores: BTreeMap::from([("a".to_owned(), store)]),
                prefixes: BTreeMap::new(),
                clock: Arc::new(ManualTicker::default()),
                lru: None,
                max_id: 0,
            };
            let yaml = format!(
                "segments:\n  - {{name: s, connection: a, mode: lookup, onError: {}, lru: {{hold: false}}}}\n",
                case.on_error
            );
            let segments = setup.build(
                &SegmentsDocument::from_yaml(&segments_file(&yaml))
                    .unwrap()
                    .segments,
            );
            let out = segments.prefetch_traced(&[("s", "u")], &Trace::off()).await;
            let state = out.state("s", Some(&seg_support::text("u")));
            assert_eq!(state, case.want, "{}", case.name);
            let tally = out.tally();
            assert_eq!(
                (tally.failed, tally.timed_out, tally.error_class),
                (true, true, Some(Class::Timeout)),
                "{}",
                case.name
            );
            assert_eq!(
                *timer.0.lock().unwrap_or_else(PoisonError::into_inner),
                // the drop is a backstop: a store that keeps the bound itself has answered by then
                [case.bound + Duration::from_millis(100)],
                "{}",
                case.name
            );
        }
    });
}

/// A store that answers each command with the next of its failures.
struct Failing([StoreError; 2]);

impl Store for Failing {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        let replies = self
            .0
            .iter()
            .take(commands.len())
            .cloned()
            .map(Err)
            .collect();
        Box::pin(async { Ok(replies) })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(pending())
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(pending())
    }

    fn metadata<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(pending())
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(pending())
    }
}

/// Go (`LookupError.Class` is the most severe class): a timeout of any command is the timeout of the call, whatever
/// failed before it.
#[test]
fn a_timeout_of_any_command_is_the_timeout_of_the_call() {
    run(|_rt| async move {
        for (name, failures) in [
            (
                "timeout first",
                [StoreError::Timeout, StoreError::Unavailable],
            ),
            (
                "timeout last",
                [StoreError::Unavailable, StoreError::Timeout],
            ),
        ] {
            let store: Arc<dyn Store> = Arc::new(Failing(failures));
            let setup = SegmentSetup {
                states: ConnStates::default(),
                call: seg_support::bound(),
                stores: BTreeMap::from([("a".to_owned(), store)]),
                prefixes: BTreeMap::new(),
                clock: Arc::new(ManualTicker::default()),
                lru: None,
                max_id: 0,
            };
            let yaml = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}}\n  - {name: t, connection: a, mode: lookup, lru: {hold: false}}\n";
            let segments = setup.build(
                &SegmentsDocument::from_yaml(&segments_file(yaml))
                    .unwrap()
                    .segments,
            );
            let tally = segments
                .prefetch_traced(&[("s", "u"), ("t", "u")], &Trace::off())
                .await
                .tally();
            assert_eq!(
                (tally.timed_out, tally.error_class),
                (true, Some(Class::Timeout)),
                "{name}"
            );
        }
    });
}
