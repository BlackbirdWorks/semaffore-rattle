//! What the author of a new adapter has to write: a source and a segment store made only from the public API of the
//! core, loaded and evaluated end to end. The adapter names no other crate's type and no store the relay already has.

#![allow(clippy::unwrap_used)]

mod support;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use sr_config::Layout;
use sr_core::evaluation::evaluate_one_in;
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::TimerWaiter;
use sr_core::segments::{
    default_key, CallBound, Command, ConnStates, Reply, SegmentSetup, Store, StoreError,
    SystemTicker,
};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{Registry, Status};
use sr_core::trace::Child;
use sr_eval::{Clock, Context};
use sr_json::Value;
use sr_rt::ManualTimer;
use sr_time::Timestamp;

/// A clock that stands still.
struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

struct MapSource(BTreeMap<&'static str, &'static str>);

fn info(key: &str, body: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new(body),
        size: u64::try_from(body.len()).ok(),
        modified: None,
    }
}

impl Source for MapSource {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok(self
                .0
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| info(key, body))
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.0.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(*body),
                body: body.as_bytes().to_vec(),
            })
        })
    }
}

#[derive(Default)]
struct MapStore {
    sets: BTreeMap<String, HashSet<String, RandomState>>,
    values: BTreeMap<String, String>,
}

impl Store for MapStore {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { key, ids } => {
                            let set = self.sets.get(key);
                            Reply::Flags(
                                ids.iter()
                                    .map(|id| set.is_some_and(|set| set.contains(id)))
                                    .collect(),
                            )
                        }
                        Command::Exists { key } => Reply::Exists(
                            self.sets.contains_key(key) || self.values.contains_key(key),
                        ),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async move { Ok(self.sets.get(key).cloned()) })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move { Ok(self.values.get(key).cloned()) })
    }
}

fn set_of(members: &[&str]) -> HashSet<String, RandomState> {
    members.iter().map(|id| (*id).to_owned()).collect()
}

#[test]
fn a_new_source_and_store_load_and_evaluate() {
    support::run(|handle| async move {
        let source = MapSource(BTreeMap::from([
            (
                "sets/s.yaml",
                "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segments.yaml\n",
            ),
            (
                "flags.yaml",
                "f:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in, query: '{\"inSegment\":[{\"var\":\"userId\"},\"beta\"]}', variation: a}\n  defaultRule: {name: default, variation: b}\n",
            ),
            (
                "segments.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: mine, mode: lookup}\n",
            ),
        ]));
        let store = MapStore {
            sets: BTreeMap::from([(default_key("", "beta", Layout::Set), set_of(&["ann"]))]),
            ..MapStore::default()
        };
        let config = LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources: vec![SetSource {
                connection: "mine".to_owned(),
                prefix: Some("sets/".to_owned()),
                key: None,
            }],
            default_set: None,
        };
        let registry = Arc::new(Registry::new());
        let source: Arc<dyn Source> = Arc::new(source);
        let store: Arc<dyn Store> = Arc::new(store);
        let mut loader = Loader::new(
            &handle,
            config,
            BTreeMap::from([("mine".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::new(Status::new()),
        )
        .with_segments(SegmentSetup {
            stores: BTreeMap::from([("mine".to_owned(), store)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: 0,
            states: ConnStates::default(),
            call: CallBound::new(
                None,
                Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
            ),
        });
        loader.pass().await;

        let snapshot = registry.load();
        let set = snapshot.sets().next().unwrap();
        let clock: &(dyn Clock + Send + Sync) = &Epoch;
        for (user, want) in [("ann", "A"), ("zed", "B")] {
            let context = Context {
                key: "k".into(),
                attributes: BTreeMap::from([("userId".to_owned(), Value::String(user.to_owned()))]),
                ..Context::default()
            };
            let outcome = evaluate_one_in(set, "f", &context, clock, &mut Child::default())
                .await
                .unwrap();
            assert_eq!(
                outcome.value.as_deref(),
                Some(&Value::String(want.to_owned())),
                "{user}"
            );
        }
    });
}
