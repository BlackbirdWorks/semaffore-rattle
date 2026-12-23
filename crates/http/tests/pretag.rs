#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

#[path = "../../core/tests/seg_support/mod.rs"]
mod seg_support;
mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use seg_support::{bound, ManualTicker, MemoryStore};
use sr_config::{ApiKey, Flags};
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::segments::{ConnStates, SegmentSetup, Segments};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{FlagSetState, Registry, SegmentsHandle, Snapshot, Status};
use sr_core::trace::{Attr, Parent, Span, SpanEnd, SpanKind, Trace};
use sr_core::usage::UsageLedger;
use sr_eval::{Clock, Queries};
use sr_http::ofrep::evaluate_bulk;
use sr_http::pretag::{TagMemo, DEFAULT_BULK_TAG_MEMO};
use sr_http::server::{AppState, Settings};
use sr_rt::Handle;
use sr_time::Timestamp;
use support::{request, run, Chunks};

/// Base64 of the test keys `key-1` and `key-2` (first flag set) and `key-3` (second flag set).
const KEY_ONE: &str = "a2V5LTE=";
const KEY_TWO: &str = "a2V5LTI=";
const KEY_THREE: &str = "a2V5LTM=";

const VIP: &str = r#"{"context":{"targetingKey":"user-1","tier":"vip"}}"#;
const SIZE: &str = r#"{"context":{"targetingKey":"user-1","n":1}}"#;

const FLAGS: &str = "\
a:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq \"vip\"', variation: on}
  defaultRule: {variation: off}
b:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment(\"beta\")', variation: on}
  defaultRule: {variation: off}
";

const EDITED: &str = "a:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

/// [`FLAGS`] with another flag `b`.
const OUTSIDE: &str = "\
a:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq \"vip\"', variation: on}
  defaultRule: {variation: off}
b:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
";

const SECOND: &str = "z:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

const SCHEDULED: &str = "\
s:
  variations: {old: old, new: new}
  defaultRule: {variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {variation: new}
";

fn key(encoded: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard.decode(encoded);
    String::from_utf8(bytes.unwrap_or_default()).unwrap_or_default()
}

/// A clock the test moves, in Unix seconds.
#[derive(Default)]
struct StepClock(AtomicI64);

impl Clock for StepClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(self.0.load(Ordering::SeqCst)).unwrap_or(Timestamp::UNIX_EPOCH)
    }
}

fn set(name: &str, keys: &[&str], yaml: &str, members: &str) -> FlagSetState {
    let flags = Flags::from_yaml(yaml).map_or_default(|flags| flags.0);
    assert!(!flags.is_empty(), "the flag file of the test is read");
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), found))
        })
        .collect();
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0, bound());
    segments.add_store("v", Arc::new(MemoryStore::new()));
    segments.add_static("beta", [members.to_owned()]);
    FlagSetState::new(
        name.to_owned(),
        keys.iter().map(|&k| ApiKey::from(key(k))).collect(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))))
}

fn served(yaml: &str, members: &str) -> Snapshot {
    Snapshot::new(vec![
        set("tenant", &[KEY_ONE, KEY_TWO], yaml, members),
        set("other", &[KEY_THREE], yaml, members),
    ])
}

struct Relay {
    state: AppState,
    memo: Arc<TagMemo>,
    usage: Arc<UsageLedger>,
    clock: Arc<StepClock>,
}

fn relay_with(yaml: &str, size: usize) -> Relay {
    let registry = Arc::new(Registry::new());
    registry.store(served(yaml, "user-9"));
    let memo = Arc::new(TagMemo::new(size));
    let usage = Arc::new(UsageLedger::new());
    // the handlers are called without the router, which does this for a relay
    registry.count_into(Arc::clone(&usage));
    let clock = Arc::new(StepClock::default());
    let settings = Settings {
        tag_memo: Arc::clone(&memo),
        usage: Some(Arc::clone(&usage)),
        ..Settings::default()
    };
    Relay {
        state: AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::<StepClock>::clone(&clock),
            settings: Arc::new(settings),
        },
        memo,
        usage,
        clock,
    }
}

fn relay() -> Relay {
    relay_with(FLAGS, DEFAULT_BULK_TAG_MEMO)
}

#[derive(Debug, Clone, Copy)]
struct Ask<'a> {
    body: &'a str,
    key: &'a str,
}

const fn ask(body: &str) -> Ask<'_> {
    Ask { body, key: KEY_ONE }
}

#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: u16,
    tag: String,
    body: String,
    /// Answered from the memo: no flag was evaluated.
    remembered: bool,
}

impl Relay {
    async fn send_traced(&self, ask: Ask<'_>, tag: Option<&str>, trace: Trace) -> Answer {
        let mut lines = vec![("content-type", "application/json".to_owned())];
        if !ask.key.is_empty() {
            lines.push(("x-api-key", key(ask.key)));
        }
        if let Some(tag) = tag {
            lines.push(("if-none-match", tag.to_owned()));
        }
        let before = self.memo.hits();
        let mut body = Chunks::of(ask.body.as_bytes());
        let response = evaluate_bulk(
            &self.state,
            Some(trace),
            request("POST", "/ofrep/v1/evaluate/flags", &lines, &mut body),
        )
        .await;
        let status = response.status;
        let tag = response
            .headers
            .get("etag")
            .map(|v| String::from_utf8_lossy(v).into_owned())
            .unwrap_or_default();
        Answer {
            status,
            tag,
            body: String::from_utf8_lossy(&response.body).into_owned(),
            remembered: self.memo.hits() > before,
        }
    }

    async fn send(&self, ask: Ask<'_>, tag: Option<&str>) -> Answer {
        self.send_traced(ask, tag, Trace::off()).await
    }
}

#[test]
fn a_request_that_holds_the_tag_is_answered_304_without_an_evaluation() {
    run(|handle| async move {
        let _ = &handle;
        struct Case {
            name: &'static str,
            form: fn(&str) -> Option<String>,
            yaml: &'static str,
            size: usize,
            want: (u16, bool),
        }
        let case = |name, form: fn(&str) -> Option<String>, want| Case {
            name,
            form,
            yaml: FLAGS,
            size: DEFAULT_BULK_TAG_MEMO,
            want,
        };
        let strong: fn(&str) -> Option<String> = |tag| Some(tag.to_owned());
        let hit = (304, true);
        let miss = (200, false);
        let evaluated = (304, false);
        let cases = [
            case("strong tag", strong, hit),
            case("weak tag", |tag| Some(format!("W/{tag}")), hit),
            case("any tag", |_| Some("*".to_owned()), hit),
            case(
                "tag in a list",
                |tag| Some(format!("\"another\", {tag}")),
                hit,
            ),
            case("another tag", |_| Some("\"another\"".to_owned()), miss),
            case("no tag", |_| None, miss),
            Case {
                yaml: SCHEDULED,
                ..case("flag set that is not pre-taggable", strong, evaluated)
            },
            Case {
                size: 0,
                ..case("no memo", strong, evaluated)
            },
        ];
        for case in cases {
            let relay = relay_with(case.yaml, case.size);
            let first = relay.send(ask(VIP), None).await;
            assert_eq!(first.status, 200, "{}", case.name);
            let held = (case.form)(&first.tag);
            let got = relay.send(ask(VIP), held.as_deref()).await;
            assert_eq!((got.status, got.remembered), case.want, "{}", case.name);
            assert_eq!(got.tag, first.tag, "{}", case.name);
            let want_body = if got.status == 200 {
                first.body.as_str()
            } else {
                ""
            };
            assert_eq!(got.body, want_body, "{}", case.name);
        }
    });
}

#[test]
fn the_tag_and_the_body_are_the_same_without_the_memo() {
    run(|handle| async move {
        let _ = &handle;
        let cases = [
            ("every flag", VIP),
            (
                "a list",
                r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a"]}}}"#,
            ),
            ("no targeting key", r#"{"context":{"tier":"vip"}}"#),
        ];
        for (name, body) in cases {
            let with = relay().send(ask(body), None).await;
            let without = relay_with(FLAGS, 0).send(ask(body), None).await;
            assert_eq!(with, without, "{name}");
        }
    });
}

const LIST_A: &str = r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a"]}}}"#;

struct KeyCase<'a> {
    name: &'static str,
    answered: Ask<'a>,
    asked: Ask<'a>,
    hit: bool,
}

const fn pair<'a>(name: &'static str, answered: &'a str, asked: &'a str, hit: bool) -> KeyCase<'a> {
    KeyCase {
        name,
        answered: ask(answered),
        asked: ask(asked),
        hit,
    }
}

/// Requests that the memo tells apart from the one it answered.
const DIFFERING: &[(&str, &str, &str)] = &[
    (
        "context value",
        VIP,
        r#"{"context":{"targetingKey":"user-1","tier":"gold"}}"#,
    ),
    (
        "targeting key",
        VIP,
        r#"{"context":{"targetingKey":"user-2","tier":"vip"}}"#,
    ),
    (
        "extra attribute",
        VIP,
        r#"{"context":{"targetingKey":"user-1","tier":"vip","x":1}}"#,
    ),
    (
        "renamed attribute",
        VIP,
        r#"{"context":{"targetingKey":"user-1","level":"vip"}}"#,
    ),
    (
        "values swapped between keys",
        r#"{"context":{"a":"x","b":"y"}}"#,
        r#"{"context":{"a":"y","b":"x"}}"#,
    ),
    (
        "number",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":2}}"#,
    ),
    (
        "fraction",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":1.5}}"#,
    ),
    (
        "number as a string",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":"1"}}"#,
    ),
    (
        "number as a boolean",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":true}}"#,
    ),
    (
        "number as null",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":null}}"#,
    ),
    (
        "number as a list",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":[1]}}"#,
    ),
    (
        "number as an object",
        SIZE,
        r#"{"context":{"targetingKey":"user-1","n":{"n":1}}}"#,
    ),
    (
        "null and absent",
        r#"{"context":{"targetingKey":"u","n":null}}"#,
        r#"{"context":{"targetingKey":"u"}}"#,
    ),
    (
        "nesting of lists",
        r#"{"context":{"l":[1,2]}}"#,
        r#"{"context":{"l":[[1],2]}}"#,
    ),
    (
        "dotted name and nested object",
        r#"{"context":{"a":{"b":1}}}"#,
        r#"{"context":{"a.b":1}}"#,
    ),
    (
        "bits of a float as an integer",
        r#"{"context":{"n":1.5}}"#,
        r#"{"context":{"n":4609434218613702656}}"#,
    ),
    (
        "negative and the unsigned of its bits",
        r#"{"context":{"n":-1}}"#,
        r#"{"context":{"n":18446744073709551615}}"#,
    ),
    (
        "order of the flag list",
        r#"{"context":{"semaphore":{"flagList":["a","b"]}}}"#,
        r#"{"context":{"semaphore":{"flagList":["b","a"]}}}"#,
    ),
    (
        "flag named twice",
        LIST_A,
        r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a","a"]}}}"#,
    ),
    (
        "flag names split elsewhere",
        r#"{"context":{"semaphore":{"flagList":["ab","c"]}}}"#,
        r#"{"context":{"semaphore":{"flagList":["a","bc"]}}}"#,
    ),
    (
        "false and null",
        r#"{"context":{"b":false}}"#,
        r#"{"context":{"b":null}}"#,
    ),
    (
        "order of a list",
        r#"{"context":{"l":[1,2]}}"#,
        r#"{"context":{"l":[2,1]}}"#,
    ),
    (
        "nested value",
        r#"{"context":{"o":{"a":{"b":1}}}}"#,
        r#"{"context":{"o":{"a":{"b":2}}}}"#,
    ),
    (
        "string split between two values",
        r#"{"context":{"l":["ab","c"]}}"#,
        r#"{"context":{"l":["a","bc"]}}"#,
    ),
    (
        "long string",
        r#"{"context":{"s":"0123456789abcdef0123"}}"#,
        r#"{"context":{"s":"0123456789abcdef0124"}}"#,
    ),
    (
        "flag list against none",
        LIST_A,
        r#"{"context":{"targetingKey":"u"}}"#,
    ),
    (
        "flag list other flag",
        LIST_A,
        r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["b"]}}}"#,
    ),
    (
        "flag list one more flag",
        LIST_A,
        r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a","b"]}}}"#,
    ),
];

/// Requests that differ in nothing the evaluation tells apart, and the cases of the keys and flag sets.
fn alike() -> Vec<KeyCase<'static>> {
    vec![
        pair("same request", VIP, VIP, true),
        pair(
            "negative zero",
            r#"{"context":{"n":0}}"#,
            r#"{"context":{"n":-0.0}}"#,
            true,
        ),
        pair(
            "order of the keys",
            r#"{"context":{"a":1,"b":"x","targetingKey":"u"}}"#,
            r#"{"context":{"targetingKey":"u","b":"x","a":1}}"#,
            true,
        ),
        pair(
            "order of the keys of a nested object",
            r#"{"context":{"o":{"a":1,"b":[{"c":1,"d":2}]}}}"#,
            r#"{"context":{"o":{"b":[{"d":2,"c":1}],"a":1}}}"#,
            true,
        ),
        pair(
            "number written as a float",
            SIZE,
            r#"{"context":{"targetingKey":"user-1","n":1.0}}"#,
            true,
        ),
        pair(
            "number written with an exponent",
            SIZE,
            r#"{"context":{"targetingKey":"user-1","n":1e0}}"#,
            true,
        ),
        pair(
            "white space",
            VIP,
            "{ \"context\" : {\"targetingKey\":\"user-1\",\n\"tier\": \"vip\"} }",
            true,
        ),
        KeyCase {
            name: "another API key of the flag set",
            answered: ask(VIP),
            asked: Ask {
                body: VIP,
                key: KEY_TWO,
            },
            hit: true,
        },
        KeyCase {
            name: "another flag set with the same context",
            answered: ask(VIP),
            asked: Ask {
                body: VIP,
                key: KEY_THREE,
            },
            hit: false,
        },
        pair(
            "flag list of the legacy key is another context",
            LIST_A,
            r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["a"]}}}"#,
            false,
        ),
    ]
}

#[test]
fn the_key_is_everything_that_decides_the_body() {
    run(|handle| async move {
        let _ = &handle;
        let mut cases = alike();
        cases.extend(
            DIFFERING
                .iter()
                .map(|&(name, answered, asked)| pair(name, answered, asked, false)),
        );
        for case in cases {
            let relay = relay();
            let issued = relay.send(case.answered, None).await;
            assert_eq!(issued.status, 200, "{}", case.name);
            let got = relay.send(case.asked, Some(&issued.tag)).await;
            assert_eq!(got.remembered, case.hit, "{}", case.name);
            // the memo gives what the evaluation would have given
            let plain = relay_with(FLAGS, 0)
                .send(case.asked, Some(&issued.tag))
                .await;
            assert_eq!(
                (got.status, got.tag, got.body),
                (plain.status, plain.tag, plain.body),
                "{}",
                case.name
            );
        }
    });
}

/// Flags whose answers tell a large or a negative number from another.
const LARGE: &str = "\
c:
  variations: {on: true, off: false}
  targeting:
    - {query: 'n gt 100', variation: on}
  defaultRule: {variation: off}
d:
  variations: {on: true, off: false}
  targeting:
    - {query: 'n lt 0', variation: on}
  defaultRule: {variation: off}
";

#[test]
fn numbers_of_the_same_raw_bytes_have_their_own_answers() {
    run(|handle| async move {
        let _ = &handle;
        let cases = [
            (
                "bits of a float as an integer",
                r#"{"context":{"n":1.5}}"#,
                r#"{"context":{"n":4609434218613702656}}"#,
            ),
            (
                "negative and the unsigned of its bits",
                r#"{"context":{"n":-1}}"#,
                r#"{"context":{"n":18446744073709551615}}"#,
            ),
        ];
        for (name, small, large) in cases {
            let relay = relay_with(LARGE, DEFAULT_BULK_TAG_MEMO);
            let issued = relay.send(ask(small), None).await;
            let got = relay.send(ask(large), Some(&issued.tag)).await;
            let want = relay_with(LARGE, 0).send(ask(large), None).await;
            assert_ne!(want.body, issued.body, "{name}: the two answers differ");
            assert_eq!(got, want, "{name}");
        }
    });
}

#[test]
fn a_change_of_what_is_served_is_never_answered_from_the_memo() {
    run(|handle| async move {
        let _ = &handle;
        struct Case {
            name: &'static str,
            yaml: &'static str,
            members: &'static str,
            want: (u16, bool),
        }
        let cases = [
            Case {
                name: "the flag file changed",
                yaml: EDITED,
                members: "user-9",
                want: (200, false),
            },
            Case {
                name: "a static segment changed",
                yaml: FLAGS,
                members: "user-1",
                want: (200, false),
            },
            Case {
                name: "a reload of the same content evaluates and keeps the tag",
                yaml: FLAGS,
                members: "user-9",
                want: (304, false),
            },
        ];
        for case in cases {
            let relay = relay();
            let issued = relay.send(ask(VIP), None).await;
            relay.state.registry.store(served(case.yaml, case.members));
            let got = relay.send(ask(VIP), Some(&issued.tag)).await;
            assert_eq!((got.status, got.remembered), case.want, "{}", case.name);
        }
    });
}

/// A store of documents held in memory; the version of an object is its content.
#[derive(Clone, Default)]
struct Files(Arc<Mutex<BTreeMap<String, String>>>);

impl Files {
    fn put(&self, key: &str, body: &str) {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.insert(key.to_owned(), body.to_owned());
    }

    fn get(&self, key: &str) -> Option<String> {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.get(key).cloned()
    }
}

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(held
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(body.clone()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(body.clone()),
                body: body.into_bytes(),
            })
        })
    }
}

const MEMBERS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [user-9]}\n";
const OTHER_MEMBERS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [user-1]}\n";

/// A loader of the flag sets `names`: the first serves `flags/f.yaml`, a second one `flags/g.yaml`.
fn loading(handle: &Handle, files: &Files, names: &[&str], keys: &str) -> (Loader, Relay) {
    for (name, file) in names.iter().zip(["f", "g"]) {
        files.put(
            &format!("sets/{name}.yaml"),
            &format!(
                "{keys}flags:\n  - {{key: flags/{file}.yaml}}\nsegments:\n  - {{key: seg/s.yaml}}\n"
            ),
        );
    }
    let relay = relay();
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(files.clone());
    let loader = Loader::new(
        handle,
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&relay.state.registry),
        Arc::clone(&relay.state.status),
    )
    .with_segments(SegmentSetup {
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        states: ConnStates::default(),
        call: bound(),
    });
    (loader, relay)
}

#[test]
fn a_loader_pass_over_the_same_content_keeps_the_answers_remembered() {
    run(|handle| async move {
        let _ = &handle;
        struct Case {
            name: &'static str,
            body: &'static str,
            flags: &'static str,
            /// The object the store holds anew before the second pass.
            change: Option<(&'static str, &'static str)>,
            want: (u16, bool),
        }
        let case = |name, change, want| Case {
            name,
            body: VIP,
            flags: FLAGS,
            change,
            want,
        };
        let hit = (304, true);
        let anew = (200, false);
        let cases = [
            case("nothing changed", None, hit),
            case("a flag changed", Some(("flags/f.yaml", EDITED)), anew),
            case(
                "a segments file changed",
                Some(("seg/s.yaml", OTHER_MEMBERS)),
                anew,
            ),
            Case {
                body: LIST_A,
                ..case(
                    "a flag outside the list changed",
                    Some(("flags/f.yaml", OUTSIDE)),
                    (304, false),
                )
            },
            Case {
                flags: SCHEDULED,
                ..case(
                    "a scheduled rollout is never remembered",
                    None,
                    (304, false),
                )
            },
        ];
        let keyed = format!("apiKeys: [{}]\n", key(KEY_ONE));
        let kinds: [(&str, &[&str], &str, &str); 3] = [
            ("keyed", &["tenant"], &keyed, KEY_ONE),
            ("public of one set", &["open"], "", ""),
            ("public of two sets", &["open", "second"], "", ""),
        ];
        for (kind, names, keys, api_key) in kinds {
            for case in &cases {
                let name = format!("{kind}: {}", case.name);
                let files = Files::default();
                files.put("flags/f.yaml", case.flags);
                files.put("flags/g.yaml", SECOND);
                files.put("seg/s.yaml", MEMBERS);
                let (mut loader, relay) = loading(&handle, &files, names, keys);
                loader.pass().await;
                let request = Ask {
                    body: case.body,
                    key: api_key,
                };
                let issued = relay.send(request, None).await;
                assert_eq!(issued.status, 200, "{name}");
                if let Some((object, body)) = case.change {
                    files.put(object, body);
                }
                loader.pass().await;
                let got = relay.send(request, Some(&issued.tag)).await;
                assert_eq!((got.status, got.remembered), case.want, "{name}");
                assert_eq!(got.tag == issued.tag, got.status != 200, "{name}");
                // and the answer of the new content is remembered in its turn
                loader.pass().await;
                let again = relay.send(request, Some(&got.tag)).await;
                assert_eq!(again.status, 304, "{name}");
                assert_eq!(again.remembered, case.flags == FLAGS, "{name}");
            }
        }
    });
}

#[test]
fn a_scheduled_step_that_became_due_is_evaluated() {
    run(|handle| async move {
        let _ = &handle;
        let relay = relay_with(SCHEDULED, DEFAULT_BULK_TAG_MEMO);
        let issued = relay.send(ask(VIP), None).await;
        // 2030-06-01
        relay.clock.0.store(1_906_502_400, Ordering::SeqCst);
        let got = relay.send(ask(VIP), Some(&issued.tag)).await;
        assert_eq!((got.status, got.remembered), (200, false));
        assert_ne!(got.tag, issued.tag);
    });
}

#[test]
fn the_memo_keeps_a_fixed_number_of_answers_and_drops_the_oldest() {
    run(|handle| async move {
        let _ = &handle;
        assert_eq!(DEFAULT_BULK_TAG_MEMO, 8192);
        let relay = relay_with(FLAGS, 2);
        let body = |user: &str| format!(r#"{{"context":{{"targetingKey":"{user}"}}}}"#);
        let mut tags = Vec::new();
        for user in ["u1", "u2"] {
            tags.push(relay.send(ask(&body(user)), None).await.tag);
        }
        // a read of the oldest does not make it younger
        let read = relay
            .send(ask(&body("u1")), tags.first().map(String::as_str))
            .await;
        assert!(read.remembered);
        tags.push(relay.send(ask(&body("u3")), None).await.tag);
        for (user, tag, want) in [("u3", 2, true), ("u2", 1, true), ("u1", 0, false)] {
            let got = relay
                .send(ask(&body(user)), tags.get(tag).map(String::as_str))
                .await;
            assert_eq!(got.status, 304, "{user}");
            assert_eq!(got.remembered, want, "{user}");
        }
    });
}

#[test]
fn a_304_from_the_memo_counts_usage_as_the_answer_it_replaces() {
    run(|handle| async move {
        let _ = &handle;
        let cases = [
            ("every flag", VIP, vec![("a", 1), ("b", 1)]),
            (
                "a list with an unknown name",
                r#"{"context":{"semaphore":{"flagList":["b","none"]}}}"#,
                vec![("b", 1)],
            ),
        ];
        for (name, body, want) in cases {
            let relay = relay();
            let issued = relay.send(ask(body), None).await;
            let counted = |relay: &Relay| -> Vec<(String, i64)> {
                let drained = relay.usage.drain();
                let mut counts: Vec<_> = drained.into_iter().map(|r| (r.flag, r.count)).collect();
                counts.sort();
                counts
            };
            let want: Vec<(String, i64)> =
                want.into_iter().map(|(f, n)| (f.to_owned(), n)).collect();
            assert_eq!(counted(&relay), want, "{name}: the 200");
            let got = relay.send(ask(body), Some(&issued.tag)).await;
            assert!(got.remembered, "{name}");
            assert_eq!(counted(&relay), want, "{name}: the 304");
        }
    });
}

/// The name of a span and the names of its attributes.
type Started = (String, Vec<&'static str>);

/// The spans started under the request.
#[derive(Clone, Default)]
struct Spans(Arc<Mutex<Vec<Started>>>);

struct Recorded(Spans, usize);

impl Parent for Spans {
    fn child(&self, name: &str, _: SpanKind) -> Box<dyn Span> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.push((name.to_owned(), Vec::new()));
        Box::new(Recorded(self.clone(), all.len().saturating_sub(1)))
    }
}

impl Span for Recorded {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(self.0.clone()))
    }

    fn set(&mut self, key: &'static str, _: Attr) {
        let mut all = (self.0).0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, keys)) = all.get_mut(self.1) {
            keys.push(key);
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

#[test]
fn a_304_from_the_memo_has_the_bulk_span_without_a_count_of_evaluations() {
    run(|handle| async move {
        let _ = &handle;
        // no segment, so no span of segment lookups below the evaluated request
        let relay = relay_with(EDITED, DEFAULT_BULK_TAG_MEMO);
        let issued = relay.send(ask(VIP), None).await;
        let cases = [
            ("evaluated", None, vec!["AllFlagsState.numberEvaluation"]),
            ("remembered", Some(issued.tag.as_str()), Vec::new()),
        ];
        for (name, tag, want) in cases {
            let spans = Spans::default();
            let trace = Trace::on(Arc::new(spans.clone()));
            relay.send_traced(ask(VIP), tag, trace).await;
            let got = spans
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            assert_eq!(got, vec![("AllFlagsState".to_owned(), want)], "{name}");
        }
    });
}
