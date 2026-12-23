//! Golden parity for segment rules: every line of `golden_segments/eval/` was produced by semaphore's engine with
//! an in-memory segment provider (`tools/golden/segments`); the Rust engine, fed from the same members through the
//! segment core and a store double, must give the same answer in every field.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod seg_support;
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use seg_support::{segments_file, ManualTicker, MemoryStore};
use sr_config::{Flags, Layout, SegmentsDocument};
use sr_core::segments::{default_key, SegmentSetup, Segments, Store};
use sr_core::trace::Trace;
use sr_eval::{evaluate, Clock, Context, EvalInputs, PreparedFlag, Queries, SegmentStatus};
use sr_json::{Map, Value};
use sr_rules::EvalContext;
use sr_time::Timestamp;
use support::run;

const FLAGS: &str = include_str!("golden_segments/flags.yaml");
const MEMBERS: &str = include_str!("golden_segments/members.json");
const CONTEXTS: &str = include_str!("golden_segments/contexts.jsonl");

/// The expected evaluations, one file in parts: Rattle takes no string of 64 KiB or more.
fn evals() -> String {
    let mut all = String::new();
    all.push_str(include_str!("golden_segments/eval/part-0.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-1.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-2.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-3.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-4.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-5.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-6.jsonl"));
    all.push_str(include_str!("golden_segments/eval/part-7.jsonl"));
    all
}

/// A clock that always answers the Unix epoch.
struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

fn json(line: &str) -> Value {
    sr_json::parse(line.as_bytes()).unwrap()
}

fn object(value: &Value) -> Map {
    match value {
        Value::Object(members) => members.clone(),
        _ => Map::new(),
    }
}

fn field<'a>(line: &'a Value, name: &str) -> Option<&'a Value> {
    match line {
        Value::Object(members) => members.get(name),
        _ => None,
    }
}

fn string<'a>(line: &'a Value, name: &str) -> Option<&'a str> {
    match field(line, name) {
        Some(Value::String(text)) => Some(text),
        _ => None,
    }
}

fn number(line: &Value, name: &str) -> u64 {
    match field(line, name) {
        Some(Value::Number(number)) => number.as_u64().unwrap(),
        _ => panic!("no number {name}"),
    }
}

fn flag_is(line: &Value, name: &str) -> Option<bool> {
    match field(line, name) {
        Some(Value::Bool(on)) => Some(*on),
        _ => None,
    }
}

fn members_of(text: &str) -> BTreeMap<String, Vec<String>> {
    object(&json(text))
        .into_iter()
        .map(|(name, ids)| match ids {
            Value::Array(ids) => (
                name,
                ids.iter()
                    .map(|id| match id {
                        Value::String(id) => id.clone(),
                        other => panic!("not an id: {other:?}"),
                    })
                    .collect(),
            ),
            other => panic!("not a list: {other:?}"),
        })
        .collect()
}

fn segments(members: &BTreeMap<String, Vec<String>>, down: bool) -> Segments {
    let memory = MemoryStore::new();
    for (name, ids) in members {
        let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
        memory.put_set(&default_key("", name, Layout::Set), &ids);
    }
    memory.set_down(down);
    let store: Arc<dyn Store> = Arc::new(memory);
    let setup = SegmentSetup {
        states: sr_core::segments::ConnStates::default(),
        call: seg_support::bound(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    };
    let vip = members.get("vip").cloned().unwrap_or_default().join(", ");
    let yaml = format!(
        "segments:
  - {{name: beta-users, connection: v, mode: lookup}}
  - {{name: churned, connection: v, mode: lookup}}
  - {{name: vip, members: [{vip}]}}
  - {{name: gone, connection: v, mode: lookup}}
  - {{name: gone-unk, connection: v, mode: lookup, missingKey: unknown, onError: unknown}}
  - {{name: gone-mem, connection: v, mode: lookup, missingKey: unknown, onError: member}}
  - {{name: err-member, connection: v, mode: lookup, onError: member}}
  - {{name: err-unknown, connection: v, mode: lookup, onError: unknown}}
"
    );
    setup.build(
        &SegmentsDocument::from_yaml(&segments_file(&yaml))
            .unwrap()
            .segments,
    )
}

fn text(line: &Value, name: &str) -> String {
    string(line, name).unwrap_or_default().to_owned()
}

#[test]
fn segment_rules_agree_with_semaphore() {
    run(|_rt| async move {
        let flags = Flags::from_yaml(FLAGS).unwrap().0;
        let queries = Queries::for_flags(flags.values());
        let members: BTreeMap<String, Vec<String>> = members_of(MEMBERS);
        let healthy = segments(&members, false);
        let down = segments(&members, true);
        let mut contexts: BTreeMap<u64, (String, Map)> = BTreeMap::new();
        for line in CONTEXTS.lines() {
            let v = json(line);
            let attrs = field(&v, "attrs").map(object).unwrap_or_default();
            contexts.insert(number(&v, "id"), (text(&v, "key"), attrs));
        }
        let mut bad: BTreeMap<&str, usize> = BTreeMap::new();
        let mut samples: Vec<String> = Vec::new();
        let mut total = 0_usize;
        let mut reached = 0_usize;
        for line in evals().lines() {
            total += 1;
            let want = json(line);
            let name = text(&want, "flag");
            let (key, attrs) = &contexts[&number(&want, "ctx")];
            let ctx = Context {
                key: key.clone(),
                anonymous: false,
                attributes: attrs.clone(),
            };
            let flag = &flags[&name];
            let segs = if name.starts_with("down-") {
                &down
            } else {
                &healthy
            };
            let terms = queries.segment_terms(flag);
            let eval_ctx = EvalContext::new(&ctx.attributes, &ctx.key, ctx.anonymous);
            let fetched = segs
                .prefetch_terms_traced(&terms, &eval_ctx, &Trace::off())
                .await;
            let prepared = PreparedFlag::new(flag.clone(), &queries);
            let got = evaluate(&prepared, &name, &ctx, EvalInputs::new(&Epoch, &fetched));
            let status = match got.segment_status {
                SegmentStatus::None => "",
                SegmentStatus::Healthy => "HEALTHY",
                SegmentStatus::Stale => "STALE",
                SegmentStatus::NotConfigured => "NOT_CONFIGURED",
                SegmentStatus::StoreError => "STORE_ERROR",
            };
            reached += usize::from(got.segment_status != SegmentStatus::None);
            let want_rule = string(&want, "ruleName");
            let row: [(&str, bool); 8] = [
                ("variation", got.variation == text(&want, "variation")),
                (
                    "value",
                    got.value.as_deref().unwrap_or(&Value::Null)
                        == field(&want, "value").unwrap_or(&Value::Null),
                ),
                ("reason", got.reason.as_str() == text(&want, "reason")),
                (
                    "errorCode",
                    got.error_code.map_or("", sr_eval::ErrorCode::as_str)
                        == text(&want, "errorCode"),
                ),
                (
                    "cacheable",
                    Some(got.cacheable) == flag_is(&want, "cacheable"),
                ),
                (
                    "trackEvents",
                    Some(got.track_events) == flag_is(&want, "trackEvents"),
                ),
                ("segmentStatus", status == text(&want, "segmentStatus")),
                ("ruleName", got.evaluated_rule_name() == want_rule),
            ];
            for (field, ok) in row {
                if !ok {
                    *bad.entry(field).or_default() += 1;
                    if samples.len() < 12 {
                        samples.push(format!("{field}: {line}\n   got {got:?}"));
                    }
                }
            }
        }
        assert!(total > 2_500, "golden file too small: {total}");
        assert!(reached > 1_000, "segments were barely reached: {reached}");
        assert!(
            bad.is_empty(),
            "{total} lines, mismatches {bad:?}\n{}",
            samples.join("\n")
        );
    });
}

#[test]
fn the_parts_are_the_golden_file_byte_for_byte() {
    assert_eq!(
        sr_crypto::sha256::sha256(evals().as_bytes()),
        [
            0xa1, 0xb8, 0x22, 0xb5, 0x40, 0x3b, 0x5c, 0x31, 0x26, 0x2e, 0x2a, 0x24, 0xb4, 0xa7,
            0x5c, 0xd5, 0x35, 0x5b, 0x10, 0x26, 0x31, 0x1b, 0x69, 0x36, 0x64, 0x26, 0x46, 0x19,
            0x00, 0xc4, 0x87, 0x74
        ]
    );
}
