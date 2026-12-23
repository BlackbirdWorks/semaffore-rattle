//! Golden parity: every line of `golden/eval.jsonl` was produced by semaphore's engine (`tools/golden`); the Rust engine
//! must give the same answer in every field.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod support;

use std::collections::BTreeMap;

use sr_config::Flags;
use sr_eval::{evaluate, Context, EvalInputs, Outcome, PreparedFlag, Queries};
use sr_json::{Map, Value};
use support::{same_json, show, Fixed, Json};

const FLAGS: &str = include_str!("golden/flags.yaml");
const CONTEXTS: &str = include_str!("golden/contexts.jsonl");
const EVALS: &str = include_str!("golden/eval.jsonl");

fn text(line: &Value, field: &str) -> String {
    line.at(field).text().unwrap_or_default().to_owned()
}

const NO: sr_rules::NoSegments = sr_rules::NoSegments;

/// The line number of a context is its id.
fn read_context(lines: &[&str], id: u64) -> Option<(String, Map)> {
    let line = lines.get(usize::try_from(id).ok()?)?;
    let v: Value = support::parse(line)?;
    (v.at("id").uint() == Some(id)).then_some(())?;
    let attrs = v.at("attrs").object().cloned().unwrap_or_default();
    Some((text(&v, "key"), attrs))
}

/// The metadata as the answer writes it: the flag's own and the name of the rule that answered.
fn written_metadata(got: &Outcome<'_>) -> Value {
    let mut metadata = got.metadata.clone();
    if let Some(name) = got.evaluated_rule_name() {
        metadata.insert("evaluatedRuleName".into(), Value::String(name.to_owned()));
    }
    if metadata.is_empty() {
        Value::Null
    } else {
        Value::Object(metadata)
    }
}

#[test]
fn golden_agrees_with_semaphore() {
    let flags = Flags::from_yaml(FLAGS).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let inputs = EvalInputs::new(&Fixed, &NO);
    // the line number of a context is its id; a context is read when a row asks for it, so a sample parses few
    let context_lines: Vec<&str> = CONTEXTS.lines().collect();
    let mut contexts: BTreeMap<u64, (String, Map)> = BTreeMap::new();
    let fields = [
        "variation",
        "value",
        "reason",
        "errorCode",
        "cacheable",
        "trackEvents",
        "version",
        "ruleName",
        "metadata",
    ];
    let mut bad: BTreeMap<&str, usize> = BTreeMap::new();
    let mut samples: Vec<String> = Vec::new();
    let mut total = 0_usize;
    for line in EVALS.lines() {
        total += 1;
        let want: Value = support::parse(line).unwrap();
        let name = text(&want, "flag");
        let id = want.at("ctx").uint().unwrap();
        let (key, attrs) = contexts
            .entry(id)
            .or_insert_with(|| read_context(&context_lines, id).unwrap());
        let mut attributes = attrs.clone();
        let mut sem = Map::new();
        sem.insert("currentDateTime".into(), want.at("time").clone());
        attributes.insert("semaphore".into(), Value::Object(sem));
        let ctx = Context {
            key: key.clone(),
            anonymous: attrs.get("anonymous") == Some(&Value::Bool(true)),
            attributes,
        };
        let flag = PreparedFlag::new(flags[&name].clone(), &queries);
        let got = evaluate(&flag, &name, &ctx, inputs);
        let want_metadata = want.at("metadata").clone();
        let want_rule = want_metadata.at("evaluatedRuleName").clone();
        let got_rule = got.evaluated_rule_name();
        let got_meta = written_metadata(&got);
        let row: [(&str, bool); 9] = [
            ("variation", got.variation == text(&want, "variation")),
            (
                "value",
                same_json(
                    got.value.as_deref().unwrap_or(&Value::Null),
                    want.at("value"),
                ),
            ),
            ("reason", got.reason.as_str() == text(&want, "reason")),
            (
                "errorCode",
                got.error_code.map_or("", sr_eval::ErrorCode::as_str) == text(&want, "errorCode"),
            ),
            (
                "cacheable",
                Some(got.cacheable) == want.at("cacheable").boolean(),
            ),
            (
                "trackEvents",
                Some(got.track_events) == want.at("trackEvents").boolean(),
            ),
            (
                "version",
                got.version.as_deref().unwrap_or_default() == text(&want, "version"),
            ),
            (
                "ruleName",
                got_rule.map_or(Value::Null, support::string) == want_rule,
            ),
            ("metadata", same_json(&got_meta, &want_metadata)),
        ];
        for (field, ok) in row {
            if !ok {
                *bad.entry(field).or_default() += 1;
                if samples.len() < 12 {
                    samples.push(format!("{field}: {}\n   got {got:?}", show(&want)));
                }
            }
        }
    }
    assert!(
        total > 20_000,
        "golden file too small or no row compared: {total}"
    );
    assert_eq!(fields.len(), 9);
    assert!(
        bad.is_empty(),
        "{total} lines, mismatches {bad:?}\n{}",
        samples.join("\n")
    );
}
