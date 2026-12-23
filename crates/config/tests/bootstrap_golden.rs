//! Differential against semaphore's bootstrap loader: every row of `golden/bootstrap_rows.jsonl` is a document and what
//! `bootstrap.Parse` (plus the flag source check of `Load`) said about it. Regenerate with `tools/golden/bootstrap`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use common::{Json, Value};
use sr_config::{Bootstrap, ConfigError};

const BASE: &str = include_str!("golden/bootstrap_base.json");

const ROWS: &str = include_str!("golden/bootstrap_rows.jsonl");

fn step<'a>(node: &'a mut Value, key: &Value) -> Option<&'a mut Value> {
    match (node, key) {
        (Value::Object(m), Value::String(k)) => m.get_mut(k),
        (Value::Array(s), Value::Number(n)) => s.get_mut(usize::try_from(n.as_u64()?).ok()?),
        _ => None,
    }
}

fn mutate(doc: &mut Value, op: &str, path: &[Value], value: &Value) {
    let Some((last, parents)) = path.split_last() else {
        return;
    };
    let mut node = doc;
    for key in parents {
        let Some(next) = step(node, key) else { return };
        node = next;
    }
    let index = last.as_u64().and_then(|i| usize::try_from(i).ok());
    match (op, node) {
        ("delete", Value::Object(m)) => {
            m.remove(last.as_str().unwrap_or_default());
        }
        ("delete", Value::Array(s)) => {
            if let Some(i) = index.filter(|i| *i < s.len()) {
                s.remove(i);
            }
        }
        ("set", Value::Object(m)) => {
            m.insert(last.as_str().unwrap_or_default().to_owned(), value.clone());
        }
        ("set", Value::Array(s)) => {
            if let Some(slot) = index.and_then(|i| s.get_mut(i)) {
                *slot = value.clone();
            }
        }
        _ => {}
    }
}

/// The document of a row. A mutated base is written as JSON, which is YAML flow style with the same types.
fn document(base: &Value, row: &Value) -> Option<String> {
    if let Some(doc) = row.at("doc").as_str() {
        return Some(doc.to_owned());
    }
    let mut doc = base.clone();
    let op = row.at("op").as_str().unwrap_or("");
    let path: Vec<Value> = row.at("path").as_array().cloned().unwrap_or_default();
    match op {
        "add" => {
            let mut path = path;
            path.push(Value::String("zzUnknown".to_owned()));
            mutate(&mut doc, "set", &path, &Value::Number(1_i64.into()));
        }
        "set" | "delete" => {
            mutate(&mut doc, op, &path, row.at("value"));
        }
        _ => {}
    }
    Some(common::show(&doc))
}

fn class(err: &ConfigError, out: &mut Vec<String>) -> bool {
    match err {
        ConfigError::Many(all) => {
            let mut out_of_scope = false;
            for e in all {
                out_of_scope |= class(e, out);
            }
            out_of_scope
        }
        ConfigError::Invalid { path, .. } => {
            out.push(path.clone());
            false
        }
        ConfigError::NotSupported { key } => {
            out.push(key.clone());
            true
        }
        ConfigError::Yaml(e) => {
            out.push(format!("yaml:{e}"));
            false
        }
        ConfigError::Read(fault) => {
            out.push(format!("read:{fault}"));
            false
        }
    }
}

/// A truncated or empty corpus must fail, not pass with nothing compared. The checked-in corpus compares a little over
/// this many rows; a refresh that loses more than a few rows fails here.
const MIN_COMPARED: usize = 9_500;

const GAPS: &str = include_str!("golden/bootstrap_gaps.txt");

const PATH_GAPS: &str = include_str!("golden/bootstrap_path_gaps.txt");

/// Every row either agrees with semaphore (accept or refuse) or is listed in `golden/bootstrap_gaps.txt`, the rules not
/// ported yet. A listed row that starts to agree fails the test: remove it from the list. A row that uses a feature
/// semaffore leaves out is refused as not supported and is not part of the fixture.
#[test]
fn the_bootstrap_loader_agrees_with_semaphore() {
    let base: Value = common::parse(BASE).unwrap();
    let gaps: std::collections::BTreeSet<&str> = GAPS.lines().collect();
    let path_gaps: std::collections::BTreeSet<&str> = PATH_GAPS.lines().collect();
    let mut wrong = Vec::new();
    let mut wrong_paths = Vec::new();
    let mut compared = 0_usize;
    for line in ROWS.lines() {
        let row: Value = common::parse(line).unwrap();
        let name = row.at("name").as_str().unwrap();
        let go_accepts = row.at("go").as_str() == Some("accept");
        let doc = document(&base, &row).unwrap();
        let mut keys = Vec::new();
        let (rust_accepts, out_of_scope) = match Bootstrap::from_yaml(&doc) {
            Ok(_) => (true, false),
            Err(e) => (false, class(&e, &mut keys)),
        };
        if out_of_scope {
            continue;
        }
        compared += 1;
        if !go_accepts && !rust_accepts && !keys.iter().any(|k| k.starts_with("yaml:")) {
            let mut go_paths: Vec<String> = row
                .at("paths")
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            go_paths.sort();
            go_paths.dedup();
            keys.sort();
            keys.dedup();
            let same = go_paths.is_empty() || go_paths == keys;
            if same == path_gaps.contains(name) {
                wrong_paths.push(format!(
                    "{name}: semaphore {go_paths:?}, semaffore {keys:?}"
                ));
            }
        }
        let agrees = go_accepts == rust_accepts;
        if agrees == gaps.contains(name) {
            wrong.push(format!(
                "{name}: semaphore {}, semaffore {}",
                row.at("go").as_str().unwrap(),
                if rust_accepts { "accept" } else { "refuse" }
            ));
        }
    }
    assert!(
        compared >= MIN_COMPARED,
        "only {compared} rows compared, at least {MIN_COMPARED} expected: the corpus is truncated"
    );
    assert!(
        wrong.is_empty(),
        "{} rows:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert!(
        wrong_paths.is_empty(),
        "{} rows with other key paths:\n{}",
        wrong_paths.len(),
        wrong_paths.join("\n")
    );
}
