//! What the ported tests share: the fixed clock of the original and the JSON accessors of its golden files.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

use sr_eval::Clock;
use sr_json::{Map, Value};
use sr_time::Timestamp;

static NULL: Value = Value::Null;

pub struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }
}

/// The accessors of `serde_json::Value` that the tests use.
pub trait Json {
    fn at(&self, key: &str) -> &Value;
    fn text(&self) -> Option<&str>;
    fn boolean(&self) -> Option<bool>;
    fn uint(&self) -> Option<u64>;
    fn array(&self) -> Option<&Vec<Value>>;
    fn object(&self) -> Option<&Map>;
}

impl Json for Value {
    fn at(&self, key: &str) -> &Value {
        self.object()
            .and_then(|object| object.get(key))
            .unwrap_or(&NULL)
    }

    fn text(&self) -> Option<&str> {
        match self {
            Value::String(text) => Some(text),
            _ => None,
        }
    }

    fn boolean(&self) -> Option<bool> {
        match self {
            Value::Bool(value) => Some(*value),
            _ => None,
        }
    }

    fn uint(&self) -> Option<u64> {
        match self {
            Value::Number(number) => number.as_u64(),
            _ => None,
        }
    }

    fn array(&self) -> Option<&Vec<Value>> {
        match self {
            Value::Array(items) => Some(items),
            _ => None,
        }
    }

    fn object(&self) -> Option<&Map> {
        match self {
            Value::Object(members) => Some(members),
            _ => None,
        }
    }
}

pub fn parse(text: &str) -> Option<Value> {
    sr_json::parse(text.as_bytes()).ok()
}

pub fn attrs(text: &str) -> Map {
    match parse(text) {
        Some(Value::Object(members)) => members,
        other => panic!("not an object: {other:?}"),
    }
}

pub fn object<const N: usize>(members: [(&str, Value); N]) -> Value {
    Value::Object(
        members
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

pub fn string(text: &str) -> Value {
    Value::String(text.to_owned())
}

pub fn show(value: &Value) -> String {
    sr_json::to_string(value)
}

pub fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            if let (Some(i), Some(j)) = (x.as_i64(), y.as_i64()) {
                i == j
            } else if let (Some(i), Some(j)) = (x.as_u64(), y.as_u64()) {
                i == j
            } else {
                x.as_f64() == y.as_f64()
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_json(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| same_json(v, w)))
        }
        _ => a == b,
    }
}
