//! What the ported tests share: the JSON of the golden files, and the sampling of the original's test helpers.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

pub use sr_json::{Map, Number, Value};

const NULL: Value = Value::Null;

/// The accessors of `serde_json::Value` that the tests use.
pub trait Json {
    fn at(&self, key: &str) -> &Value;
    fn as_str(&self) -> Option<&str>;
    fn as_bool(&self) -> Option<bool>;
    fn as_u64(&self) -> Option<u64>;
    fn as_array(&self) -> Option<&Vec<Value>>;
    fn as_object(&self) -> Option<&Map>;
}

impl Json for Value {
    fn at(&self, key: &str) -> &Value {
        self.as_object()
            .and_then(|object| object.get(key))
            .unwrap_or(&NULL)
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(text) => Some(text),
            _ => None,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(value) => Some(*value),
            _ => None,
        }
    }

    fn as_u64(&self) -> Option<u64> {
        match self {
            Value::Number(number) => number.as_u64(),
            _ => None,
        }
    }

    fn as_array(&self) -> Option<&Vec<Value>> {
        match self {
            Value::Array(items) => Some(items),
            _ => None,
        }
    }

    fn as_object(&self) -> Option<&Map> {
        match self {
            Value::Object(members) => Some(members),
            _ => None,
        }
    }
}

pub fn parse(text: &str) -> Option<Value> {
    sr_json::parse(text.as_bytes()).ok()
}

/// A value of a document as JSON.
pub fn to_json(value: &sr_config::Value) -> Option<Value> {
    use sr_config::Value as Doc;
    Some(match value {
        Doc::Null => Value::Null,
        Doc::Bool(b) => Value::Bool(*b),
        Doc::Number(n) => Value::Number(*n),
        Doc::String(text) => Value::String(text.clone()),
        Doc::Sequence(items) => Value::Array(items.iter().map(to_json).collect::<Option<_>>()?),
        Doc::Mapping(map) => Value::Object(
            map.iter()
                .map(|(key, value)| Some((key.to_owned(), to_json(value)?)))
                .collect::<Option<_>>()?,
        ),
        Doc::Timestamp(_) => return None,
    })
}

pub fn object<const N: usize>(members: [(&str, Value); N]) -> Value {
    Value::Object(
        members
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

pub fn text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, |text| Value::String(text.to_owned()))
}

/// Every row (the original takes a sample under Miri, which this crate does not run).
pub fn sample<T>(rows: Vec<T>) -> Vec<T> {
    rows
}

/// The JSON text of a value, for messages.
pub fn show(value: &Value) -> String {
    sr_json::to_string(value)
}
