//! The accessors of `serde_json::Value` that this crate reads and `sr-json` does not have.
// TODO(sr-json): move

use sr_json::{Map, Value};

pub(crate) trait ValueExt {
    fn is_object(&self) -> bool;
    fn as_object(&self) -> Option<&Map>;
    fn as_array(&self) -> Option<&Vec<Value>>;
    fn as_str(&self) -> Option<&str>;
}

impl ValueExt for Value {
    fn is_object(&self) -> bool {
        matches!(self, Value::Object(_))
    }

    fn as_object(&self) -> Option<&Map> {
        match self {
            Value::Object(map) => Some(map),
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Array(_) => None,
        }
    }

    fn as_array(&self) -> Option<&Vec<Value>> {
        match self {
            Value::Array(list) => Some(list),
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Object(_) => None,
        }
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(text) => Some(text),
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::Array(_)
            | Value::Object(_) => None,
        }
    }
}
