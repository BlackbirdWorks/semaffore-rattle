//! A value of a document in the JSON form an answer carries.

use sr_config::Value;

// TODO(sr-config): move
/// A timestamp keeps the shape the original's tagged value has in JSON: an object, which an answer leaves out.
pub(crate) fn to_json(value: &Value) -> sr_json::Value {
    use sr_json::Value as Json;
    match value {
        Value::Null => Json::Null,
        Value::Bool(value) => Json::Bool(*value),
        Value::Number(number) => Json::Number(*number),
        Value::String(text) => Json::String(text.clone()),
        Value::Sequence(items) => Json::Array(items.iter().map(to_json).collect()),
        Value::Mapping(mapping) => Json::Object(
            mapping
                .iter()
                .map(|(key, value)| (key.to_owned(), to_json(value)))
                .collect(),
        ),
        Value::Timestamp(text) => Json::Object(
            [("!timestamp".to_owned(), Json::String(text.clone()))]
                .into_iter()
                .collect(),
        ),
    }
}
