//! What the ported tests share: the JSON of the golden files, and the sampling of the original's test helpers.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

pub mod fuzz;

pub use sr_json::{Map, Value};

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

/// A plain reading of the first document of a YAML text, for a test that sorts documents into kinds: a plain scalar that
/// is an integer is a number, every other scalar a text; aliases are left out.
pub fn yaml(text: &str) -> Option<sr_config::Value> {
    use sr_config::Value as Doc;
    let mut parser = sr_yaml::Parser::new(text.as_bytes()).ok()?;
    let mut open: Vec<(bool, Vec<Doc>)> = Vec::new();
    while let Some(marked) = parser.next_event().ok()? {
        let done = match marked.event {
            sr_yaml::Event::MappingStart { .. } => {
                open.push((true, Vec::new()));
                continue;
            }
            sr_yaml::Event::SequenceStart { .. } => {
                open.push((false, Vec::new()));
                continue;
            }
            sr_yaml::Event::MappingEnd | sr_yaml::Event::SequenceEnd => {
                let (mapping, items) = open.pop()?;
                if mapping {
                    let entries: Vec<(String, Doc)> = items
                        .chunks(2)
                        .filter_map(|pair| {
                            Some((pair.first()?.as_str()?.to_owned(), pair.get(1)?.clone()))
                        })
                        .collect();
                    // `yaml_serde` reads no map with a repeated key
                    let keys: std::collections::BTreeSet<&String> =
                        entries.iter().map(|(key, _)| key).collect();
                    if keys.len() != entries.len() {
                        return None;
                    }
                    Doc::Mapping(entries.into())
                } else {
                    Doc::Sequence(items)
                }
            }
            // nor one with bytes
            sr_yaml::Event::Scalar { tag: Some(tag), .. } if tag == "tag:yaml.org,2002:binary" => {
                return None;
            }
            sr_yaml::Event::Scalar { value, style, .. } => value
                .parse::<i64>()
                .ok()
                .filter(|_| style == sr_yaml::ScalarStyle::Plain)
                .map_or(Doc::String(value), Doc::from),
            sr_yaml::Event::Alias { .. } => Doc::Null,
            _ => continue,
        };
        match open.last_mut() {
            Some((_, items)) => items.push(done),
            None => return Some(done),
        }
    }
    None
}
