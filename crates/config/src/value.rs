//! A free-form YAML value: what the documents hold where semaphore takes any data (variations, metadata, the context
//! enrichment and the `client` blocks).

use std::collections::BTreeMap;

pub use sr_json::Number;

/// Any value of a document.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum Value {
    /// `null`.
    #[default]
    Null,
    /// A boolean.
    Bool(bool),
    /// A number.
    Number(Number),
    /// A text.
    String(String),
    /// A list.
    Sequence(Vec<Value>),
    /// A mapping with text keys.
    Mapping(Mapping),
    /// A timestamp of a metadata block, as Go formats a `time.Time`. It is not a text: the answer leaves it out.
    Timestamp(String),
}

impl Eq for Value {}

impl Value {
    /// Whether this is `null`.
    #[must_use]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// The boolean.
    #[must_use]
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    /// The text.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(text) => Some(text),
            _ => None,
        }
    }

    /// The number as a signed integer.
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Number(number) => number.as_i64(),
            _ => None,
        }
    }

    /// The number as an unsigned integer.
    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(number) => number.as_u64(),
            _ => None,
        }
    }

    /// The number as a float.
    #[must_use]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(number) => Some(number.as_f64()),
            _ => None,
        }
    }

    /// The items of a list.
    #[must_use]
    pub const fn as_sequence(&self) -> Option<&Vec<Value>> {
        match self {
            Self::Sequence(items) => Some(items),
            _ => None,
        }
    }

    /// The mapping.
    #[must_use]
    pub const fn as_mapping(&self) -> Option<&Mapping> {
        match self {
            Self::Mapping(mapping) => Some(mapping),
            _ => None,
        }
    }

    /// The value of a key of a mapping.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.as_mapping()?.get(key)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Number(Number::from(value))
    }
}

impl From<f64> for Value {
    /// A number; a float that is not finite is `null`.
    fn from(value: f64) -> Self {
        Number::from_f64(value).map_or(Self::Null, Self::Number)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

/// A mapping in the order written; two mappings are equal when they hold the same entries in any order.
#[derive(Debug, Clone, Default)]
pub struct Mapping(Vec<(String, Value)>);

impl From<Vec<(String, Value)>> for Mapping {
    /// The entries in their order; of two entries with one key the last wins.
    fn from(entries: Vec<(String, Value)>) -> Self {
        let mut held = Vec::<(String, Value)>::with_capacity(entries.len());
        for (key, value) in entries {
            held.retain(|(known, _)| *known != key);
            held.push((key, value));
        }
        Self(held)
    }
}

impl Mapping {
    /// A mapping of entries whose keys differ.
    pub(crate) const fn from_unique(entries: Vec<(String, Value)>) -> Self {
        Self(entries)
    }

    /// The value of a key.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.0
            .iter()
            .find(|(held, _)| held == key)
            .map(|(_, value)| value)
    }

    /// Keys and values in the order written.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.0.iter().map(|(key, value)| (key.as_str(), value))
    }

    /// How many entries there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there is none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl PartialEq for Mapping {
    fn eq(&self, other: &Self) -> bool {
        let sorted =
            |mapping: &'_ Self| -> BTreeMap<String, Value> { mapping.0.iter().cloned().collect() };
        self.len() == other.len() && sorted(self) == sorted(other)
    }
}

impl Eq for Mapping {}

impl<'a> IntoIterator for &'a Mapping {
    type Item = (&'a str, &'a Value);
    type IntoIter = std::iter::Map<
        std::slice::Iter<'a, (String, Value)>,
        fn(&'a (String, Value)) -> (&'a str, &'a Value),
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().map(|(key, value)| (key.as_str(), value))
    }
}

impl Value {
    /// The JSON form an answer carries. A timestamp keeps the shape the original's tagged value has there: an object,
    /// which an answer leaves out.
    #[must_use]
    pub fn to_json(&self) -> sr_json::Value {
        use sr_json::Value as Json;
        match self {
            Self::Null => Json::Null,
            Self::Bool(value) => Json::Bool(*value),
            Self::Number(number) => Json::Number(*number),
            Self::String(text) => Json::String(text.clone()),
            Self::Sequence(items) => Json::Array(items.iter().map(Self::to_json).collect()),
            Self::Mapping(mapping) => Json::Object(
                mapping
                    .iter()
                    .map(|(key, value)| (key.to_owned(), value.to_json()))
                    .collect(),
            ),
            Self::Timestamp(text) => Json::Object(
                [("!timestamp".to_owned(), Json::String(text.clone()))]
                    .into_iter()
                    .collect(),
            ),
        }
    }
}
