use std::collections::BTreeMap;

use crate::{Error, ErrorKind, Event, Number, Reader};

/// The members of an object, sorted by name.
pub type Map = BTreeMap<String, Value>;

/// Any JSON value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Value {
    /// `null`
    #[default]
    Null,
    /// `true` or `false`
    Bool(bool),
    /// A number.
    Number(Number),
    /// A string.
    String(String),
    /// An array.
    Array(Vec<Value>),
    /// An object.
    Object(Map),
}

/// A container that is being read.
enum Open {
    Array(Vec<Value>),
    Object(Map, String),
}

/// Read one JSON value, as `serde_json::from_slice` does: of two members with one name the last wins.
///
/// # Errors
/// [`Error`] when the text is not one JSON value, nests 128 deep or holds a number past the range of a float.
pub fn parse(text: &[u8]) -> Result<Value, Error> {
    let mut reader = Reader::new(text);
    let mut open = Vec::new();
    let mut root = Value::Null;
    while let Some(event) = reader.next_event()? {
        let value = match event {
            Event::BeginArray => {
                open.push(Open::Array(Vec::new()));
                continue;
            }
            Event::BeginObject => {
                open.push(Open::Object(Map::new(), String::new()));
                continue;
            }
            Event::Key(name) => {
                if let Some(Open::Object(_, pending)) = open.last_mut() {
                    *pending = name;
                }
                continue;
            }
            Event::EndArray | Event::EndObject => match open.pop() {
                Some(Open::Array(items)) => Value::Array(items),
                Some(Open::Object(members, _)) => Value::Object(members),
                None => continue,
            },
            Event::String(text) => Value::String(text),
            // the reader has refused a number that has no value
            Event::Number(written) => Number::from_text(written)
                .map(Value::Number)
                .ok_or_else(|| Error::at(ErrorKind::NumberOutOfRange, text, text.len()))?,
            Event::Bool(value) => Value::Bool(value),
            Event::Null => Value::Null,
        };
        match open.last_mut() {
            Some(Open::Array(items)) => items.push(value),
            Some(Open::Object(members, name)) => {
                members.insert(std::mem::take(name), value);
            }
            None => root = value,
        }
    }
    Ok(root)
}
