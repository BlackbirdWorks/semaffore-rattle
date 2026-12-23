//! A JSON text into the tree the YAML events build, as semaphore's `jsonTree` does (`flagspec`): semaphore reads a
//! document that is one JSON value with its JSON reader whatever the file is called, and that reader takes lone
//! surrogates in strings (each becomes U+FFFD, as in Go) and keeps the written text of a number. Reading and checking
//! the text is the work of `sr_json`.

use sr_json::{Event, Reader};

use super::{Id, Node, Scalar, ScalarStyle, Tree, TOO_BIG};
use crate::error::{ConfigError, ReadFault};

/// `maxDepth` of `flagspec`: the root is at depth 0.
const MAX_DEPTH: usize = 200;

/// Whether `text` is one JSON value (`validJSON`).
pub(in crate::flags) fn is_json(text: &str) -> bool {
    sr_json::is_json(text.as_bytes())
}

const fn refused() -> ConfigError {
    ConfigError::Read(ReadFault::Decode { line: None })
}

/// An object or array that is still open.
enum Open {
    /// The members in the order written, a repeated name included: the tree reader refuses it, as Go does.
    Object(Vec<(Id, Id)>, Option<Id>),
    Array(Vec<Id>),
}

impl Tree {
    /// Read a text that [`is_json`] accepted.
    ///
    /// # Errors
    /// A number out of the range of a float, or a value nested deeper than semaphore walks.
    pub(in crate::flags) fn parse_json(text: &str) -> Result<Self, ConfigError> {
        let mut tree = Self::empty();
        let mut reader = Reader::syntax(text.as_bytes());
        let mut open: Vec<Open> = Vec::new();
        while let Some(event) = reader.next_event().map_err(|_| refused())? {
            let node = match event {
                Event::Key(name) => {
                    let key = tree.add(scalar("!!str", name, ScalarStyle::DoubleQuoted), (0, 0));
                    if let Some(Open::Object(_, pending)) = open.last_mut() {
                        *pending = Some(key);
                    }
                    continue;
                }
                Event::EndObject | Event::EndArray => match open.pop() {
                    Some(Open::Object(pairs, _)) => Node::Map(pairs, None),
                    Some(Open::Array(ids)) => Node::Seq(ids, None),
                    None => return Err(refused()),
                },
                Event::BeginObject | Event::BeginArray if open.len() > MAX_DEPTH => {
                    return Err(ConfigError::invalid("variations", TOO_BIG));
                }
                Event::BeginObject => {
                    open.push(Open::Object(Vec::new(), None));
                    continue;
                }
                Event::BeginArray => {
                    open.push(Open::Array(Vec::new()));
                    continue;
                }
                _ if open.len() > MAX_DEPTH => {
                    return Err(ConfigError::invalid("variations", TOO_BIG));
                }
                Event::String(text) => scalar("!!str", text, ScalarStyle::DoubleQuoted),
                Event::Bool(b) => scalar("!!bool", b.to_string(), ScalarStyle::Plain),
                Event::Null => scalar("!!null", "null".to_owned(), ScalarStyle::Plain),
                Event::Number(written) => number(written)?,
            };
            let id = tree.add(node, (0, 0));
            match open.last_mut() {
                None => tree.root = Some(id),
                Some(Open::Array(ids)) => ids.push(id),
                Some(Open::Object(pairs, pending)) => {
                    if let Some(key) = pending.take() {
                        pairs.push((key, id));
                    }
                }
            }
        }
        Ok(tree)
    }
}

fn scalar(tag: &str, text: String, style: ScalarStyle) -> Node {
    Node::Scalar(Scalar {
        text,
        style,
        tag: Some(tag.to_owned()),
    })
}

/// `jsonNumber`: without a fraction or an exponent an integer while it fits 64 bits, else a float, which must be finite.
fn number(written: &str) -> Result<Node, ConfigError> {
    let whole = !written.contains(['.', 'e', 'E'])
        && (written.parse::<i64>().is_ok() || written.parse::<u64>().is_ok());
    if whole {
        return Ok(scalar("!!int", written.to_owned(), ScalarStyle::Plain));
    }
    if !written.parse::<f64>().is_ok_and(f64::is_finite) {
        return Err(refused());
    }
    Ok(scalar("!!float", written.to_owned(), ScalarStyle::Plain))
}
