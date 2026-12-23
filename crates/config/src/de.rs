//! Typed reading of a document: what the derived readers of the original did over its tree, its buffered values and its
//! free values. A source of nodes implements [`De`]; the functions below read structs, enums and free values from it
//! with the same accepted keys, defaults and error texts.

use std::collections::BTreeMap;

use crate::value::{Mapping, Number, Value};

mod buffered;

pub(crate) use buffered::{content, Content};

/// Why a document is not read: a reason of the Go reader, or the text of a decode failure.
#[derive(Debug)]
pub(crate) enum ReadError {
    Reason(&'static str),
    Decode(String),
    /// An error with the place the reader found it: the line of the node, the path to it and the flag it lies in.
    Marked(Box<Marked>),
}

#[derive(Debug)]
pub(crate) struct Marked {
    pub(crate) error: ReadError,
    pub(crate) at: Option<(usize, usize)>,
    /// The steps of the path, innermost first.
    pub(crate) path: Vec<String>,
    pub(crate) flag: Option<String>,
}

impl ReadError {
    pub(crate) fn marked(self) -> Marked {
        match self {
            Self::Marked(marked) => *marked,
            error @ (Self::Reason(_) | Self::Decode(_)) => Marked {
                error,
                at: None,
                path: Vec::new(),
                flag: None,
            },
        }
    }

    /// The error at `place`, unless it already has that of a deeper node.
    pub(crate) fn at(self, place: (usize, usize)) -> Self {
        let mut marked = self.marked();
        marked.at = marked.at.or(Some(place));
        Self::Marked(Box::new(marked))
    }

    /// The error one step further out: the key or index that led to the node.
    pub(crate) fn through(self, step: String) -> Self {
        let mut marked = self.marked();
        marked.path.push(step);
        Self::Marked(Box::new(marked))
    }

    /// The error inside the flag `key`; the first (innermost) flag wins.
    pub(crate) fn in_flag(self, key: &str) -> Self {
        let mut marked = self.marked();
        if marked.flag.is_none() {
            marked.flag = Some(key.to_owned());
        }
        Self::Marked(Box::new(marked))
    }

    /// A node of another type than the one `expected`.
    pub(crate) fn expected(expected: &str) -> Self {
        Self::Decode(format!("invalid type, expected {expected}"))
    }

    pub(crate) fn text(text: impl Into<String>) -> Self {
        Self::Decode(text.into())
    }
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reason(reason) => f.write_str(reason),
            Self::Decode(text) => f.write_str(text),
            Self::Marked(marked) => marked.error.fmt(f),
        }
    }
}

/// What a node holds, as a reader of any value sees it.
pub(crate) enum Any<M> {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(String),
    /// A date of the bootstrap file, which no field takes.
    Time,
    /// A timestamp of a metadata value.
    Stamp(String),
    Seq,
    Map(M),
}

/// What the values of a map are, for the scalars that read differently there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Values {
    /// Any other value.
    Plain,
    /// A variation value: a timestamp or an unsigned integer is refused as a whole value.
    Variation,
    /// A metadata value: a timestamp is not a string (the answer leaves it out, as semaphore's does).
    Metadata,
    /// A value of the context enrichment: read as any other one, but its map takes a null key.
    Enrichment,
}

/// What a struct is read from: its keys, or its fields by position.
pub(crate) enum Shape<M> {
    Map(M),
    Seq,
}

/// One node of a document.
pub(crate) trait De: Copy {
    /// The entries of a mapping.
    type Map;

    fn any(self) -> Result<Any<Self::Map>, ReadError>;
    /// Hand each item of a list to `item`; only after [`De::any`], [`De::seq`] or [`De::fields`] found one.
    fn items(self, item: &mut dyn FnMut(Self) -> Result<(), ReadError>) -> Result<(), ReadError>;
    /// Hand each entry of a mapping to `key` and then `value`: a fault of the first is at the key.
    fn each<K>(
        self,
        map: Self::Map,
        values: Values,
        key: impl FnMut(&str) -> Result<K, ReadError>,
        value: impl FnMut(K, &str, Self) -> Result<(), ReadError>,
    ) -> Result<(), ReadError>;
    /// The node, unless it is a null.
    fn option(self) -> Result<Option<Self>, ReadError>;
    fn string(self) -> Result<String, ReadError>;
    fn boolean(self) -> Result<bool, ReadError>;
    fn float(self) -> Result<f64, ReadError>;
    fn int(self) -> Result<i64, ReadError>;
    /// A list, to be walked with [`De::items`].
    fn seq(self) -> Result<(), ReadError>;
    /// A mapping.
    fn map(self, values: Values) -> Result<Self::Map, ReadError>;
    /// The mapping or list of the struct `name`.
    fn fields(self, name: &str) -> Result<Shape<Self::Map>, ReadError>;
    /// The text of a variant of the enum `name`.
    fn variant(self, name: &str) -> Result<String, ReadError>;
    /// A string and nothing else (a segment member).
    fn member(self) -> Result<String, ReadError> {
        self.string()
    }
    /// The value of a key no field knows.
    fn ignored(self) {}
    /// Read with every scalar taken for a key of a free value below this node.
    fn any_keyed<T>(self, read: impl FnOnce(Self) -> Result<T, ReadError>) -> Result<T, ReadError> {
        read(self)
    }
    /// Whether this is a list or a map, told without reading what is in it.
    fn collection(self) -> bool {
        matches!(self.any(), Ok(Any::Seq | Any::Map(_)))
    }
    /// Refuse a block that `yaml.v3` does not decode.
    fn block(self) -> Result<(), ReadError> {
        Ok(())
    }
}

/// The keys of a struct: each name, and whether a list may end before it.
pub(crate) type Fields = [(&'static str, bool)];

fn one_of(names: &[&str]) -> String {
    let quoted: Vec<String> = names.iter().map(|name| format!("`{name}`")).collect();
    match quoted.as_slice() {
        [one] => one.clone(),
        [first, second] => format!("{first} or {second}"),
        _ => format!("one of {}", quoted.join(", ")),
    }
}

/// The error for a required key that is not there.
pub(crate) fn missing(name: &str) -> ReadError {
    ReadError::text(format!("missing field `{name}`"))
}

/// Read the struct `name`: `set` gets each known key by its index in `fields`. An unknown key is an error when `deny`,
/// else it is noted.
pub(crate) fn read_struct<D: De>(
    node: D,
    name: &str,
    fields: &Fields,
    deny: bool,
    mut set: impl FnMut(usize, D) -> Result<(), ReadError>,
) -> Result<(), ReadError> {
    match node.fields(name)? {
        Shape::Map(map) => node.each(
            map,
            Values::Plain,
            |key| {
                let at = fields.iter().position(|(field, _)| *field == key);
                if at.is_none() && deny {
                    let names: Vec<&str> = fields.iter().map(|(field, _)| *field).collect();
                    return Err(ReadError::text(format!(
                        "unknown field `{key}`, expected {}",
                        one_of(&names)
                    )));
                }
                Ok(at)
            },
            |at, _, value| match at {
                Some(at) => set(at, value),
                None => {
                    value.ignored();
                    Ok(())
                }
            },
        ),
        Shape::Seq => {
            let mut next = 0_usize;
            node.items(&mut |item| {
                if next >= fields.len() {
                    next = next.saturating_add(1);
                    return Ok(());
                }
                let at = next;
                next = next.saturating_add(1);
                set(at, item)
            })?;
            if next > fields.len() {
                return Err(ReadError::expected(&format!(
                    "{} elements in sequence",
                    fields.len()
                )));
            }
            if fields.iter().skip(next).any(|(_, default)| !default) {
                return Err(ReadError::expected(&format!(
                    "struct {name} with {} elements",
                    fields.len()
                )));
            }
            Ok(())
        }
    }
}

/// Read a unit enum from its `table` of accepted names.
pub(crate) fn read_enum<D: De, T: Copy>(
    node: D,
    name: &str,
    table: &[(&str, T)],
) -> Result<T, ReadError> {
    let text = node.variant(name)?;
    variant_of(&text, table)
}

pub(crate) fn variant_of<T: Copy>(text: &str, table: &[(&str, T)]) -> Result<T, ReadError> {
    table
        .iter()
        .find(|(known, _)| *known == text)
        .map(|(_, value)| *value)
        .ok_or_else(|| {
            let names: Vec<&str> = table.iter().map(|(known, _)| *known).collect();
            ReadError::text(format!(
                "unknown variant `{text}`, expected {}",
                one_of(&names)
            ))
        })
}

/// `Option<T>`: a null is none.
pub(crate) fn optional<D: De, T>(
    node: D,
    read: impl FnOnce(D) -> Result<T, ReadError>,
) -> Result<Option<T>, ReadError> {
    node.option()?.map(read).transpose()
}

/// `Vec<T>`.
pub(crate) fn list<D: De, T>(
    node: D,
    mut read: impl FnMut(D) -> Result<T, ReadError>,
) -> Result<Vec<T>, ReadError> {
    node.seq()?;
    let mut all = Vec::new();
    node.items(&mut |item| {
        all.push(read(item)?);
        Ok(())
    })?;
    Ok(all)
}

/// The entries of an already found mapping, in a map by name.
pub(crate) fn entries<D: De, T>(
    node: D,
    map: D::Map,
    values: Values,
    mut read: impl FnMut(&str, D) -> Result<T, ReadError>,
) -> Result<BTreeMap<String, T>, ReadError> {
    let mut all = BTreeMap::new();
    node.each(
        map,
        values,
        |_| Ok(()),
        |(), key, value| {
            all.insert(key.to_owned(), read(key, value)?);
            Ok(())
        },
    )?;
    Ok(all)
}

/// `BTreeMap<String, T>`.
pub(crate) fn named<D: De, T>(
    node: D,
    values: Values,
    mut read: impl FnMut(D) -> Result<T, ReadError>,
) -> Result<BTreeMap<String, T>, ReadError> {
    let map = node.map(values)?;
    entries(node, map, values, |_, value| read(value))
}

/// A free value.
pub(crate) fn value<D: De>(node: D) -> Result<Value, ReadError> {
    Ok(match node.any()? {
        Any::Null => Value::Null,
        Any::Bool(b) => Value::Bool(b),
        Any::Int(n) => Value::Number(Number::from(n)),
        Any::Uint(n) => Value::Number(Number::from(n)),
        // no float that is not finite reaches here
        Any::Float(f) => Number::from_f64(f).map_or(Value::Null, Value::Number),
        Any::Str(text) => Value::String(text),
        Any::Time => return Err(ReadError::expected("any YAML value")),
        Any::Stamp(text) => Value::Timestamp(text),
        Any::Seq => {
            let mut all = Vec::new();
            node.items(&mut |item| {
                all.push(value(item)?);
                Ok(())
            })?;
            Value::Sequence(all)
        }
        Any::Map(map) => {
            let mut all = Vec::new();
            node.each(
                map,
                Values::Plain,
                |_| Ok(()),
                |(), key, item| {
                    all.push((key.to_owned(), value(item)?));
                    Ok(())
                },
            )?;
            Value::Mapping(Mapping::from_unique(all))
        }
    })
}

/// A string written as a string: semaphore's reader does not turn a number or a boolean into one (`tagMatches`).
pub(crate) fn strict_string<D: De>(node: D) -> Result<String, ReadError> {
    match node.any()? {
        Any::Str(text) => Ok(text),
        _ => Err(ReadError::expected("a string")),
    }
}
