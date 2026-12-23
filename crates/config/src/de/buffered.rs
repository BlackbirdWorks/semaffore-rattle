//! The two sources of nodes that are not the tree: a node buffered to be read a second time (the connections and the
//! admin keys), and a free value (an exporter).

use super::{Any, De, ReadError, Shape, Values};
use crate::value::{Mapping, Value};

/// A buffered node.
#[derive(Debug)]
pub(crate) enum Content {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(String),
    Time,
    Seq(Vec<Content>),
    Map(Vec<(String, Content)>),
}

/// Buffer a node. A timestamp is met in metadata alone, which is never buffered.
pub(crate) fn content<D: De>(node: D) -> Result<Content, ReadError> {
    Ok(match node.any()? {
        Any::Null => Content::Null,
        Any::Bool(b) => Content::Bool(b),
        Any::Int(n) => Content::Int(n),
        Any::Uint(n) => Content::Uint(n),
        Any::Float(f) => Content::Float(f),
        Any::Str(text) | Any::Stamp(text) => Content::Str(text),
        Any::Time => Content::Time,
        Any::Seq => {
            let mut all = Vec::new();
            node.items(&mut |item| {
                all.push(content(item)?);
                Ok(())
            })?;
            Content::Seq(all)
        }
        Any::Map(map) => {
            let mut all = Vec::new();
            node.each(
                map,
                Values::Plain,
                |_| Ok(()),
                |(), key, item| {
                    all.push((key.to_owned(), content(item)?));
                    Ok(())
                },
            )?;
            Content::Map(all)
        }
    })
}

impl<'a> De for &'a Content {
    type Map = &'a [(String, Content)];

    fn any(self) -> Result<Any<Self::Map>, ReadError> {
        Ok(match self {
            Content::Null => Any::Null,
            Content::Bool(b) => Any::Bool(*b),
            Content::Int(n) => Any::Int(*n),
            Content::Uint(n) => Any::Uint(*n),
            Content::Float(f) => Any::Float(*f),
            Content::Str(text) => Any::Str(text.clone()),
            Content::Time => Any::Time,
            Content::Seq(_) => Any::Seq,
            Content::Map(map) => Any::Map(map.as_slice()),
        })
    }

    fn items(self, item: &mut dyn FnMut(Self) -> Result<(), ReadError>) -> Result<(), ReadError> {
        match self {
            Content::Seq(items) => items.iter().try_for_each(item),
            _ => Ok(()),
        }
    }

    fn each<K>(
        self,
        map: Self::Map,
        _values: Values,
        mut key: impl FnMut(&str) -> Result<K, ReadError>,
        mut value: impl FnMut(K, &str, Self) -> Result<(), ReadError>,
    ) -> Result<(), ReadError> {
        for (name, item) in map {
            let known = key(name)?;
            value(known, name, item)?;
        }
        Ok(())
    }

    fn option(self) -> Result<Option<Self>, ReadError> {
        Ok((!matches!(self, Content::Null)).then_some(self))
    }

    fn string(self) -> Result<String, ReadError> {
        match self {
            Content::Str(text) => Ok(text.clone()),
            _ => Err(ReadError::expected("a string")),
        }
    }

    fn boolean(self) -> Result<bool, ReadError> {
        match self {
            Content::Bool(b) => Ok(*b),
            _ => Err(ReadError::expected("a boolean")),
        }
    }

    fn float(self) -> Result<f64, ReadError> {
        match self {
            Content::Float(f) => Ok(*f),
            Content::Int(n) => Ok(sr_json::Number::from(*n).as_f64()),
            Content::Uint(n) => Ok(sr_json::Number::from(*n).as_f64()),
            _ => Err(ReadError::expected("f64")),
        }
    }

    fn int(self) -> Result<i64, ReadError> {
        match self {
            Content::Int(n) => Ok(*n),
            Content::Uint(n) => i64::try_from(*n).map_err(|_| ReadError::expected("i64")),
            _ => Err(ReadError::expected("i64")),
        }
    }

    fn seq(self) -> Result<(), ReadError> {
        match self {
            Content::Seq(_) => Ok(()),
            _ => Err(ReadError::expected("a sequence")),
        }
    }

    fn map(self, _values: Values) -> Result<Self::Map, ReadError> {
        match self {
            Content::Map(map) => Ok(map),
            _ => Err(ReadError::expected("a map")),
        }
    }

    fn fields(self, name: &str) -> Result<Shape<Self::Map>, ReadError> {
        match self {
            Content::Map(map) => Ok(Shape::Map(map)),
            Content::Seq(_) => Ok(Shape::Seq),
            _ => Err(ReadError::expected(&format!("struct {name}"))),
        }
    }

    fn variant(self, _name: &str) -> Result<String, ReadError> {
        match self {
            Content::Str(text) => Ok(text.clone()),
            Content::Map(map) => match map.as_slice() {
                [(key, Content::Null)] => Ok(key.clone()),
                [_] => Err(ReadError::expected("unit")),
                _ => Err(ReadError::expected("map with a single key")),
            },
            _ => Err(ReadError::expected("string or map")),
        }
    }
}

impl<'a> De for &'a Value {
    type Map = Option<&'a Mapping>;

    fn any(self) -> Result<Any<Self::Map>, ReadError> {
        Ok(match self {
            Value::Null => Any::Null,
            Value::Bool(b) => Any::Bool(*b),
            Value::Number(n) => {
                if n.is_f64() {
                    Any::Float(n.as_f64())
                } else if let Some(i) = n.as_i64() {
                    Any::Int(i)
                } else {
                    n.as_u64().map_or_else(|| Any::Float(n.as_f64()), Any::Uint)
                }
            }
            Value::String(text) => Any::Str(text.clone()),
            Value::Timestamp(text) => Any::Stamp(text.clone()),
            Value::Sequence(_) => Any::Seq,
            Value::Mapping(map) => Any::Map(Some(map)),
        })
    }

    fn items(self, item: &mut dyn FnMut(Self) -> Result<(), ReadError>) -> Result<(), ReadError> {
        match self {
            Value::Sequence(items) => items.iter().try_for_each(item),
            _ => Ok(()),
        }
    }

    fn each<K>(
        self,
        map: Self::Map,
        _values: Values,
        mut key: impl FnMut(&str) -> Result<K, ReadError>,
        mut value: impl FnMut(K, &str, Self) -> Result<(), ReadError>,
    ) -> Result<(), ReadError> {
        for (name, item) in map.into_iter().flat_map(Mapping::iter) {
            let known = key(name)?;
            value(known, name, item)?;
        }
        Ok(())
    }

    fn option(self) -> Result<Option<Self>, ReadError> {
        Ok((!self.is_null()).then_some(self))
    }

    fn string(self) -> Result<String, ReadError> {
        self.as_str()
            .map(str::to_owned)
            .ok_or_else(|| ReadError::expected("a string"))
    }

    fn boolean(self) -> Result<bool, ReadError> {
        self.as_bool()
            .ok_or_else(|| ReadError::expected("a boolean"))
    }

    fn float(self) -> Result<f64, ReadError> {
        self.as_f64().ok_or_else(|| ReadError::expected("f64"))
    }

    fn int(self) -> Result<i64, ReadError> {
        self.as_i64().ok_or_else(|| ReadError::expected("i64"))
    }

    fn seq(self) -> Result<(), ReadError> {
        match self {
            Value::Sequence(_) | Value::Null => Ok(()),
            _ => Err(ReadError::expected("a sequence")),
        }
    }

    fn map(self, _values: Values) -> Result<Self::Map, ReadError> {
        match self {
            Value::Mapping(map) => Ok(Some(map)),
            Value::Null => Ok(None),
            _ => Err(ReadError::expected("a map")),
        }
    }

    fn fields(self, name: &str) -> Result<Shape<Self::Map>, ReadError> {
        match self {
            Value::Mapping(map) => Ok(Shape::Map(Some(map))),
            Value::Null => Ok(Shape::Map(None)),
            _ => Err(ReadError::expected(&format!("struct {name}"))),
        }
    }

    fn variant(self, _name: &str) -> Result<String, ReadError> {
        self.as_str()
            .map(str::to_owned)
            .ok_or_else(|| ReadError::expected("a Value::Tagged enum"))
    }
}
