use crate::{ServerError, Value};

/// A reply that is not of the shape its command answers with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyError {
    /// The server refused the command.
    Server(ServerError),
    /// Another type of value.
    Mismatch {
        /// The type asked for.
        expected: &'static str,
        /// The type received.
        got: &'static str,
    },
    /// Another number of elements.
    Length {
        /// The number asked for.
        expected: usize,
        /// The number received.
        got: usize,
    },
}

impl std::fmt::Display for ReplyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Server(error) => error.fmt(f),
            Self::Mismatch { expected, got } => {
                write!(f, "expected a {expected} reply, got {got}")
            }
            Self::Length { expected, got } => {
                write!(f, "expected {expected} elements, got {got}")
            }
        }
    }
}

impl std::error::Error for ReplyError {}

impl Value {
    const fn name(&self) -> &'static str {
        match self {
            Self::Simple(_) => "simple string",
            Self::Error(_) => "error",
            Self::Integer(_) => "integer",
            Self::Bulk(_) => "bulk",
            Self::Null => "null",
            Self::Boolean(_) => "boolean",
            Self::Double(_) => "double",
            Self::BigNumber(_) => "big number",
            Self::Verbatim { .. } => "verbatim string",
            Self::Array(_) => "array",
            Self::Map(_) => "map",
            Self::Set(_) => "set",
            Self::Push(_) => "push",
        }
    }

    fn mismatch(&self, expected: &'static str) -> ReplyError {
        match self {
            Self::Error(text) => ReplyError::Server(ServerError::parse(text)),
            other => ReplyError::Mismatch {
                expected,
                got: other.name(),
            },
        }
    }

    /// An integer.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_integer(&self) -> Result<i64, ReplyError> {
        match self {
            Self::Integer(number) => Ok(*number),
            other => Err(other.mismatch("integer")),
        }
    }

    /// The bytes of a bulk, simple or verbatim string.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_bytes(&self) -> Result<&[u8], ReplyError> {
        match self {
            Self::Bulk(data) | Self::Simple(data) | Self::Verbatim { data, .. } => Ok(data),
            other => Err(other.mismatch("bulk")),
        }
    }

    /// Like [`Self::as_bytes`], with `None` for a null.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_optional_bytes(&self) -> Result<Option<&[u8]>, ReplyError> {
        match self {
            Self::Null => Ok(None),
            other => other.as_bytes().map(Some),
        }
    }

    /// `0`, `1` or a boolean.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_flag(&self) -> Result<bool, ReplyError> {
        match self {
            Self::Integer(0) => Ok(false),
            Self::Integer(1) => Ok(true),
            Self::Boolean(flag) => Ok(*flag),
            other => Err(other.mismatch("flag")),
        }
    }

    /// The elements of an array or a set.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_items(&self) -> Result<&[Value], ReplyError> {
        match self {
            Self::Array(items) | Self::Set(items) => Ok(items),
            other => Err(other.mismatch("array")),
        }
    }

    /// Exactly `expected` flags, as `SMISMEMBER` answers.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_flags(&self, expected: usize) -> Result<Vec<bool>, ReplyError> {
        let items = self.as_items()?;
        if items.len() != expected {
            return Err(ReplyError::Length {
                expected,
                got: items.len(),
            });
        }
        items.iter().map(Self::as_flag).collect()
    }

    /// The elements of an array or a set, all integers.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn as_integers(&self) -> Result<Vec<i64>, ReplyError> {
        self.as_items()?.iter().map(Self::as_integer).collect()
    }

    /// The value of a string key in a map, or in the flat array of pairs that RESP2 sends for one.
    ///
    /// # Errors
    /// [`ReplyError`].
    pub fn map_get(&self, key: &[u8]) -> Result<Option<&Value>, ReplyError> {
        let is_key = |value: &Value| value.as_bytes().is_ok_and(|bytes| bytes == key);
        match self {
            Self::Map(pairs) => Ok(pairs.iter().find(|(k, _)| is_key(k)).map(|(_, v)| v)),
            Self::Array(items) if items.len() % 2 == 0 => {
                let mut items = items.iter();
                while let (Some(k), Some(v)) = (items.next(), items.next()) {
                    if is_key(k) {
                        return Ok(Some(v));
                    }
                }
                Ok(None)
            }
            other => Err(other.mismatch("map")),
        }
    }
}
