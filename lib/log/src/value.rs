use std::fmt;

/// The text that stands for a secret.
const REDACTED: &str = "[redacted]";

/// A field value, rendered when the line is made.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// A string: quoted in the text form, as `tracing` writes a `&str`.
    Str(String),
    /// A formatted value (`%` or `?` of `tracing`): as it is in the text form.
    Shown(String),
    /// A signed integer.
    I64(i64),
    /// An unsigned integer.
    U64(u64),
    /// A float.
    F64(f64),
    /// A boolean.
    Bool(bool),
}

impl Value {
    /// The `Display` text of `value`.
    #[must_use]
    pub fn display(value: impl fmt::Display) -> Self {
        Self::Shown(value.to_string())
    }

    /// The `Debug` text of `value`.
    #[must_use]
    pub fn debug(value: &impl fmt::Debug) -> Self {
        Self::Shown(format!("{value:?}"))
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Str(value.to_owned())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::I64(value)
    }
}

impl From<u64> for Value {
    fn from(value: u64) -> Self {
        Self::U64(value)
    }
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Self::U64(u64::from(value))
    }
}

impl From<usize> for Value {
    fn from(value: usize) -> Self {
        // no target of the relay has a `usize` of more than 64 bits
        Self::U64(u64::try_from(value).unwrap_or(u64::MAX))
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::F64(value)
    }
}

/// A value that never prints: `Debug`, `Display` and a log field all say `[redacted]`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Sensitive<T>(T);

impl<T> Sensitive<T> {
    /// Hold `value`.
    #[must_use]
    pub fn new(value: T) -> Self {
        Self(value)
    }

    /// The value, for the one place that uses it.
    #[must_use]
    pub fn expose(&self) -> &T {
        &self.0
    }
}

impl<T> fmt::Debug for Sensitive<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl<T> fmt::Display for Sensitive<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl<T> From<&Sensitive<T>> for Value {
    fn from(_: &Sensitive<T>) -> Self {
        Self::Shown(REDACTED.to_owned())
    }
}
