/// A number, of the kind `serde_json` keeps it in: an integer from 0 that fits `u64`, a negative one that fits
/// `i64`, and a float otherwise. A float is finite.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Number(Repr);

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Repr {
    Unsigned(u64),
    Negative(i64),
    Float(f64),
}

// a float is finite, so equality is total
impl Eq for Number {}

impl Number {
    /// A float; `None` for a NaN or an infinity.
    #[must_use]
    pub fn from_f64(value: f64) -> Option<Self> {
        if value.is_finite() {
            Some(Self(Repr::Float(value)))
        } else {
            None
        }
    }

    /// The number a JSON number text stands for; `None` when it is past the range of a float. The text is one that
    /// [`Reader`](crate::Reader) gave.
    #[must_use]
    pub fn from_text(text: &str) -> Option<Self> {
        if !text.contains(['.', 'e', 'E']) {
            if text.starts_with('-') {
                // `-0` stays a float, which keeps its sign
                match text.parse::<i64>() {
                    Ok(value) if value < 0 => return Some(Self(Repr::Negative(value))),
                    _ => {}
                }
            } else if let Ok(value) = text.parse::<u64>() {
                return Some(Self(Repr::Unsigned(value)));
            }
        }
        match text.parse::<f64>() {
            Ok(value) => Self::from_f64(value),
            Err(_) => None,
        }
    }

    /// The value, if it is an integer from 0.
    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        match self.0 {
            Repr::Unsigned(value) => Some(value),
            Repr::Negative(_) | Repr::Float(_) => None,
        }
    }

    /// The value, if it is an integer that fits `i64`.
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        match self.0 {
            Repr::Unsigned(value) => i64::try_from(value).ok(),
            Repr::Negative(value) => Some(value),
            Repr::Float(_) => None,
        }
    }

    /// The value as the nearest float.
    #[must_use]
    pub fn as_f64(&self) -> f64 {
        match self.0 {
            Repr::Unsigned(value) => value as f64,
            Repr::Negative(value) => value as f64,
            Repr::Float(value) => value,
        }
    }

    /// Whether the number is kept as a float.
    #[must_use]
    pub fn is_f64(&self) -> bool {
        matches!(self.0, Repr::Float(_))
    }

    pub(crate) fn repr(self) -> Repr {
        self.0
    }
}

impl From<u64> for Number {
    fn from(value: u64) -> Self {
        Self(Repr::Unsigned(value))
    }
}

impl From<i64> for Number {
    fn from(value: i64) -> Self {
        match u64::try_from(value) {
            Ok(unsigned) => Self(Repr::Unsigned(unsigned)),
            Err(_) => Self(Repr::Negative(value)),
        }
    }
}
