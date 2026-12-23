use std::fmt::Write as _;

use crate::number::Repr;
use crate::{float, Number, Value};

/// Whose bytes a [`Writer`] writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Style {
    /// `serde_json::to_vec`.
    Compact,
    /// Go's `json.Marshal`: an integral float has no `.0`, exponents start at 1e21 and 1e-7, and `<`, `>`, `&`,
    /// U+2028 and U+2029 are escaped.
    Go,
}

/// Compact JSON written piece by piece. The writer places the commas; the caller pairs each begin with its end and
/// writes a key before each member of an object.
#[derive(Debug, Clone)]
pub struct Writer {
    out: String,
    style: Style,
    comma: bool,
}

/// `value` as `serde_json::to_string` writes it.
#[must_use]
pub fn to_string(value: &Value) -> String {
    let mut writer = Writer::new(Style::Compact);
    writer.value(value);
    writer.out
}

/// `value` as `serde_json::to_vec` writes it.
#[must_use]
pub fn to_vec(value: &Value) -> Vec<u8> {
    to_string(value).into_bytes()
}

/// `value` as Go's `json.Marshal` writes it, without the final newline of an `Encoder`.
#[must_use]
pub fn to_go_vec(value: &Value) -> Vec<u8> {
    let mut writer = Writer::new(Style::Go);
    writer.value(value);
    writer.finish()
}

impl Writer {
    /// An empty writer.
    #[must_use]
    pub fn new(style: Style) -> Self {
        Self::with_capacity(style, 256)
    }

    /// An empty writer with room for `capacity` bytes, so a large body is not copied while it grows.
    #[must_use]
    pub fn with_capacity(style: Style, capacity: usize) -> Self {
        Self {
            out: String::with_capacity(capacity),
            style,
            comma: false,
        }
    }

    /// The bytes written.
    #[must_use]
    pub fn finish(self) -> Vec<u8> {
        self.out.into_bytes()
    }

    /// `{`
    pub fn begin_object(&mut self) {
        self.open('{');
    }

    /// `}`
    pub fn end_object(&mut self) {
        self.close('}');
    }

    /// `[`
    pub fn begin_array(&mut self) {
        self.open('[');
    }

    /// `]`
    pub fn end_array(&mut self) {
        self.close(']');
    }

    /// The name of the next member.
    pub fn key(&mut self, name: &str) {
        self.string(name);
        self.out.push(':');
        self.comma = false;
    }

    /// A string.
    pub fn string(&mut self, text: &str) {
        self.separate();
        self.quoted(text);
    }

    /// `true` or `false`
    pub fn bool(&mut self, value: bool) {
        self.separate();
        self.out.push_str(if value { "true" } else { "false" });
    }

    /// `null`
    pub fn null(&mut self) {
        self.separate();
        self.out.push_str("null");
    }

    /// A number.
    pub fn number(&mut self, number: Number) {
        match number.repr() {
            // writing into a `String` cannot fail
            Repr::Unsigned(value) => {
                self.separate();
                let _ = write!(self.out, "{value}");
            }
            Repr::Negative(value) => {
                self.separate();
                let _ = write!(self.out, "{value}");
            }
            Repr::Float(value) => self.f64(value),
        }
    }

    /// A float; a NaN or an infinity is `null`.
    pub fn f64(&mut self, value: f64) {
        if !value.is_finite() {
            self.null();
            return;
        }
        self.separate();
        match self.style {
            // the fixed forms of `serde_json` and of Go's `floatEncoder`
            Style::Compact => float::push(&mut self.out, value, -5..=15, true),
            Style::Go => float::push(&mut self.out, value, -6..=20, false),
        }
    }

    /// A whole value. The depth of its recursion is that of the value, which [`parse`](crate::parse) bounds.
    pub fn value(&mut self, value: &Value) {
        match value {
            Value::Null => self.null(),
            Value::Bool(value) => self.bool(*value),
            Value::Number(number) => self.number(*number),
            Value::String(text) => self.string(text),
            Value::Array(items) => {
                self.begin_array();
                for item in items {
                    self.value(item);
                }
                self.end_array();
            }
            Value::Object(members) => {
                self.begin_object();
                for (name, member) in members {
                    self.key(name);
                    self.value(member);
                }
                self.end_object();
            }
        }
    }

    fn separate(&mut self) {
        if self.comma {
            self.out.push(',');
        }
        self.comma = true;
    }

    fn open(&mut self, bracket: char) {
        self.separate();
        self.out.push(bracket);
        self.comma = false;
    }

    fn close(&mut self, bracket: char) {
        self.out.push(bracket);
        self.comma = true;
    }

    fn quoted(&mut self, text: &str) {
        self.out.push('"');
        let mut start = 0;
        for (at, c) in text.char_indices() {
            let short = match c {
                '"' => Some("\\\""),
                '\\' => Some("\\\\"),
                '\u{8}' => Some("\\b"),
                '\u{c}' => Some("\\f"),
                '\n' => Some("\\n"),
                '\r' => Some("\\r"),
                '\t' => Some("\\t"),
                '\0'..='\u{1f}' => None,
                '<' | '>' | '&' | '\u{2028}' | '\u{2029}' if self.style == Style::Go => None,
                _ => continue,
            };
            self.out.push_str(text.get(start..at).unwrap_or_default());
            match short {
                Some(escape) => self.out.push_str(escape),
                None => {
                    let _ = write!(self.out, "\\u{:04x}", u32::from(c));
                }
            }
            start = at.saturating_add(c.len_utf8());
        }
        self.out.push_str(text.get(start..).unwrap_or_default());
        self.out.push('"');
    }
}
