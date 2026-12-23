use std::fmt::Write as _;

use sr_json::{Number, Style, Writer};
use sr_time::Timestamp;

use crate::{Field, Level, Value};

/// What one line says.
pub(crate) struct Record<'a> {
    pub(crate) time: Timestamp,
    pub(crate) level: Level,
    pub(crate) target: &'a str,
    pub(crate) message: &'a str,
    pub(crate) bound: &'a [Field],
    pub(crate) fields: &'a [Field],
}

impl Record<'_> {
    fn all(&self) -> impl Iterator<Item = &Field> {
        self.bound.iter().chain(self.fields)
    }
}

/// The line of the JSON form, without its newline.
pub(crate) fn json(record: &Record<'_>) -> String {
    let mut out = Writer::new(Style::Compact);
    out.begin_object();
    out.key("timestamp");
    out.string(&record.time.rfc3339_micros());
    out.key("level");
    out.string(record.level.name());
    out.key("fields");
    out.begin_object();
    out.key("message");
    out.string(record.message);
    for (name, value) in record.all() {
        out.key(name);
        match value {
            Value::Str(text) | Value::Shown(text) => out.string(text),
            Value::I64(number) => out.number(Number::from(*number)),
            Value::U64(number) => out.number(Number::from(*number)),
            Value::F64(number) => out.f64(*number),
            Value::Bool(flag) => out.bool(*flag),
        }
    }
    out.end_object();
    out.key("target");
    out.string(record.target);
    out.end_object();
    String::from_utf8_lossy(&out.finish()).into_owned()
}

/// The message with the control characters that drive a terminal escaped, as `tracing-subscriber` does it.
fn escape(out: &mut String, message: &str) {
    for c in message.chars() {
        // writing into a `String` cannot fail
        let _ = match c {
            '\u{1b}' | '\u{7}' | '\u{8}' | '\u{c}' | '\u{7f}' => {
                write!(out, "\\x{:02x}", u32::from(c))
            }
            '\u{80}'..='\u{9f}' => write!(out, "\\u{{{:x}}}", u32::from(c)),
            _ => out.write_char(c),
        };
    }
}

/// The line of the text form, without its newline.
pub(crate) fn text(record: &Record<'_>) -> String {
    let mut out = format!(
        "{} {:>5} {}: ",
        record.time.rfc3339_micros(),
        record.level.name(),
        record.target
    );
    escape(&mut out, record.message);
    for (name, value) in record.all() {
        // writing into a `String` cannot fail
        let _ = match value {
            Value::Str(text) => write!(out, " {name}={text:?}"),
            Value::Shown(text) => write!(out, " {name}={text}"),
            Value::I64(number) => write!(out, " {name}={number}"),
            Value::U64(number) => write!(out, " {name}={number}"),
            Value::F64(number) => write!(out, " {name}={number:?}"),
            Value::Bool(flag) => write!(out, " {name}={flag}"),
        };
    }
    out
}
