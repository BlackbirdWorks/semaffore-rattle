//! The body of an OFREP evaluation request, read as semaphore reads it: `encoding/json` (v2) with `jsonkit.Unmarshal`
//! into `{ "context": map[string]any }`.
//!
//! What that decoder does, and this one with it:
//! - the body is an object, or `null` (an empty request); an array, a string or a number is refused;
//! - a member name that is `context` apart from case, `_` and `-` (`Context`, `CON-TEXT`) is the context;
//! - a repeated member is read into the value the first one made: objects merge member by member (to any depth), a
//!   scalar or a list is replaced, `null` empties it, and a value of another kind than the one already there is
//!   refused;
//! - invalid UTF-8 and a lone surrogate escape (`\ud800`) are read as U+FFFD, in strings and in names.

use std::borrow::Cow;
use std::fmt;

use sr_json::{Event, Map, Number, Reader, Value};

/// A request body that is not a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyError;

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the request body is not a JSON request")
    }
}

impl std::error::Error for BodyError {}

/// The most containers inside one another that `serde_json` reads.
const MAX_DEPTH: u8 = 127;

/// The evaluation context of a request body: `None` when the body is `null`, has no context or has a `null` one.
///
/// # Errors
/// [`BodyError`] when the body is not JSON, is not an object or `null`, has a context that is not an object or
/// `null`, or repeats a member with a value of another kind than the one before.
pub fn decode_context(body: &[u8]) -> Result<Option<Map>, BodyError> {
    let text = utf8_lossy_per_byte(body);
    let text = mend_surrogates(&text);
    // syntax alone, so that a member that is not the context costs no check of its depth or its numbers
    let mut reader = Reader::syntax(text.as_bytes());
    let request = match next(&mut reader)? {
        Event::Null => None,
        Event::BeginObject => top(&mut reader)?,
        Event::BeginArray
        | Event::EndArray
        | Event::EndObject
        | Event::Key(_)
        | Event::String(_)
        | Event::Number(_)
        | Event::Bool(_) => return Err(BodyError),
    };
    match reader.next_event() {
        Ok(None) => Ok(request),
        Ok(Some(_)) | Err(_) => Err(BodyError),
    }
}

fn next<'a>(reader: &mut Reader<'a>) -> Result<Event<'a>, BodyError> {
    reader.next_event().ok().flatten().ok_or(BodyError)
}

/// Every invalid byte is one U+FFFD, as Go decodes a string (`utf8.DecodeRune` gives width 1 for an invalid byte),
/// where `String::from_utf8_lossy` replaces a cut sequence by one.
pub(crate) fn utf8_lossy_per_byte(bytes: &[u8]) -> Cow<'_, str> {
    let Err(first) = std::str::from_utf8(bytes) else {
        return String::from_utf8_lossy(bytes);
    };
    let mut out = String::with_capacity(bytes.len());
    let mut rest = bytes;
    let mut error = Some(first);
    while let Some(err) = error.take() {
        let (valid, after) = rest
            .split_at_checked(err.valid_up_to())
            .unwrap_or((rest, &[]));
        out.push_str(&String::from_utf8_lossy(valid));
        let bad = err.error_len().unwrap_or(after.len());
        for _ in 0..bad {
            out.push('\u{FFFD}');
        }
        rest = after.get(bad..).unwrap_or(&[]);
        error = std::str::from_utf8(rest).err();
    }
    out.push_str(&String::from_utf8_lossy(rest));
    Cow::Owned(out)
}

/// The code of a `\uXXXX` escape at the start of `text`.
fn unicode_escape(text: &[u8]) -> Option<u32> {
    let digits = text.strip_prefix(b"\\u")?.get(..4)?;
    digits.iter().try_fold(0_u32, |code, digit| {
        let value = char::from(*digit).to_digit(16)?;
        code.checked_mul(16)?.checked_add(value)
    })
}

/// A surrogate escape that has no partner becomes `�`, as Go reads it; a pair stays. Only strings are looked at.
fn mend_surrogates(text: &str) -> Cow<'_, str> {
    if !text.contains("\\u") {
        return Cow::Borrowed(text);
    }
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let (mut i, mut in_string) = (0, false);
    while let Some(&byte) = bytes.get(i) {
        match byte {
            b'"' => in_string = !in_string,
            b'\\' if in_string => {
                let escape = bytes.get(i..).and_then(unicode_escape);
                let lone = match escape {
                    Some(0xD800..=0xDBFF) => !matches!(
                        bytes.get(i.saturating_add(6)..).and_then(unicode_escape),
                        Some(0xDC00..=0xDFFF)
                    ),
                    Some(0xDC00..=0xDFFF) => true,
                    _ => false,
                };
                if lone {
                    out.push_str(text.get(copied..i).unwrap_or(""));
                    out.push_str("\\ufffd");
                    i = i.saturating_add(6);
                    copied = i;
                    continue;
                }
                // a pair keeps both escapes; any other escape keeps the character it escapes
                i = i.saturating_add(if matches!(escape, Some(0xD800..=0xDBFF)) {
                    12
                } else {
                    2
                });
                continue;
            }
            _ => {}
        }
        i = i.saturating_add(1);
    }
    if out.is_empty() {
        return Cow::Borrowed(text);
    }
    out.push_str(text.get(copied..).unwrap_or(""));
    Cow::Owned(out)
}

/// The members of the body, its opening brace read.
fn top(reader: &mut Reader<'_>) -> Result<Option<Map>, BodyError> {
    let mut context = Value::Null;
    loop {
        let name = match next(reader)? {
            Event::Key(name) => name,
            Event::EndObject => break,
            Event::BeginArray
            | Event::EndArray
            | Event::BeginObject
            | Event::String(_)
            | Event::Number(_)
            | Event::Bool(_)
            | Event::Null => return Err(BodyError),
        };
        let value = next(reader)?;
        if !is_context(&name) {
            skip(reader, &value)?;
            continue;
        }
        merge(reader, value, &mut context, 1)?;
        if !matches!(context, Value::Null | Value::Object(_)) {
            return Err(BodyError);
        }
    }
    Ok(match context {
        Value::Object(map) => Some(map),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_) => {
            None
        }
    })
}

/// Reads to the end of the value that `first` begins.
fn skip(reader: &mut Reader<'_>, first: &Event<'_>) -> Result<(), BodyError> {
    let mut open = usize::from(matches!(first, Event::BeginArray | Event::BeginObject));
    while open > 0 {
        match next(reader)? {
            Event::BeginArray | Event::BeginObject => open = open.saturating_add(1),
            Event::EndArray | Event::EndObject => open = open.saturating_sub(1),
            Event::Key(_) | Event::String(_) | Event::Number(_) | Event::Bool(_) | Event::Null => {}
        }
    }
    Ok(())
}

/// `encoding/json` v2 with `MatchCaseInsensitiveNames`: case is ignored, and so are `_` and `-`.
fn is_context(name: &str) -> bool {
    name.bytes()
        .filter(|b| !matches!(b, b'_' | b'-'))
        .map(|b| b.to_ascii_lowercase())
        .eq(b"context".iter().copied())
}

/// `null` takes any kind, otherwise the new value must be of the kind that is there.
fn put(slot: &mut Value, value: Value) -> Result<(), BodyError> {
    if *slot == Value::Null || std::mem::discriminant(slot) == std::mem::discriminant(&value) {
        *slot = value;
        return Ok(());
    }
    Err(BodyError)
}

/// Reads the value that `first` begins into a slot that may hold one already, as v2 reads into the `any` of a map that
/// has the member. `depth` counts the containers around it.
fn merge(
    reader: &mut Reader<'_>,
    first: Event<'_>,
    slot: &mut Value,
    depth: u8,
) -> Result<(), BodyError> {
    let inside = depth.saturating_add(1);
    match first {
        Event::Null => {
            *slot = Value::Null;
            Ok(())
        }
        Event::Bool(v) => put(slot, Value::Bool(v)),
        Event::Number(text) => {
            let number = Number::from_text(text).ok_or(BodyError)?;
            put(slot, Value::Number(number))
        }
        Event::String(v) => put(slot, Value::String(v)),
        Event::BeginArray => {
            if inside > MAX_DEPTH {
                return Err(BodyError);
            }
            let mut items = Vec::new();
            loop {
                let first = next(reader)?;
                if first == Event::EndArray {
                    break;
                }
                let mut item = Value::Null;
                merge(reader, first, &mut item, inside)?;
                items.push(item);
            }
            put(slot, Value::Array(items))
        }
        Event::BeginObject => {
            if inside > MAX_DEPTH {
                return Err(BodyError);
            }
            if *slot == Value::Null {
                *slot = Value::Object(Map::new());
            }
            let Value::Object(members) = slot else {
                return Err(BodyError);
            };
            loop {
                let name = match next(reader)? {
                    Event::Key(name) => name,
                    Event::EndObject => return Ok(()),
                    Event::BeginArray
                    | Event::EndArray
                    | Event::BeginObject
                    | Event::String(_)
                    | Event::Number(_)
                    | Event::Bool(_)
                    | Event::Null => return Err(BodyError),
                };
                let value = next(reader)?;
                merge(
                    reader,
                    value,
                    members.entry(name).or_insert(Value::Null),
                    inside,
                )?;
            }
        }
        Event::EndArray | Event::EndObject | Event::Key(_) => Err(BodyError),
    }
}
