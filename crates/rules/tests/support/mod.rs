//! What the ported tests take from `serde_json` and `semaffore-testhelpers` in the original.

// each test binary uses its own part of this module
#![allow(dead_code)]

use std::time::Duration;

use sr_json::{Map, Value};

/// The accessors of `serde_json::Value` that the tests call.
pub trait JsonExt {
    /// `value[name]`: `null` when there is no such member.
    fn at(&self, name: &str) -> &Value;
    fn as_str(&self) -> Option<&str>;
    fn as_bool(&self) -> Option<bool>;
    fn as_array(&self) -> Option<&Vec<Value>>;
    fn as_object(&self) -> Option<&Map>;
    fn is_string(&self) -> bool;
}

impl JsonExt for Value {
    fn at(&self, name: &str) -> &Value {
        const NULL: &Value = &Value::Null;
        self.as_object()
            .and_then(|map| map.get(name))
            .unwrap_or(NULL)
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(text) => Some(text),
            _ => None,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(value) => Some(*value),
            _ => None,
        }
    }

    fn as_array(&self) -> Option<&Vec<Value>> {
        match self {
            Value::Array(list) => Some(list),
            _ => None,
        }
    }

    fn as_object(&self) -> Option<&Map> {
        match self {
            Value::Object(map) => Some(map),
            _ => None,
        }
    }

    fn is_string(&self) -> bool {
        matches!(self, Value::String(_))
    }
}

/// A value written as JSON text, in the place of `json!`.
pub fn json(text: &str) -> Value {
    sr_json::parse(text.as_bytes()).unwrap()
}

/// The rows of a row file.
pub fn rows(text: &str) -> Vec<Value> {
    json(text).as_array().unwrap().clone()
}

/// The members of an object, none for any other value.
pub fn attributes(value: &Value) -> Map {
    value.as_object().cloned().unwrap_or_default()
}

/// The text and byte values of one Go fuzz corpus file (`go test fuzz v1`), for the escapes the seeds use.
pub fn gofuzz_bytes(text: &str) -> Vec<Vec<u8>> {
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("go test fuzz v1"));
    lines
        .filter_map(|line| {
            let body = line
                .strip_prefix("string(\"")
                .or_else(|| line.strip_prefix("[]byte(\""))?
                .strip_suffix("\")")?;
            unquote(body)
        })
        .collect()
}

fn unquote(body: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut chars = body.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
            continue;
        }
        out.push(match chars.next()? {
            'n' => b'\n',
            'r' => b'\r',
            't' => b'\t',
            '\\' => b'\\',
            '"' => b'"',
            'x' => {
                let hex: String = [chars.next()?, chars.next()?].iter().collect();
                u8::from_str_radix(&hex, 16).ok()?
            }
            _ => return None,
        });
    }
    Some(out)
}

/// Run `work` on a thread with the given stack and wait at most `limit` for it, so a hang fails instead of stalling.
pub fn bounded<T: Send + 'static>(
    limit: Duration,
    stack: usize,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            let _ = tx.send(work());
        })
        .expect("spawn");
    match rx.recv_timeout(limit) {
        Ok(value) => {
            handle.join().expect("worker");
            value
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("no answer within {limit:?}"),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(handle.join().expect_err("worker ended without an answer"))
        }
    }
}
