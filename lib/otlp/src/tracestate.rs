//! `tracestate` as `opentelemetry` 0.33.1 reads it (`trace/span_context.rs`): 32 list-members, 256 bytes per key and
//! per value, one bad member empties the whole state. The SDK has no 512 character cap.

const MAX_MEMBERS: usize = 32;
const MAX_PART: usize = 256;

/// The list-members of a `tracestate`, in order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TraceState(Vec<(String, String)>);

impl TraceState {
    /// Read a header value; an invalid one gives the empty state.
    #[must_use]
    pub fn parse(header: &str) -> Self {
        let mut members = Vec::new();
        for member in header.split_terminator(',').take(MAX_MEMBERS) {
            let member = member.trim_matches([' ', '\t']);
            if member.is_empty() {
                continue;
            }
            let Some((key, value)) = member.split_once('=') else {
                return Self::default();
            };
            let value = value.trim_start_matches('=');
            if !valid_key(key) || !valid_value(value) {
                return Self::default();
            }
            members.push((key.to_owned(), value.to_owned()));
        }
        Self(members)
    }

    /// The header value; empty for the empty state.
    #[must_use]
    pub fn header(&self) -> String {
        let members: Vec<String> = self
            .0
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        members.join(",")
    }
}

fn valid_value(value: &str) -> bool {
    value.len() <= MAX_PART && !value.contains([',', '='])
}

fn valid_key(key: &str) -> bool {
    if key.len() > MAX_PART {
        return false;
    }
    let mut vendor = None;
    for (i, byte) in key.bytes().enumerate() {
        let plain = byte.is_ascii_lowercase() || byte.is_ascii_digit();
        if !(plain || matches!(byte, b'_' | b'-' | b'*' | b'/' | b'@')) || (i == 0 && !plain) {
            return false;
        }
        if byte == b'@' {
            if vendor.is_some() || i.saturating_add(14) < key.len() {
                return false;
            }
            vendor = Some(i);
        } else if vendor.is_some_and(|start: usize| start.saturating_add(1) == i) && !plain {
            return false;
        }
    }
    true
}
