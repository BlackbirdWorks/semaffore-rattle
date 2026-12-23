use std::collections::BTreeMap;

use crate::SignError;

const HEX: &[u8; 16] = b"0123456789ABCDEF";
/// Headers this crate writes itself.
const RESERVED: [&str; 4] = [
    "authorization",
    "x-amz-date",
    "x-amz-content-sha256",
    "x-amz-security-token",
];

/// Percent-encodes all but the unreserved bytes, and `/` when `keep_slash`.
fn encode(text: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) || (keep_slash && byte == b'/') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            for nibble in [byte >> 4, byte & 0x0f] {
                out.push(HEX.get(usize::from(nibble)).map_or('0', |&c| char::from(c)));
            }
        }
    }
    out
}

/// A path as S3 wants it on the wire and in the signature: encoded once, never normalised.
#[must_use]
pub fn encode_path(path: &str) -> String {
    if path.is_empty() {
        return "/".to_owned();
    }
    encode(path, true)
}

/// The path on the wire and in the canonical request. Services other than S3 drop empty and dot segments and sign the
/// encoded path encoded once more.
pub(crate) fn paths(path: &str, s3: bool) -> (String, String) {
    if s3 {
        let wire = encode_path(path);
        return (wire.clone(), wire);
    }
    let wire = encode_path(&normalise(path));
    let canonical = encode(&wire, true);
    (wire, canonical)
}

fn normalise(path: &str) -> String {
    let mut kept: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => drop(kept.pop()),
            other => kept.push(other),
        }
    }
    let mut out = format!("/{}", kept.join("/"));
    if path.ends_with('/') && !kept.is_empty() {
        out.push('/');
    }
    out
}

/// The canonical query, also the query to send: names and values encoded, then sorted.
#[must_use]
pub fn canonical_query(query: &[(&str, &str)]) -> String {
    let mut pairs: Vec<(String, String)> = query
        .iter()
        .map(|(name, value)| (encode(name, false), encode(value, false)))
        .collect();
    pairs.sort();
    let pairs: Vec<String> = pairs
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    pairs.join("&")
}

fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// The canonical header block and the list of signed headers.
pub(crate) fn headers(
    given: &[(&str, &str)],
    added: &[(&'static str, String)],
) -> Result<(String, String), SignError> {
    let mut all: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in given {
        if name.is_empty() || !name.bytes().all(is_token) {
            return Err(SignError::HeaderName);
        }
        let name = name.to_ascii_lowercase();
        if RESERVED.contains(&name.as_str()) {
            return Err(SignError::ReservedHeader);
        }
        if value.chars().any(|c| c.is_control() && c != '\t') {
            return Err(SignError::HeaderValue);
        }
        all.entry(name).or_default().push(collapse(value));
    }
    if !all.contains_key("host") {
        return Err(SignError::MissingHost);
    }
    for (name, value) in added {
        all.entry((*name).to_owned())
            .or_default()
            .push(collapse(value));
    }
    let block = all
        .iter()
        .map(|(name, values)| format!("{name}:{}\n", values.join(",")))
        .collect();
    let names: Vec<&str> = all.keys().map(String::as_str).collect();
    Ok((block, names.join(";")))
}

/// Trims, and turns each run of spaces and tabs into one space.
fn collapse(value: &str) -> String {
    let words: Vec<&str> = value
        .split([' ', '\t'])
        .filter(|word| !word.is_empty())
        .collect();
    words.join(" ")
}
