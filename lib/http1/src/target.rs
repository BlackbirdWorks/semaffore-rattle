//! The four forms of a request target, accepted as `http::Uri` accepts them.

use std::ops::Range;

use crate::error::ParseError;

/// The longest target `http::Uri` holds.
const MAX_TARGET: usize = 65_534;

/// Where the path and the query of a target are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Parts {
    path: Range<usize>,
    query: Option<Range<usize>>,
    /// An absolute target with no path means `/`.
    root: bool,
}

impl Parts {
    pub(crate) fn path<'a>(&self, target: &'a str) -> &'a str {
        let path = target.get(self.path.clone()).unwrap_or_default();
        if path.is_empty() && self.root {
            "/"
        } else {
            path
        }
    }

    pub(crate) fn query<'a>(&self, target: &'a str) -> Option<&'a str> {
        self.query.clone().and_then(|range| target.get(range))
    }
}

const fn path_byte(byte: u8) -> bool {
    matches!(byte, 0x21 | 0x22 | 0x24..=0x3b | 0x3d | 0x40..=0x5f | 0x61..=0x7e | 0x80..)
}

const fn query_byte(byte: u8) -> bool {
    matches!(byte, 0x21 | 0x24..=0x3b | 0x3d | 0x3f..=0x7e | 0x80..)
}

/// A path and query that starts at `from`; a fragment is dropped unread.
fn path_and_query(target: &[u8], from: usize) -> Result<Parts, ParseError> {
    let rest = target.get(from..).unwrap_or_default();
    let fragment = rest
        .iter()
        .position(|&byte| byte == b'#')
        .unwrap_or(rest.len());
    let rest = rest.get(..fragment).unwrap_or_default();
    let mark = rest.iter().position(|&byte| byte == b'?');
    let path = rest.get(..mark.unwrap_or(rest.len())).unwrap_or_default();
    let query = mark.and_then(|at| rest.get(at.saturating_add(1)..));
    if !path.iter().copied().all(path_byte)
        || !query.unwrap_or_default().iter().copied().all(query_byte)
    {
        return Err(ParseError::Target);
    }
    let end = from.saturating_add(rest.len());
    Ok(Parts {
        path: from..from.saturating_add(path.len()),
        query: query.map(|query| end.saturating_sub(query.len())..end),
        root: false,
    })
}

const fn authority_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b'-'
                | b'.'
                | b':'
                | b';'
                | b'='
                | b'@'
                | b'['
                | b']'
                | b'_'
                | b'~'
                | b'%'
        )
}

/// The length of the authority at the start of `text`.
fn authority(text: &[u8]) -> Result<usize, ParseError> {
    let end = text
        .iter()
        .position(|&byte| matches!(byte, b'/' | b'?' | b'#'))
        .unwrap_or(text.len());
    let text_end = text.get(..end).unwrap_or_default();
    let (mut colons, mut open, mut closed, mut percent) = (0_usize, false, false, false);
    for (at, &byte) in text_end.iter().enumerate() {
        if !authority_byte(byte) {
            return Err(ParseError::Target);
        }
        match byte {
            b':' => colons = colons.saturating_add(1),
            b'%' => percent = true,
            b'[' if percent || open => return Err(ParseError::Target),
            b'[' => open = true,
            b']' if !open || closed => return Err(ParseError::Target),
            b']' => (closed, colons, percent) = (true, 0, false),
            // what was before an `@` is the user info, where a colon and an escape may be
            b'@' if at.saturating_add(1) == end => return Err(ParseError::Target),
            b'@' => (colons, percent) = (0, false),
            _ => {}
        }
        if colons > 8 {
            return Err(ParseError::Target);
        }
    }
    if text.is_empty() || open != closed || colons > 1 || percent {
        return Err(ParseError::Target);
    }
    Ok(end)
}

/// The length of `scheme://` at the start of `target`.
fn scheme(target: &[u8]) -> Option<usize> {
    let colon = target
        .iter()
        .position(|&byte| !(byte.is_ascii_alphanumeric() || b"+-.".contains(&byte)))?;
    let after = target.get(colon..)?;
    (colon <= 64 && after.starts_with(b"://")).then(|| colon.saturating_add(3))
}

/// The parts of a request target.
pub(crate) fn parse(target: &str) -> Result<Parts, ParseError> {
    let bytes = target.as_bytes();
    if bytes.len() > MAX_TARGET {
        return Err(ParseError::UriTooLong);
    }
    if bytes.first() == Some(&b'/') || bytes == b"*" {
        return path_and_query(bytes, 0);
    }
    let none = Parts {
        path: 0..0,
        query: None,
        root: false,
    };
    let Some(start) = scheme(bytes) else {
        let end = authority(bytes)?;
        return if end == bytes.len() {
            Ok(none)
        } else {
            Err(ParseError::Target)
        };
    };
    let rest = bytes.get(start..).unwrap_or_default();
    let end = authority(rest)?;
    if end == 0 {
        return Err(ParseError::Target);
    }
    let from = start.saturating_add(end);
    let parts = path_and_query(bytes, from)?;
    Ok(Parts {
        root: true,
        ..parts
    })
}
