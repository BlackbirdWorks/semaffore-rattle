//! The lines of a message head, taken as they arrive.

use crate::error::ParseError;
use crate::headers::{is_token, HeaderMap};

/// The version of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    /// HTTP/1.0.
    Http10,
    /// HTTP/1.1.
    Http11,
}

impl Version {
    pub(crate) const fn parse(text: &[u8]) -> Option<Self> {
        match text {
            b"HTTP/1.0" => Some(Self::Http10),
            b"HTTP/1.1" => Some(Self::Http11),
            _ => None,
        }
    }
}

/// What a parser takes at most. The defaults are hyper's as semaffore sets them.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub(crate) head: usize,
    pub(crate) headers: usize,
    pub(crate) body: u64,
    pub(crate) chunk_extensions: usize,
    pub(crate) trailers: usize,
    pub(crate) interim: usize,
}

impl Limits {
    /// `max_head`: bytes of the start line and the headers, their line endings and leading empty lines included.
    /// `max_body`: bytes of the body, its framing not included.
    #[must_use]
    pub const fn new(max_head: usize, max_body: u64) -> Self {
        Self {
            head: max_head,
            headers: 500,
            body: max_body,
            chunk_extensions: 16_383,
            trailers: 16_383,
            interim: 16,
        }
    }

    /// Header lines of a head, and trailer lines of a body.
    #[must_use]
    pub const fn with_max_headers(mut self, count: usize) -> Self {
        self.headers = count;
        self
    }

    /// Bytes of chunk extensions and of padding after chunk sizes, over the whole body.
    #[must_use]
    pub const fn with_max_chunk_extensions(mut self, bytes: usize) -> Self {
        self.chunk_extensions = bytes;
        self
    }

    /// Bytes of the trailer section.
    #[must_use]
    pub const fn with_max_trailers(mut self, bytes: usize) -> Self {
        self.trailers = bytes;
        self
    }

    /// Interim answers before the final one.
    #[must_use]
    pub const fn with_max_interim(mut self, count: usize) -> Self {
        self.interim = count;
        self
    }
}

/// One header line without its line ending.
pub(crate) fn header_line(line: &[u8], headers: &mut HeaderMap) -> Result<(), ParseError> {
    let colon = line
        .iter()
        .position(|&byte| byte == b':')
        .ok_or(ParseError::HeaderName)?;
    let (name, value) = line.split_at_checked(colon).ok_or(ParseError::HeaderName)?;
    if !is_token(name) {
        return Err(ParseError::HeaderName);
    }
    if name.len() > usize::from(u16::MAX) {
        return Err(ParseError::HeadTooLarge);
    }
    let mut value = value.get(1..).unwrap_or_default();
    while let [b' ' | b'\t', rest @ ..] = value {
        value = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = value {
        value = rest;
    }
    headers
        .append(name, value)
        .map_err(|_| ParseError::HeaderValue)
}

/// Collects a head line by line, under the byte limit.
#[derive(Debug, Default)]
pub(crate) struct Lines {
    line: Vec<u8>,
    taken: usize,
}

pub(crate) enum Line<'a> {
    /// A whole line, its ending removed, and how much of the input it took.
    Whole(usize, &'a [u8]),
    /// The input ran out inside a line; all of it was taken.
    Partial(&'a [u8]),
}

impl Lines {
    /// Forgets the line of the last [`Line::Whole`]; called before the next one is read.
    pub(crate) fn clear_line(&mut self) {
        if self.line.last() == Some(&b'\n') || self.line.is_empty() {
            self.line.clear();
        }
    }

    /// Starts over for another message.
    pub(crate) fn reset(&mut self) {
        self.line.clear();
        self.taken = 0;
    }

    /// Whether nothing but line endings has been taken.
    pub(crate) fn is_blank(&self) -> bool {
        self.line.iter().all(|&byte| byte == b'\r')
    }

    /// Takes input up to the next line ending.
    pub(crate) fn take(&mut self, input: &[u8], max: usize) -> Result<Line<'_>, ParseError> {
        self.clear_line();
        let room = max.saturating_sub(self.taken);
        let input = input.get(..room).unwrap_or(input);
        let end = input
            .iter()
            .position(|&byte| byte == b'\n')
            .map(|at| at.saturating_add(1));
        let part = end.and_then(|end| input.get(..end)).unwrap_or(input);
        self.line.extend_from_slice(part);
        self.taken = self.taken.saturating_add(part.len());
        if end.is_none() {
            return Ok(Line::Partial(&self.line));
        }
        let line = self.line.strip_suffix(b"\n").unwrap_or(&self.line);
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.contains(&b'\r') {
            return Err(ParseError::LineEnding);
        }
        Ok(Line::Whole(part.len(), line))
    }

    /// Refuses a head that has used the whole limit and is not complete.
    pub(crate) const fn check_room(&self, max: usize) -> Result<(), ParseError> {
        if self.taken >= max {
            return Err(ParseError::HeadTooLarge);
        }
        Ok(())
    }
}
