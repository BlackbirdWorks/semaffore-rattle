//! The server side: requests read from the bytes of a connection.

use crate::body::{announced, Body, Event, Framing, Step};
use crate::error::ParseError;
use crate::head::{header_line, Limits, Line, Lines, Version};
use crate::headers::{is_token, is_token_byte, HeaderMap};
use crate::target;
use crate::write::keep_alive;

/// The request line and the headers.
#[derive(Debug)]
pub struct RequestHead {
    method: String,
    target: String,
    parts: target::Parts,
    version: Version,
    headers: HeaderMap,
    framing: Framing,
}

impl RequestHead {
    /// The method, as sent.
    #[must_use]
    pub fn method(&self) -> &str {
        &self.method
    }

    /// The whole request target, as sent.
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }

    /// The path, escapes not decoded; empty for an authority target.
    #[must_use]
    pub fn path(&self) -> &str {
        self.parts.path(&self.target)
    }

    /// What follows the `?`, a fragment left out.
    #[must_use]
    pub fn query(&self) -> Option<&str> {
        self.parts.query(&self.target)
    }

    /// The version.
    #[must_use]
    pub const fn version(&self) -> Version {
        self.version
    }

    /// The headers.
    #[must_use]
    pub const fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// How the body ends.
    #[must_use]
    pub const fn framing(&self) -> Framing {
        self.framing
    }

    /// Whether the client lets the connection be used again.
    #[must_use]
    pub fn keep_alive(&self) -> bool {
        keep_alive(self.version, &self.headers, false)
    }

    /// Whether the client waits for `100 Continue` before it sends the body.
    #[must_use]
    pub fn expect_continue(&self) -> bool {
        self.version == Version::Http11
            && self.framing != Framing::Empty
            && self.headers.get("expect").is_some_and(lists_continue)
    }
}

#[derive(Debug)]
struct Start {
    method: String,
    target: String,
    version: Version,
}

fn request_line(line: &[u8]) -> Result<Start, ParseError> {
    let mut words = line.splitn(2, |&byte| byte == b' ');
    let method = words
        .next()
        .filter(|method| is_token(method))
        .ok_or(ParseError::Method)?;
    let rest = words.next().ok_or(ParseError::Target)?;
    let mut words = rest.splitn(2, |&byte| byte == b' ');
    let target = words.next().unwrap_or_default();
    if target.is_empty() || !target.iter().all(|&byte| byte > b' ' && byte != 0x7f) {
        return Err(ParseError::Target);
    }
    let version = words.next().ok_or(ParseError::Target)?;
    let Some(version) = Version::parse(version) else {
        let preface = line == b"PRI * HTTP/2.0";
        return Err(if preface {
            ParseError::H2Preface
        } else {
            ParseError::Version
        });
    };
    Ok(Start {
        method: String::from_utf8(method.to_vec()).map_err(|_| ParseError::Method)?,
        target: String::from_utf8(target.to_vec()).map_err(|_| ParseError::Target)?,
        version,
    })
}

fn finish_head(start: Start, headers: HeaderMap) -> Result<RequestHead, ParseError> {
    let parts = target::parse(&start.target)?;
    let http10 = start.version == Version::Http10;
    let framing = announced(&headers, http10, false)?.unwrap_or(Framing::Empty);
    if headers.get_all("host").nth(1).is_some() {
        return Err(ParseError::DuplicateHost);
    }
    // as `net/http`: the first field is judged, on HTTP/1.0 too
    let expect = headers.get("expect").unwrap_or_default();
    if !expect.is_empty() && !lists_continue(expect) {
        return Err(ParseError::Expectation);
    }
    let Start {
        method,
        target,
        version,
    } = start;
    Ok(RequestHead {
        method,
        target,
        parts,
        version,
        headers,
        framing,
    })
}

/// Whether an `Expect` value holds the token `100-continue`.
fn lists_continue(value: &[u8]) -> bool {
    value
        .split(|&byte| matches!(byte, b' ' | b',' | b'\t'))
        .any(|token| token.eq_ignore_ascii_case(b"100-continue"))
}

/// Whether what has come of the request line can still start a method, so that bytes of another protocol are refused
/// without waiting for a line ending.
fn can_start_a_request(partial: &[u8]) -> bool {
    // only a short prefix: this runs on every read, and a longer method is judged with its line
    let partial = partial.get(..64).unwrap_or(partial);
    let method = partial
        .split(|&byte| byte == b' ')
        .next()
        .unwrap_or_default();
    partial.first() == Some(&b'\r')
        || (partial.first() != Some(&b' ') && method.iter().copied().all(is_token_byte))
}

#[derive(Debug)]
enum State {
    Head,
    Body(Body),
}

/// Reads one request at a time. Bytes after the end of a request are left in the input until [`Self::reset`].
#[derive(Debug)]
pub struct RequestParser {
    limits: Limits,
    lines: Lines,
    start: Option<Start>,
    headers: HeaderMap,
    state: State,
    failed: Option<ParseError>,
}

impl RequestParser {
    /// A parser at the start of a request.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            lines: Lines::default(),
            start: None,
            headers: HeaderMap::new(),
            state: State::Head,
            failed: None,
        }
    }

    /// Takes bytes from the front of `input` up to the next event. Call again with what is left, and after an event
    /// even when nothing is left.
    ///
    /// # Errors
    /// [`ParseError`]; the connection has to be closed, and every later call returns the same error.
    pub fn feed<'a>(&mut self, input: &'a [u8]) -> Result<Step<'a, RequestHead>, ParseError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let step = match &mut self.state {
            State::Head => self.head(input),
            State::Body(body) => body.feed(input, &self.limits),
        };
        if let Err(error) = &step {
            self.failed = Some(error.clone());
        }
        step
    }

    /// What the end of the stream means here.
    ///
    /// # Errors
    /// [`ParseError::Incomplete`] inside a request, or the error the parser already had.
    pub fn eof(&mut self) -> Result<Option<Event<'static, RequestHead>>, ParseError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        match &mut self.state {
            State::Body(body) => body.eof(),
            State::Head => {
                // empty lines before a request are no request
                self.lines.clear_line();
                let idle = self.start.is_none() && self.lines.is_blank();
                if idle {
                    Ok(None)
                } else {
                    Err(ParseError::Incomplete)
                }
            }
        }
    }

    /// Starts on the next request of the connection. Only for use after an [`Event::End`].
    pub fn reset(&mut self) {
        if matches!(&self.state, State::Body(body) if body.is_done()) {
            self.lines.reset();
            self.state = State::Head;
        }
    }

    fn head<'a>(&mut self, input: &'a [u8]) -> Result<Step<'a, RequestHead>, ParseError> {
        let mut used = 0_usize;
        while let Some(rest) = input.get(used..).filter(|rest| !rest.is_empty()) {
            let line = match self.lines.take(rest, self.limits.head)? {
                Line::Partial(partial) => {
                    if self.start.is_none() && !can_start_a_request(partial) {
                        return Err(ParseError::Method);
                    }
                    self.lines.check_room(self.limits.head)?;
                    return Ok((input.len(), None));
                }
                Line::Whole(taken, line) => {
                    used = used.saturating_add(taken);
                    line
                }
            };
            if self.start.is_none() {
                if !line.is_empty() {
                    self.start = Some(request_line(line)?);
                }
            } else if line.is_empty() {
                let Some(start) = self.start.take() else {
                    break;
                };
                let head = finish_head(start, std::mem::take(&mut self.headers))?;
                self.state = State::Body(Body::new(head.framing));
                return Ok((used, Some(Event::Head(head))));
            } else {
                header_line(line, &mut self.headers)?;
                if self.headers.len() > self.limits.headers {
                    return Err(ParseError::TooManyHeaders);
                }
            }
            self.lines.check_room(self.limits.head)?;
        }
        Ok((used, None))
    }
}
