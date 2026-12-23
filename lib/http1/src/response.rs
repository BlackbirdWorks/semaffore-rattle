//! The client side: answers read from the bytes of a connection.

use crate::body::{announced, Body, Event, Framing, Step};
use crate::error::ParseError;
use crate::head::{header_line, Limits, Line, Lines, Version};
use crate::headers::{is_value_byte, HeaderMap};
use crate::write::keep_alive;

/// The status line and the headers of a final answer.
#[derive(Debug)]
pub struct ResponseHead {
    status: u16,
    version: Version,
    headers: HeaderMap,
    framing: Framing,
    keep_alive: bool,
}

impl ResponseHead {
    /// The status code.
    #[must_use]
    pub const fn status(&self) -> u16 {
        self.status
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

    /// Whether the connection can carry another request after this answer.
    #[must_use]
    pub const fn keep_alive(&self) -> bool {
        self.keep_alive
    }
}

fn status_line(line: &[u8]) -> Result<(Version, u16), ParseError> {
    let (version, rest) = line.split_at_checked(8).ok_or(ParseError::Version)?;
    let version = Version::parse(version).ok_or(ParseError::Version)?;
    let rest = rest.strip_prefix(b" ").ok_or(ParseError::Version)?;
    let (code, reason) = rest.split_at_checked(3).ok_or(ParseError::Status)?;
    let status = code.iter().try_fold(0_u16, |total, &byte| {
        let digit = byte.checked_sub(b'0').filter(|&digit| digit < 10)?;
        total.checked_mul(10)?.checked_add(u16::from(digit))
    });
    let status = status
        .filter(|&status| status >= 100)
        .ok_or(ParseError::Status)?;
    let reason_ok = match reason {
        [] => true,
        [b' ', phrase @ ..] => phrase.iter().copied().all(is_value_byte),
        _ => false,
    };
    reason_ok
        .then_some((version, status))
        .ok_or(ParseError::Status)
}

#[derive(Debug)]
enum State {
    Head,
    Body(Body),
}

/// Reads the answer to one request.
#[derive(Debug)]
pub struct ResponseParser {
    limits: Limits,
    /// The request was `HEAD`, whose answer has no body.
    head_request: bool,
    connect_request: bool,
    lines: Lines,
    start: Option<(Version, u16)>,
    headers: HeaderMap,
    interim: usize,
    state: State,
    failed: Option<ParseError>,
}

impl ResponseParser {
    /// A parser for the answer to a request of `method`.
    #[must_use]
    pub fn new(limits: Limits, method: &str) -> Self {
        Self {
            limits,
            head_request: method == "HEAD",
            connect_request: method == "CONNECT",
            lines: Lines::default(),
            start: None,
            headers: HeaderMap::new(),
            interim: 0,
            state: State::Head,
            failed: None,
        }
    }

    /// Takes bytes from the front of `input` up to the next event; interim answers are passed over. Call again with
    /// what is left, and after an event even when nothing is left.
    ///
    /// # Errors
    /// [`ParseError`]; the connection has to be closed, and every later call returns the same error.
    pub fn feed<'a>(&mut self, input: &'a [u8]) -> Result<Step<'a, ResponseHead>, ParseError> {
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

    /// The end of the stream, which ends a body that has no other end.
    ///
    /// # Errors
    /// [`ParseError::Incomplete`] before the answer is whole, or the error the parser already had.
    pub fn eof(&mut self) -> Result<Option<Event<'static, ResponseHead>>, ParseError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        match &mut self.state {
            State::Body(body) => body.eof(),
            State::Head => Err(ParseError::Incomplete),
        }
    }

    fn head<'a>(&mut self, input: &'a [u8]) -> Result<Step<'a, ResponseHead>, ParseError> {
        let mut used = 0_usize;
        while let Some(rest) = input.get(used..).filter(|rest| !rest.is_empty()) {
            let line = match self.lines.take(rest, self.limits.head)? {
                Line::Partial(_) => {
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
                    self.start = Some(status_line(line)?);
                }
            } else if line.is_empty() {
                let Some((version, status)) = self.start.take() else {
                    break;
                };
                let headers = std::mem::take(&mut self.headers);
                if status != 101 && status < 200 {
                    self.interim = self.interim.saturating_add(1);
                    if self.interim > self.limits.interim {
                        return Err(ParseError::TooManyInterim);
                    }
                } else {
                    let head = self.finish_head(version, status, headers)?;
                    self.state = State::Body(Body::new(head.framing));
                    return Ok((used, Some(Event::Head(head))));
                }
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

    fn finish_head(
        &self,
        version: Version,
        status: u16,
        headers: HeaderMap,
    ) -> Result<ResponseHead, ParseError> {
        let upgraded = status == 101 || (self.connect_request && (200..300).contains(&status));
        let bodiless = upgraded || self.head_request || status == 204 || status == 304;
        let framing = if bodiless {
            Framing::Empty
        } else {
            announced(&headers, version == Version::Http10, true)?.unwrap_or(Framing::Close)
        };
        let keep_alive = keep_alive(version, &headers, upgraded || framing == Framing::Close);
        Ok(ResponseHead {
            status,
            version,
            headers,
            framing,
            keep_alive,
        })
    }
}
