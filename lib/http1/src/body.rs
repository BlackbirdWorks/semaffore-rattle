//! The body of a message, by length, in chunks or up to the end of the stream.

use crate::error::ParseError;
use crate::head::{header_line, Limits};
use crate::headers::HeaderMap;

/// How the end of a body is found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Framing {
    /// No body.
    Empty,
    /// `Content-Length` bytes.
    Length(u64),
    /// The chunked coding.
    Chunked,
    /// Everything up to the end of the stream; answers only.
    Close,
}

/// What a parser has read.
#[derive(Debug)]
pub enum Event<'a, H> {
    /// The start line and the headers.
    Head(H),
    /// A part of the body, borrowed from the input.
    Data(&'a [u8]),
    /// The end of the message, with its trailers.
    End(HeaderMap),
}

/// What a call of `feed` returns: the bytes taken from the input, and what they made. No event means that all of the
/// input was taken and more is needed, or that the message has ended.
pub type Step<'a, H> = (usize, Option<Event<'a, H>>);

#[derive(Debug, Clone, Copy)]
enum Chunk {
    /// Before the first digit of a size.
    Start,
    Size(u64, u8),
    Padding(u64),
    Extension(u64),
    SizeLf(u64),
    Data(u64),
    DataCr,
    DataLf,
    /// At the start of a trailer line, or of the empty line that ends the body.
    TrailerStart,
    Trailer,
    TrailerLf,
    EndLf,
}

#[derive(Debug)]
enum Kind {
    Length(u64),
    Chunked(Chunk),
    Close,
    Done,
}

#[derive(Debug)]
pub(crate) struct Body {
    kind: Kind,
    received: u64,
    extensions: usize,
    trailer_line: Vec<u8>,
    trailer_bytes: usize,
    trailers: HeaderMap,
}

impl Body {
    pub(crate) const fn new(framing: Framing) -> Self {
        let kind = match framing {
            Framing::Empty => Kind::Length(0),
            Framing::Length(length) => Kind::Length(length),
            Framing::Chunked => Kind::Chunked(Chunk::Start),
            Framing::Close => Kind::Close,
        };
        Self {
            kind,
            received: 0,
            extensions: 0,
            trailer_line: Vec::new(),
            trailer_bytes: 0,
            trailers: HeaderMap::new(),
        }
    }

    pub(crate) const fn is_done(&self) -> bool {
        matches!(self.kind, Kind::Done)
    }

    /// The end of the stream.
    pub(crate) fn eof<H>(&mut self) -> Result<Option<Event<'static, H>>, ParseError> {
        match self.kind {
            Kind::Done => Ok(None),
            Kind::Close | Kind::Length(0) => Ok(Some(self.end())),
            Kind::Length(_) | Kind::Chunked(_) => Err(ParseError::Incomplete),
        }
    }

    fn end<'a, H>(&mut self) -> Event<'a, H> {
        self.kind = Kind::Done;
        Event::End(std::mem::take(&mut self.trailers))
    }

    /// Counts `count` more body bytes against the limit.
    fn receive(&mut self, count: u64, limits: &Limits) -> Result<(), ParseError> {
        self.received = self
            .received
            .checked_add(count)
            .filter(|&n| n <= limits.body)
            .ok_or(ParseError::BodyTooLarge)?;
        Ok(())
    }

    pub(crate) fn feed<'a, H>(
        &mut self,
        input: &'a [u8],
        limits: &Limits,
    ) -> Result<Step<'a, H>, ParseError> {
        match self.kind {
            Kind::Done => Ok((0, None)),
            Kind::Length(0) => Ok((0, Some(self.end()))),
            Kind::Length(remaining) => {
                if self.received.saturating_add(remaining) > limits.body {
                    return Err(ParseError::BodyTooLarge);
                }
                let (data, count) = front(input, remaining);
                self.receive(count, limits)?;
                self.kind = Kind::Length(remaining.saturating_sub(count));
                Ok((data.len(), (!data.is_empty()).then_some(Event::Data(data))))
            }
            Kind::Close => {
                self.receive(u64::try_from(input.len()).unwrap_or(u64::MAX), limits)?;
                Ok((
                    input.len(),
                    (!input.is_empty()).then_some(Event::Data(input)),
                ))
            }
            Kind::Chunked(state) => self.chunked(state, input, limits),
        }
    }

    fn chunked<'a, H>(
        &mut self,
        mut state: Chunk,
        input: &'a [u8],
        limits: &Limits,
    ) -> Result<Step<'a, H>, ParseError> {
        let mut used = 0_usize;
        while let Some(rest) = input.get(used..).filter(|rest| !rest.is_empty()) {
            if let Chunk::Data(remaining) = state {
                let (data, count) = front(rest, remaining);
                let left = remaining.saturating_sub(count);
                self.kind = Kind::Chunked(if left == 0 {
                    Chunk::DataCr
                } else {
                    Chunk::Data(left)
                });
                return Ok((used.saturating_add(data.len()), Some(Event::Data(data))));
            }
            let Some(&byte) = rest.first() else { break };
            used = used.saturating_add(1);
            match self.framing_byte(state, byte, limits)? {
                Some(next) => state = next,
                None => return Ok((used, Some(self.end()))),
            }
        }
        self.kind = Kind::Chunked(state);
        Ok((used, None))
    }

    /// One byte of chunked framing; `None` at the end of the body.
    fn framing_byte(
        &mut self,
        state: Chunk,
        byte: u8,
        limits: &Limits,
    ) -> Result<Option<Chunk>, ParseError> {
        let digit = char::from(byte).to_digit(16).map(u64::from);
        let next = match (state, byte) {
            (Chunk::Start, _) => Chunk::Size(digit.ok_or(ParseError::ChunkSize)?, 1),
            (Chunk::Size(size, _) | Chunk::Padding(size), b';') => Chunk::Extension(size),
            (Chunk::Size(size, _) | Chunk::Padding(size), b'\r') => Chunk::SizeLf(size),
            (Chunk::Size(size, _) | Chunk::Padding(size), b' ' | b'\t') => {
                self.extension(limits)?;
                Chunk::Padding(size)
            }
            (Chunk::Size(size, digits), _) => {
                let size = digit.and_then(|digit| size.checked_mul(16)?.checked_add(digit));
                let digits = digits.saturating_add(1);
                Chunk::Size(
                    size.filter(|_| digits <= 16).ok_or(ParseError::ChunkSize)?,
                    digits,
                )
            }
            (Chunk::Padding(_), _) => return Err(ParseError::ChunkSize),
            (Chunk::Extension(size), b'\r') => Chunk::SizeLf(size),
            (Chunk::Extension(_), b'\n') => return Err(ParseError::ChunkFraming),
            (Chunk::Extension(size), _) => {
                self.extension(limits)?;
                Chunk::Extension(size)
            }
            (Chunk::SizeLf(0), b'\n') => Chunk::TrailerStart,
            (Chunk::SizeLf(size), b'\n') => {
                self.receive(size, limits)?;
                Chunk::Data(size)
            }
            (Chunk::DataCr, b'\r') => Chunk::DataLf,
            (Chunk::DataLf, b'\n') => Chunk::Start,
            (Chunk::TrailerStart, b'\r') => {
                if self.trailer_bytes > 0 {
                    self.trailer(limits)?;
                }
                Chunk::EndLf
            }
            (Chunk::TrailerStart | Chunk::Trailer, b'\n') => return Err(ParseError::Trailer),
            (Chunk::Trailer, b'\r') => {
                self.trailer(limits)?;
                Chunk::TrailerLf
            }
            (Chunk::TrailerStart | Chunk::Trailer, _) => {
                self.trailer(limits)?;
                self.trailer_line.push(byte);
                Chunk::Trailer
            }
            (Chunk::TrailerLf, b'\n') => {
                self.trailer(limits)?;
                if self.trailers.len() >= limits.headers {
                    return Err(ParseError::TrailersTooLarge);
                }
                header_line(&self.trailer_line, &mut self.trailers)
                    .map_err(|_| ParseError::Trailer)?;
                self.trailer_line.clear();
                Chunk::TrailerStart
            }
            (Chunk::TrailerLf, _) => return Err(ParseError::Trailer),
            (Chunk::EndLf, b'\n') => {
                if self.trailer_bytes > 0 {
                    self.trailer(limits)?;
                }
                return Ok(None);
            }
            (
                Chunk::SizeLf(_) | Chunk::DataCr | Chunk::DataLf | Chunk::EndLf | Chunk::Data(_),
                _,
            ) => return Err(ParseError::ChunkFraming),
        };
        Ok(Some(next))
    }

    fn extension(&mut self, limits: &Limits) -> Result<(), ParseError> {
        self.extensions = self.extensions.saturating_add(1);
        if self.extensions > limits.chunk_extensions {
            return Err(ParseError::ChunkExtensionsTooLong);
        }
        Ok(())
    }

    fn trailer(&mut self, limits: &Limits) -> Result<(), ParseError> {
        self.trailer_bytes = self.trailer_bytes.saturating_add(1);
        if self.trailer_bytes > limits.trailers {
            return Err(ParseError::TrailersTooLarge);
        }
        Ok(())
    }
}

/// The first `remaining` bytes of the input, or all of it, and their count.
fn front(input: &[u8], remaining: u64) -> (&[u8], u64) {
    let most = usize::try_from(remaining).unwrap_or(usize::MAX);
    let data = input.get(..most).unwrap_or(input);
    (data, u64::try_from(data.len()).unwrap_or(u64::MAX))
}

/// A `Content-Length`: digits only, no sign.
pub(crate) fn length(text: &[u8]) -> Result<u64, ParseError> {
    if text.is_empty() {
        return Err(ParseError::ContentLength);
    }
    text.iter().try_fold(0_u64, |total, &byte| {
        let digit = byte
            .checked_sub(b'0')
            .filter(|&digit| digit < 10)
            .ok_or(ParseError::ContentLength)?;
        total
            .checked_mul(10)
            .and_then(|n| n.checked_add(u64::from(digit)))
            .ok_or(ParseError::ContentLength)
    })
}

/// The framing the headers announce, if they announce one. `lists` lets a `Content-Length` value be a comma list, as
/// hyper's client does and its server does not.
pub(crate) fn announced(
    headers: &HeaderMap,
    http10: bool,
    lists: bool,
) -> Result<Option<Framing>, ParseError> {
    let mut encodings = headers.get_all("transfer-encoding");
    if let Some(encoding) = encodings.next() {
        if http10 {
            return Err(ParseError::TransferEncodingOnHttp10);
        }
        // `net/http` judges the coding first
        if encodings.next().is_some() || !encoding.eq_ignore_ascii_case(b"chunked") {
            return Err(ParseError::TransferEncoding);
        }
        if headers.contains("content-length") {
            return Err(ParseError::AmbiguousFraming);
        }
        return Ok(Some(Framing::Chunked));
    }
    let mut found = None;
    for value in headers.get_all("content-length") {
        for item in value.split(|&byte| lists && byte == b',') {
            let next = length(if lists { item.trim_ascii() } else { item })?;
            if found.is_some_and(|known| known != next) {
                return Err(ParseError::ContentLength);
            }
            found = Some(next);
        }
    }
    match found {
        Some(0) => Ok(Some(Framing::Empty)),
        Some(n) if n > u64::MAX.saturating_sub(2) => Err(ParseError::ContentLengthTooLarge),
        Some(n) => Ok(Some(Framing::Length(n))),
        None => Ok(None),
    }
}
