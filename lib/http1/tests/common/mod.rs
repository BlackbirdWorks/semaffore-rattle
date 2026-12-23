//! Drives a parser over pieces of a byte stream and keeps what it said.
#![allow(
    dead_code,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use sr_http1::{Event, Limits, ParseError, RequestParser, ResponseParser};

/// hyper's defaults as semaffore sets them, with the 64 KiB body limit of the evaluation routes.
pub fn limits() -> Limits {
    Limits::new((1 << 20) + 4096, 64 * 1024)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Seen {
    pub head: String,
    pub body: Vec<u8>,
    pub trailers: String,
    pub done: bool,
    pub error: Option<ParseError>,
    pub consumed: usize,
}

/// The bytes taken, and what they made: its kind, its text and its data.
pub type Stepped<'a> = Result<(usize, Option<(Kind, String, &'a [u8])>), ParseError>;

pub trait Parse {
    fn step<'a>(&mut self, input: &'a [u8]) -> Stepped<'a>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum Kind {
    Head,
    Data,
    End,
}

fn fields(headers: &sr_http1::HeaderMap) -> String {
    headers
        .iter()
        .map(|(name, value)| format!("{name}={}", value.escape_ascii()))
        .collect::<Vec<_>>()
        .join(";")
}

impl Parse for RequestParser {
    fn step<'a>(&mut self, input: &'a [u8]) -> Stepped<'a> {
        let (used, event) = self.feed(input)?;
        let event = event.map(|event| match event {
            Event::Head(head) => {
                let text = format!(
                    "{} {} {:?} [{}] ka={} expect={} {:?}",
                    head.method(),
                    head.path(),
                    head.version(),
                    head.query().unwrap_or("-"),
                    head.keep_alive(),
                    head.expect_continue(),
                    head.framing(),
                );
                (
                    Kind::Head,
                    format!("{text} {{{}}}", fields(head.headers())),
                    &input[..0],
                )
            }
            Event::Data(data) => (Kind::Data, String::new(), data),
            Event::End(trailers) => (Kind::End, fields(&trailers), &input[..0]),
        });
        Ok((used, event))
    }
}

impl Parse for ResponseParser {
    fn step<'a>(&mut self, input: &'a [u8]) -> Stepped<'a> {
        let (used, event) = self.feed(input)?;
        let event = event.map(|event| match event {
            Event::Head(head) => {
                let text = format!(
                    "{} {:?} ka={} {:?}",
                    head.status(),
                    head.version(),
                    head.keep_alive(),
                    head.framing(),
                );
                (
                    Kind::Head,
                    format!("{text} {{{}}}", fields(head.headers())),
                    &input[..0],
                )
            }
            Event::Data(data) => (Kind::Data, String::new(), data),
            Event::End(trailers) => (Kind::End, fields(&trailers), &input[..0]),
        });
        Ok((used, event))
    }
}

/// Feeds the pieces one after another, up to the end of the first message or the first error.
pub fn drive<P: Parse>(parser: &mut P, pieces: &[&[u8]]) -> Seen {
    let mut seen = Seen::default();
    for piece in pieces {
        let mut rest = *piece;
        let mut turns = 0_usize;
        loop {
            turns += 1;
            assert!(turns <= 2 * piece.len() + 8, "the parser makes no progress");
            match parser.step(rest) {
                Err(error) => {
                    seen.error = Some(error);
                    // the offset of the error depends on the split
                    seen.consumed = 0;
                    // so does how much of the body came before it
                    seen.body.clear();
                    return seen;
                }
                Ok((used, event)) => {
                    assert!(used <= rest.len(), "more consumed than given");
                    seen.consumed += used;
                    rest = &rest[used..];
                    match event {
                        Some((Kind::Head, text, _)) => seen.head = text,
                        Some((Kind::Data, _, data)) => seen.body.extend_from_slice(data),
                        Some((Kind::End, trailers, _)) => {
                            seen.trailers = trailers;
                            seen.done = true;
                            return seen;
                        }
                        None if rest.is_empty() => break,
                        None => assert!(used > 0, "stuck with input left"),
                    }
                }
            }
        }
    }
    seen
}

/// The outcome of the whole input, after checking that every split in two and one byte at a time say the same.
pub fn all_splits<P: Parse>(name: &str, make: impl Fn() -> P, input: &[u8]) -> Seen {
    let whole = drive(&mut make(), &[input]);
    // splitting a very long input at every offset is quadratic
    let step = (input.len() / 700).max(1);
    for at in (0..=input.len()).step_by(step) {
        let split = drive(&mut make(), &[&input[..at], &input[at..]]);
        assert_eq!(split, whole, "{name}: split at {at}");
    }
    let bytes: Vec<&[u8]> = input.chunks(1).collect();
    assert_eq!(
        drive(&mut make(), &bytes),
        whole,
        "{name}: one byte at a time"
    );
    whole
}

pub fn server() -> RequestParser {
    RequestParser::new(limits())
}

pub fn client(method: &str) -> ResponseParser {
    ResponseParser::new(limits(), method)
}
