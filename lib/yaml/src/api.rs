//! The public pull parsers, over the machine of this crate.

use crate::parser::{Halt, Machine};
use crate::scanner::Scanner;
use crate::token::{Kind, Origin, Stop};
use crate::{Error, Event, Mark, Marked, Token, TokenFault, TokenKind};

/// The events of one input, one at a time.
///
/// ```
/// use sr_yaml::{Event, Parser};
///
/// let mut parser = Parser::new(b"a: 1")?;
/// assert_eq!(parser.next_event()?.map(|m| m.event), Some(Event::StreamStart));
/// # Ok::<(), sr_yaml::Error>(())
/// ```
pub struct Parser<'input> {
    machine: Machine<'input>,
    /// The stream has ended or failed.
    done: bool,
    context: Option<(&'static str, Mark)>,
}

impl std::fmt::Debug for Parser<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parser")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

/// The context libyaml gives with a fault, when it has one.
fn context(stop: &Stop) -> Option<(&'static str, Mark)> {
    stop.context.filter(|(text, _)| !text.is_empty())
}

impl<'input> Parser<'input> {
    /// A parser of `input`: UTF-8, or UTF-16 with its byte order mark.
    ///
    /// # Errors
    /// None; the `Result` is the shape of `semaffore-yaml`.
    pub fn new(input: &'input [u8]) -> Result<Self, Error> {
        Ok(Self {
            machine: Machine::new(input),
            done: false,
            context: None,
        })
    }

    /// The next event; `None` after [`Event::StreamEnd`] or an error.
    ///
    /// # Errors
    /// [`Error::Syntax`] when the input is not YAML, [`Error::NotUtf8`] when the escapes of a tag are not UTF-8.
    pub fn next_event(&mut self) -> Result<Option<Marked>, Error> {
        if self.done {
            return Ok(None);
        }
        let parsed = self.machine.parse();
        self.done = !matches!(&parsed, Ok(Some(marked)) if marked.event != Event::StreamEnd);
        parsed.map_err(|halt| match halt {
            Halt::NotUtf8(mark) => Error::NotUtf8 { mark },
            Halt::Stop(stop) => {
                self.context = context(&stop);
                Error::Syntax {
                    problem: stop.problem,
                    mark: (stop.origin != Origin::Reader).then_some(stop.problem_mark),
                }
            }
        })
    }

    /// What was being read when the last fault was found, and where that started, as libyaml words it.
    #[must_use]
    pub fn error_context(&self) -> Option<(&'static str, Mark)> {
        self.context
    }
}

/// The scanner tokens of one input, one at a time.
///
/// ```
/// use sr_yaml::{TokenKind, Tokens};
///
/// let mut tokens = Tokens::new(b"a")?;
/// let first = tokens.next_token().map_err(|fault| fault.problem)?;
/// assert_eq!(first.map(|token| token.kind), Some(TokenKind::Other));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Tokens<'input> {
    scanner: Scanner<'input>,
    done: bool,
}

impl std::fmt::Debug for Tokens<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tokens")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl<'input> Tokens<'input> {
    /// A scanner of `input`, as [`Parser::new`].
    ///
    /// # Errors
    /// None; the `Result` is the shape of `semaffore-yaml`.
    pub fn new(input: &'input [u8]) -> Result<Self, Error> {
        Ok(Self {
            scanner: Scanner::new(input),
            done: false,
        })
    }

    /// The next token; `None` after the end of the stream or a fault.
    ///
    /// # Errors
    /// The scanner can not read on.
    pub fn next_token(&mut self) -> Result<Option<Token>, TokenFault> {
        if self.done {
            return Ok(None);
        }
        let token = self.scanner.peek_token().map(|token| {
            token.map(|token| {
                let kind = match token.kind {
                    Kind::StreamEnd => TokenKind::StreamEnd,
                    Kind::BlockEnd => TokenKind::BlockEnd,
                    _ => TokenKind::Other,
                };
                Token {
                    kind,
                    start: token.start,
                }
            })
        });
        match token {
            Ok(token) => {
                self.scanner.skip_token();
                self.done = token.is_none_or(|token| token.kind == TokenKind::StreamEnd);
                Ok(token)
            }
            Err(stop) => {
                self.done = true;
                // a fault without a context of its own is at the character it was found on
                let start = stop.context.map_or(stop.problem_mark, |(_, mark)| mark);
                Err(TokenFault {
                    problem: stop.problem,
                    start: (stop.origin == Origin::Scanner).then_some(start),
                })
            }
        }
    }
}
