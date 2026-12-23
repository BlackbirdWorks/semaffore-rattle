//! An iterative pull reader: nesting is a list on the heap, so no input can overflow the stack.

use crate::{Error, ErrorKind, Number};

/// `serde_json`'s limit: the array or object that would be the 128th open one is refused.
const RECURSION_LIMIT: usize = 128;

const REPLACEMENT: u32 = 0xFFFD;

/// One step through a text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event<'a> {
    /// `{`
    BeginObject,
    /// `}`
    EndObject,
    /// `[`
    BeginArray,
    /// `]`
    EndArray,
    /// The name of a member; its value comes next.
    Key(String),
    /// A string value.
    String(String),
    /// A number, as written.
    Number(&'a str),
    /// `true` or `false`
    Bool(bool),
    /// `null`
    Null,
}

#[derive(Debug, Clone, Copy)]
enum State {
    Value,
    Colon,
    ArrayStart,
    ObjectStart,
    AfterValue,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Value,
    Syntax,
}

/// A JSON text read one [`Event`] at a time.
#[derive(Debug)]
pub struct Reader<'a> {
    text: &'a [u8],
    at: usize,
    /// The open containers, the innermost last: `true` for an object.
    open: Vec<bool>,
    state: State,
    mode: Mode,
    failed: Option<Error>,
}

/// Whether `text` is one JSON value by the check of `serde_json`'s `IgnoredAny`: any depth, any size of number and
/// any surrogate escape.
#[must_use]
pub fn is_json(text: &[u8]) -> bool {
    let mut reader = Reader::syntax(text);
    loop {
        match reader.next_event() {
            Ok(Some(_)) => {}
            Ok(None) => return true,
            Err(_) => return false,
        }
    }
}

impl<'a> Reader<'a> {
    /// Read as `serde_json` reads into a `Value`: at most 127 open containers, numbers within the range of a float,
    /// and no surrogate escape without its partner.
    #[must_use]
    pub fn new(text: &'a [u8]) -> Self {
        Self::with_mode(text, Mode::Value)
    }

    /// Check syntax alone, as `IgnoredAny` does; a surrogate escape without its partner is read as U+FFFD.
    #[must_use]
    pub fn syntax(text: &'a [u8]) -> Self {
        Self::with_mode(text, Mode::Syntax)
    }

    fn with_mode(text: &'a [u8], mode: Mode) -> Self {
        Self {
            text,
            at: 0,
            open: Vec::new(),
            state: State::Value,
            mode,
            failed: None,
        }
    }

    /// The next step, or `None` after the value and the end of the text.
    ///
    /// # Errors
    /// [`Error`] at the first place the text is not JSON; every later call gives the same error.
    pub fn next_event(&mut self) -> Result<Option<Event<'a>>, Error> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        let result = self.step();
        if let Err(error) = result {
            self.failed = Some(error);
        }
        result
    }

    fn step(&mut self) -> Result<Option<Event<'a>>, Error> {
        match self.state {
            State::Value => self.value(),
            State::Colon => match self.skip_space() {
                Some(b':') => {
                    self.bump();
                    self.value()
                }
                Some(_) => Err(self.peek_error(ErrorKind::ExpectedColon)),
                None => Err(self.peek_error(ErrorKind::EofObject)),
            },
            State::ArrayStart => match self.skip_space() {
                Some(b']') => Ok(Some(self.close(Event::EndArray))),
                Some(_) => self.value(),
                None => Err(self.peek_error(ErrorKind::EofList)),
            },
            State::ObjectStart => match self.skip_space() {
                Some(b'}') => Ok(Some(self.close(Event::EndObject))),
                Some(b'"') => self.key(),
                Some(_) => Err(self.peek_error(ErrorKind::KeyNotString)),
                None => Err(self.peek_error(ErrorKind::EofObject)),
            },
            State::AfterValue => self.after_value(),
            State::Done => Ok(None),
        }
    }

    fn after_value(&mut self) -> Result<Option<Event<'a>>, Error> {
        let next = self.skip_space();
        match (self.open.last(), next) {
            (None, None) => {
                self.state = State::Done;
                Ok(None)
            }
            (None, Some(_)) => Err(self.peek_error(ErrorKind::TrailingCharacters)),
            (Some(false), Some(b',')) => {
                self.bump();
                if self.skip_space() == Some(b']') {
                    return Err(self.peek_error(ErrorKind::TrailingComma));
                }
                self.value()
            }
            (Some(false), Some(b']')) => Ok(Some(self.close(Event::EndArray))),
            (Some(false), Some(_)) => Err(self.peek_error(ErrorKind::ExpectedListEnd)),
            (Some(false), None) => Err(self.peek_error(ErrorKind::EofList)),
            (Some(true), Some(b',')) => {
                self.bump();
                match self.skip_space() {
                    Some(b'"') => self.key(),
                    Some(b'}') => Err(self.peek_error(ErrorKind::TrailingComma)),
                    Some(_) => Err(self.peek_error(ErrorKind::KeyNotString)),
                    None => Err(self.peek_error(ErrorKind::EofValue)),
                }
            }
            (Some(true), Some(b'}')) => Ok(Some(self.close(Event::EndObject))),
            (Some(true), Some(_)) => Err(self.peek_error(ErrorKind::ExpectedObjectEnd)),
            (Some(true), None) => Err(self.peek_error(ErrorKind::EofObject)),
        }
    }

    fn value(&mut self) -> Result<Option<Event<'a>>, Error> {
        let Some(first) = self.skip_space() else {
            return Err(self.peek_error(ErrorKind::EofValue));
        };
        self.state = State::AfterValue;
        let event = match first {
            b'{' => {
                self.enter(true)?;
                Event::BeginObject
            }
            b'[' => {
                self.enter(false)?;
                Event::BeginArray
            }
            b'"' => Event::String(self.string()?),
            b'-' | b'0'..=b'9' => Event::Number(self.number()?),
            b't' => self.ident(b"true", Event::Bool(true))?,
            b'f' => self.ident(b"false", Event::Bool(false))?,
            b'n' => self.ident(b"null", Event::Null)?,
            _ => return Err(self.peek_error(ErrorKind::ExpectedValue)),
        };
        Ok(Some(event))
    }

    fn key(&mut self) -> Result<Option<Event<'a>>, Error> {
        let name = self.string()?;
        self.state = State::Colon;
        Ok(Some(Event::Key(name)))
    }

    fn enter(&mut self, object: bool) -> Result<(), Error> {
        if self.mode == Mode::Value && self.open.len().saturating_add(1) >= RECURSION_LIMIT {
            return Err(self.peek_error(ErrorKind::RecursionLimit));
        }
        self.bump();
        self.open.push(object);
        self.state = if object {
            State::ObjectStart
        } else {
            State::ArrayStart
        };
        Ok(())
    }

    fn close(&mut self, event: Event<'a>) -> Event<'a> {
        self.bump();
        self.open.pop();
        self.state = State::AfterValue;
        event
    }

    fn peek(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    fn bump(&mut self) {
        self.at = self.at.saturating_add(1);
    }

    fn take(&mut self) -> Option<u8> {
        let byte = self.peek();
        if byte.is_some() {
            self.bump();
        }
        byte
    }

    fn skip_space(&mut self) -> Option<u8> {
        while let Some(b' ' | b'\n' | b'\t' | b'\r') = self.peek() {
            self.bump();
        }
        self.peek()
    }

    /// An error at the bytes read so far.
    fn error(&self, kind: ErrorKind) -> Error {
        Error::at(kind, self.text, self.at)
    }

    /// An error at the byte that is next, which counts as read.
    fn peek_error(&self, kind: ErrorKind) -> Error {
        Error::at(kind, self.text, self.at.saturating_add(1))
    }

    fn ident(&mut self, word: &[u8], event: Event<'a>) -> Result<Event<'a>, Error> {
        for &expected in word {
            match self.take() {
                Some(byte) if byte == expected => {}
                Some(_) => return Err(self.error(ErrorKind::ExpectedIdent)),
                None => return Err(self.error(ErrorKind::EofValue)),
            }
        }
        Ok(event)
    }

    fn digits(&mut self) -> usize {
        let start = self.at;
        while let Some(b'0'..=b'9') = self.peek() {
            self.bump();
        }
        self.at.saturating_sub(start)
    }

    fn number(&mut self) -> Result<&'a str, Error> {
        let start = self.at;
        if self.peek() == Some(b'-') {
            self.bump();
        }
        let mut zero = true;
        match self.take() {
            Some(b'0') => {
                if let Some(b'0'..=b'9') = self.peek() {
                    return Err(self.peek_error(ErrorKind::InvalidNumber));
                }
            }
            Some(b'1'..=b'9') => {
                zero = false;
                self.digits();
            }
            Some(_) => return Err(self.error(ErrorKind::InvalidNumber)),
            None => return Err(self.error(ErrorKind::EofValue)),
        }
        if self.peek() == Some(b'.') {
            self.bump();
            let from = self.at;
            if self.digits() == 0 {
                let kind = if self.peek().is_some() {
                    ErrorKind::InvalidNumber
                } else {
                    ErrorKind::EofValue
                };
                return Err(self.peek_error(kind));
            }
            let fraction = self.text.get(from..self.at).unwrap_or_default();
            zero = zero && fraction.iter().all(|&b| b == b'0');
        }
        if let Some(b'e' | b'E') = self.peek() {
            self.bump();
            self.exponent(zero)?;
        }
        let written = self.text.get(start..self.at).unwrap_or_default();
        // only ASCII bytes were taken, so this cannot fail
        let written =
            std::str::from_utf8(written).map_err(|_| self.error(ErrorKind::InvalidNumber))?;
        if self.mode == Mode::Value && Number::from_text(written).is_none() {
            return Err(self.error(ErrorKind::NumberOutOfRange));
        }
        Ok(written)
    }

    fn exponent(&mut self, zero: bool) -> Result<(), Error> {
        let mut positive = true;
        if let Some(sign @ (b'+' | b'-')) = self.peek() {
            positive = sign == b'+';
            self.bump();
        }
        let mut exponent: i32 = match self.take() {
            Some(byte @ b'0'..=b'9') => i32::from(byte.saturating_sub(b'0')),
            Some(_) => return Err(self.error(ErrorKind::InvalidNumber)),
            None => return Err(self.error(ErrorKind::EofValue)),
        };
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            self.bump();
            let digit = i32::from(byte.saturating_sub(b'0'));
            match exponent.checked_mul(10).and_then(|e| e.checked_add(digit)) {
                Some(next) => exponent = next,
                // `serde_json` stops at the digit that overflows, if the number cannot be 0
                None if self.mode == Mode::Value && positive && !zero => {
                    return Err(self.error(ErrorKind::NumberOutOfRange));
                }
                None => {
                    self.digits();
                }
            }
        }
        Ok(())
    }

    /// A string from its opening quote.
    fn string(&mut self) -> Result<String, Error> {
        self.bump();
        let mut decoded = Vec::new();
        let mut from = self.at;
        loop {
            match self.peek() {
                None => return Err(self.error(ErrorKind::EofString)),
                Some(b'"') => break,
                Some(b'\\') => {
                    decoded.extend_from_slice(self.text.get(from..self.at).unwrap_or_default());
                    self.bump();
                    self.escape(&mut decoded)?;
                    from = self.at;
                }
                Some(0..=0x1F) => {
                    self.bump();
                    return Err(self.error(ErrorKind::ControlCharacter));
                }
                Some(_) => self.bump(),
            }
        }
        decoded.extend_from_slice(self.text.get(from..self.at).unwrap_or_default());
        self.bump();
        let length = decoded.len();
        String::from_utf8(decoded).map_err(|error| {
            let valid = error.utf8_error().valid_up_to();
            self.error(ErrorKind::InvalidUnicode)
                .back(length.saturating_sub(valid))
        })
    }

    /// The rest of an escape, after its `\`.
    fn escape(&mut self, out: &mut Vec<u8>) -> Result<(), Error> {
        let byte = match self.take() {
            Some(byte @ (b'"' | b'\\' | b'/')) => byte,
            Some(b'b') => 0x08,
            Some(b'f') => 0x0C,
            Some(b'n') => b'\n',
            Some(b'r') => b'\r',
            Some(b't') => b'\t',
            Some(b'u') => return self.unicode(out),
            Some(_) => return Err(self.error(ErrorKind::InvalidEscape)),
            None => return Err(self.error(ErrorKind::EofString)),
        };
        out.push(byte);
        Ok(())
    }

    fn hex(&mut self) -> Result<u32, Error> {
        let end = self.at.saturating_add(4);
        let Some(digits) = self.text.get(self.at..end) else {
            self.at = self.text.len();
            return Err(self.error(ErrorKind::EofString));
        };
        self.at = end;
        let mut code = 0_u32;
        for &digit in digits {
            // Rattle's `char` has no `to_digit`
            let value = match digit {
                b'0'..=b'9' => digit.saturating_sub(b'0'),
                b'a'..=b'f' => digit.saturating_sub(b'a').saturating_add(10),
                b'A'..=b'F' => digit.saturating_sub(b'A').saturating_add(10),
                _ => return Err(self.error(ErrorKind::InvalidEscape)),
            };
            code = code.saturating_mul(16).saturating_add(u32::from(value));
        }
        Ok(code)
    }

    /// A surrogate without its partner: refused, or in syntax mode written as U+FFFD.
    fn lone(&self, kind: ErrorKind, out: &mut Vec<u8>) -> Result<(), Error> {
        if self.mode == Mode::Value {
            return Err(self.error(kind));
        }
        push_code(out, REPLACEMENT);
        Ok(())
    }

    /// The rest of a `\u` escape, with the escape that follows a leading surrogate.
    fn unicode(&mut self, out: &mut Vec<u8>) -> Result<(), Error> {
        let mut code = self.hex()?;
        while let 0xD800..=0xDBFF = code {
            match self.peek() {
                Some(b'\\') => self.bump(),
                Some(_) => {
                    if self.mode == Mode::Value {
                        self.bump();
                    }
                    return self.lone(ErrorKind::UnexpectedEndOfHexEscape, out);
                }
                None => return Err(self.error(ErrorKind::EofString)),
            }
            match self.peek() {
                Some(b'u') => self.bump(),
                Some(_) => {
                    if self.mode == Mode::Value {
                        self.bump();
                    }
                    self.lone(ErrorKind::UnexpectedEndOfHexEscape, out)?;
                    return self.escape(out);
                }
                None => return Err(self.error(ErrorKind::EofString)),
            }
            let low = self.hex()?;
            if let 0xDC00..=0xDFFF = low {
                let high = code.saturating_sub(0xD800).saturating_mul(0x400);
                let pair = high
                    .saturating_add(low.saturating_sub(0xDC00))
                    .saturating_add(0x1_0000);
                push_code(out, pair);
                return Ok(());
            }
            self.lone(ErrorKind::LoneSurrogate, out)?;
            code = low;
        }
        if let 0xDC00..=0xDFFF = code {
            return self.lone(ErrorKind::LoneSurrogate, out);
        }
        push_code(out, code);
        Ok(())
    }
}

fn push_code(out: &mut Vec<u8>, code: u32) {
    let c = char::from_u32(code).unwrap_or(char::REPLACEMENT_CHARACTER);
    let mut buffer = [0_u8; 4];
    out.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
}
