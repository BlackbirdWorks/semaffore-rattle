use std::fmt;

/// What is wrong with a text. The [`Display`](fmt::Display) texts are those of `serde_json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// The text ends inside an array.
    EofList,
    /// The text ends inside an object.
    EofObject,
    /// The text ends inside a string.
    EofString,
    /// The text ends where a value or the rest of one is due.
    EofValue,
    /// No `:` after a name.
    ExpectedColon,
    /// No `,` or `]` after an element.
    ExpectedListEnd,
    /// No `,` or `}` after a member.
    ExpectedObjectEnd,
    /// A misspelt `true`, `false` or `null`.
    ExpectedIdent,
    /// No value where one is due.
    ExpectedValue,
    /// An escape that JSON does not have.
    InvalidEscape,
    /// A number that JSON does not allow.
    InvalidNumber,
    /// A number past the range of a float.
    NumberOutOfRange,
    /// A string that is not UTF-8.
    InvalidUnicode,
    /// A control character in a string.
    ControlCharacter,
    /// A name that is no string.
    KeyNotString,
    /// A surrogate escape without its partner.
    LoneSurrogate,
    /// A `,` before the end of an array or an object.
    TrailingComma,
    /// Text after the value.
    TrailingCharacters,
    /// A leading surrogate followed by something else than an escape.
    UnexpectedEndOfHexEscape,
    /// A value nested 128 deep.
    RecursionLimit,
}

impl ErrorKind {
    const fn message(self) -> &'static str {
        match self {
            Self::EofList => "EOF while parsing a list",
            Self::EofObject => "EOF while parsing an object",
            Self::EofString => "EOF while parsing a string",
            Self::EofValue => "EOF while parsing a value",
            Self::ExpectedColon => "expected `:`",
            Self::ExpectedListEnd => "expected `,` or `]`",
            Self::ExpectedObjectEnd => "expected `,` or `}`",
            Self::ExpectedIdent => "expected ident",
            Self::ExpectedValue => "expected value",
            Self::InvalidEscape => "invalid escape",
            Self::InvalidNumber => "invalid number",
            Self::NumberOutOfRange => "number out of range",
            Self::InvalidUnicode => "invalid unicode code point",
            Self::ControlCharacter => {
                "control character (\\u0000-\\u001F) found while parsing a string"
            }
            Self::KeyNotString => "key must be a string",
            Self::LoneSurrogate => "lone leading surrogate in hex escape",
            Self::TrailingComma => "trailing comma",
            Self::TrailingCharacters => "trailing characters",
            Self::UnexpectedEndOfHexEscape => "unexpected end of hex escape",
            Self::RecursionLimit => "recursion limit exceeded",
        }
    }
}

/// A text that is not JSON, with the place as `serde_json` counts it: lines from 1, and the column in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    line: usize,
    column: usize,
}

impl Error {
    /// The place after the first `read` bytes of `text`.
    pub(crate) fn at(kind: ErrorKind, text: &[u8], read: usize) -> Self {
        let before = text.get(..read).unwrap_or(text);
        let line = before
            .iter()
            .filter(|&&b| b == b'\n')
            .count()
            .saturating_add(1);
        let column = before.iter().rev().take_while(|&&b| b != b'\n').count();
        Self { kind, line, column }
    }

    /// The same error, `back` columns earlier.
    pub(crate) fn back(self, back: usize) -> Self {
        Self {
            column: self.column.saturating_sub(back),
            ..self
        }
    }

    /// What is wrong.
    #[must_use]
    pub fn kind(&self) -> &ErrorKind {
        &self.kind
    }

    /// The line, from 1.
    #[must_use]
    pub fn line(&self) -> usize {
        self.line
    }

    /// The column, in bytes.
    #[must_use]
    pub fn column(&self) -> usize {
        self.column
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} at line {} column {}",
            self.kind.message(),
            self.line,
            self.column
        )
    }
}

impl std::error::Error for Error {}
