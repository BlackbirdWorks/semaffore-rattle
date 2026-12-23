use std::fmt;

/// What is wrong with a document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Longer than the cap the caller gave.
    TooLarge,
    /// Not UTF-8.
    InvalidUtf8,
    /// Ends inside markup or with elements open.
    UnexpectedEof,
    /// Markup or text out of place.
    Malformed,
    /// A document type or another declaration.
    DocType,
    /// An entity that is not one of the five predefined ones.
    UnknownEntity,
    /// A character reference that names no XML character.
    InvalidCharRef,
    /// A character XML does not allow.
    InvalidChar,
    /// An end tag that closes no open element of its name.
    MismatchedTag,
    /// Elements nested past [`crate::MAX_DEPTH`].
    TooDeep,
    /// An element with more than [`crate::MAX_ATTRIBUTES`] attributes.
    TooManyAttributes,
    /// An attribute named twice.
    DuplicateAttribute,
    /// A second element at the top.
    MultipleRoots,
    /// No element at all.
    NoRoot,
}

impl ErrorKind {
    fn message(self) -> &'static str {
        match self {
            Self::TooLarge => "document too large",
            Self::InvalidUtf8 => "invalid utf-8",
            Self::UnexpectedEof => "unexpected end of document",
            Self::Malformed => "malformed document",
            Self::DocType => "declarations are refused",
            Self::UnknownEntity => "unknown entity",
            Self::InvalidCharRef => "invalid character reference",
            Self::InvalidChar => "invalid character",
            Self::MismatchedTag => "mismatched tag",
            Self::TooDeep => "elements nested too deeply",
            Self::TooManyAttributes => "too many attributes",
            Self::DuplicateAttribute => "duplicate attribute",
            Self::MultipleRoots => "more than one root element",
            Self::NoRoot => "no root element",
        }
    }
}

/// Why a document is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    offset: usize,
}

impl Error {
    pub(crate) fn new(kind: ErrorKind, offset: usize) -> Self {
        Self { kind, offset }
    }

    /// What is wrong.
    #[must_use]
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The byte of the input where it was found.
    #[must_use]
    pub fn offset(&self) -> usize {
        self.offset
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "xml: {} at byte {}", self.kind.message(), self.offset)
    }
}

impl std::error::Error for Error {}
