//! The tokens between the scanner and the parser.

use crate::{Mark, ScalarStyle};

/// What a token is. Tags are bytes: their `%` escapes need not make UTF-8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    StreamStart,
    StreamEnd,
    VersionDirective(i32, i32),
    TagDirective { handle: Vec<u8>, prefix: Vec<u8> },
    DocumentStart,
    DocumentEnd,
    BlockSequenceStart,
    BlockMappingStart,
    BlockEnd,
    FlowSequenceStart,
    FlowSequenceEnd,
    FlowMappingStart,
    FlowMappingEnd,
    BlockEntry,
    FlowEntry,
    Key,
    Value,
    Alias(String),
    Anchor(String),
    Tag { handle: Vec<u8>, suffix: Vec<u8> },
    Scalar { value: String, style: ScalarStyle },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Lexeme {
    pub(crate) kind: Kind,
    pub(crate) start: Mark,
    pub(crate) end: Mark,
}

/// Why the reader, the scanner or the parser stops, as libyaml records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stop {
    /// Which of the three stopped.
    pub(crate) origin: Origin,
    pub(crate) problem: &'static str,
    /// Meaningless for a fault of the reader.
    pub(crate) problem_mark: Mark,
    pub(crate) context: Option<(&'static str, Mark)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    Reader,
    Scanner,
    Parser,
}
