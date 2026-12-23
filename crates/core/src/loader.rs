//! Loading of flag set files and flag files. Only what the published state needs is here so far.

/// Why a document that was read is refused. The text is what the log and the status say: it names no value.
#[derive(Debug)]
#[allow(dead_code)] // until the loader lands
pub(crate) enum Refusal {
    NotUtf8,
    /// The redacted text of the reader.
    Document(String),
    Structure {
        count: usize,
        first: &'static str,
        flags: String,
    },
    FlagCheck {
        count: usize,
        flags: String,
    },
    /// The name or the API keys of a flag set file.
    SetFile(String),
}

const NOT_UTF8: &str = "the object is not a valid document: decode error";

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotUtf8 => f.write_str(NOT_UTF8),
            Self::Document(text) | Self::SetFile(text) => f.write_str(text),
            Self::Structure {
                count,
                first,
                flags,
            } => write!(
                f,
                "the object is not valid: {count} problems, first problem: {first}, in flags {flags}"
            ),
            Self::FlagCheck { count, flags } => write!(
                f,
                "the object is not valid: {count} flags do not pass the flag check: {flags}"
            ),
        }
    }
}

impl std::error::Error for Refusal {}
