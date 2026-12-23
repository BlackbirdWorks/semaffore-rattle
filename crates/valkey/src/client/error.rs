use std::error::Error;
use std::fmt;

use sr_resp::{DecodeError, Refusal, ServerError};

/// Why a call got no answer. No text holds a key or a credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    /// No answer in the I/O timeout.
    Timeout,
    /// The connection could not be made, or was lost.
    Connection(&'static str),
    /// The stream cannot be trusted: it does not parse, or a reply has no request.
    Malformed(Option<DecodeError>),
    /// The error reply of the server.
    Server(ServerError),
    /// A transaction that was refused; `multi` tells whether its commands then ran one by one.
    Refused(Box<Refusal>),
    /// `EXEC` answered null.
    Aborted,
    /// A request that cannot be written: a command with no name.
    Request,
    /// No address of a standalone connection is a primary.
    NoPrimary,
}

impl ClientError {
    /// The error reply that names the cause, when the server gave one.
    #[must_use]
    pub fn server_error(&self) -> Option<&ServerError> {
        match self {
            Self::Server(error) => Some(error),
            Self::Refused(refusal) => refusal
                .multi
                .as_ref()
                .or_else(|| refusal.queued.first().map(|(_, error)| error))
                .or(refusal.exec.as_ref()),
            Self::Timeout
            | Self::Connection(_)
            | Self::Malformed(_)
            | Self::Aborted
            | Self::Request
            | Self::NoPrimary => None,
        }
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("timed out"),
            Self::Connection(what) => write!(f, "the connection failed: {what}"),
            Self::Malformed(Some(error)) => write!(f, "the reply cannot be read: {error}"),
            Self::Malformed(None) => f.write_str("the reply cannot be read"),
            Self::Server(_) => f.write_str("the server refused the command"),
            Self::Refused(_) => f.write_str("the transaction was refused"),
            Self::Aborted => f.write_str("the transaction was aborted"),
            Self::Request => f.write_str("a command has no name"),
            Self::NoPrimary => f.write_str("No primary node found"),
        }
    }
}

impl Error for ClientError {}
