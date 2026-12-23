//! What an error of the client layer means: semaffore's one table of the reply codes, and the hash slot of a key.

use sr_core::poll::Class;
use sr_core::segments::StoreError;
use sr_resp::ServerError;

use crate::client::ClientError;

/// The reply of the server to a write or a single read, by its code (semaphore `exporter/kvusage` `judge.go`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteError {
    /// `READONLY`: the endpoint is a replica. The write is owed and not retried now (`readOnlyVerdict`).
    ReadOnly,
    /// A reply that Go drops for good (`refusedForGood`: `ERR`, `NOPERM`, `WRONGTYPE`), with the command the reply
    /// names (`'set' command` in the text of a `NOPERM`), in lower case.
    Refused {
        /// The reply code.
        code: String,
        /// The command the reply names, if it does.
        command: Option<String>,
    },
    /// Any other reply (`LOADING`, `MASTERDOWN`, `BUSY`, `TRYAGAIN`, `CLUSTERDOWN`, `OOM`, `EXECABORT`, a reply with no
    /// code word): nothing was applied, the counts stay owed and are sent again.
    Owed,
    /// No answer: a timeout, a lost connection. The transaction may have been applied.
    Lost,
}

/// The server code of an error reply, `None` for a failure with no reply or a text with no code word (Go
/// `replyCodeOf` / `NewReplyError`: a text with no code word is never `ERR`).
#[must_use]
pub fn reply_code(err: &ClientError) -> Option<String> {
    err.server_error()
        .and_then(ServerError::code)
        .map(str::to_owned)
}

/// Does the error say that the user may not run a command (semaphore `valkeysegment.isDenied`)?
#[must_use]
pub fn is_denied(err: &ClientError) -> bool {
    err.server_error().is_some_and(ServerError::is_denied)
}

/// Does the error refuse `MULTI` or `EXEC` themselves? A refused queued command is that lookup's error.
#[must_use]
pub fn is_transaction_denied(err: &ClientError) -> bool {
    err.server_error()
        .is_some_and(ServerError::is_transaction_denied)
}

/// Is the error a stream that cannot be trusted (semaphore `isMalformed`)?
#[must_use]
pub const fn is_malformed(err: &ClientError) -> bool {
    matches!(err, ClientError::Malformed(_))
}

/// The [`StoreError`] of a client error. `READONLY` is a fault of the configuration that a retry cannot cure.
#[must_use]
pub fn classify(err: &ClientError) -> StoreError {
    match err {
        ClientError::Timeout | ClientError::Connection(_) | ClientError::NoPrimary => {
            StoreError::Unavailable
        }
        ClientError::Server(_) | ClientError::Refused(_) => match err.server_error() {
            Some(reply) if reply.is_read_only() => StoreError::ReadOnly,
            Some(reply) if reply.code() == Some("WRONGTYPE") => StoreError::WrongType,
            _ => StoreError::Protocol,
        },
        ClientError::Malformed(_) | ClientError::Aborted | ClientError::Request => {
            StoreError::Protocol
        }
    }
}

/// The [`WriteError`] of a client error (Go `judge`, `refusedForGood`, `readOnlyVerdict`).
#[must_use]
pub fn classify_write(err: &ClientError) -> WriteError {
    match err {
        ClientError::Timeout
        | ClientError::Connection(_)
        | ClientError::Malformed(_)
        | ClientError::NoPrimary => WriteError::Lost,
        ClientError::Aborted | ClientError::Request => WriteError::Owed,
        ClientError::Server(_) | ClientError::Refused(_) => {
            let Some(reply) = err.server_error() else {
                return WriteError::Owed;
            };
            match reply.code() {
                Some("READONLY") => WriteError::ReadOnly,
                Some(code @ ("NOPERM" | "WRONGTYPE" | "ERR")) => WriteError::Refused {
                    code: code.to_owned(),
                    command: reply.named_command(),
                },
                _ if reply.is_read_only() => WriteError::ReadOnly,
                _ => WriteError::Owed,
            }
        }
    }
}

/// The hash slot of a key: only the part inside the first non-empty `{...}` counts.
#[must_use]
pub fn slot_of(key: &str) -> u16 {
    sr_resp::key_slot(key.as_bytes())
}

/// The class of a client error for the start check (semaphore `connectcheck.Classify` and `OfReplyCode`), decided by the
/// kind of the error, never by a word in a server text.
#[must_use]
pub fn classify_check(err: &ClientError) -> Class {
    match err {
        ClientError::Timeout => Class::Timeout,
        ClientError::Connection("refused") => Class::Refused,
        ClientError::Connection("the name does not resolve") => Class::Dns,
        ClientError::Server(_) | ClientError::Refused(_) => {
            match err.server_error().and_then(ServerError::code) {
                Some("NOPERM") => Class::Permission,
                Some("WRONGPASS" | "NOAUTH") => Class::Auth,
                _ => Class::Other,
            }
        }
        ClientError::Connection(_)
        | ClientError::Malformed(_)
        | ClientError::Aborted
        | ClientError::Request
        | ClientError::NoPrimary => Class::Other,
    }
}
