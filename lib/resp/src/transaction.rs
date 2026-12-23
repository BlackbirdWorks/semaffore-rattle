use crate::{ServerError, Value};

/// What an accepted transaction did.
#[derive(Debug, Clone, PartialEq)]
pub enum TransactionOutcome {
    /// `EXEC` ran; one result for each command. A refused command does not undo the others.
    Committed(Vec<Result<Value, ServerError>>),
    /// `EXEC` answered null: a watched key changed and nothing ran.
    Aborted,
}

/// The error replies of a refused transaction.
///
/// When `multi` is set the server ran each following command at once, outside any transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// The refusal of `MULTI`.
    pub multi: Option<ServerError>,
    /// The refused commands by their place, from 0.
    pub queued: Vec<(usize, ServerError)>,
    /// The refusal of `EXEC`, usually `EXECABORT`.
    pub exec: Option<ServerError>,
}

/// A transaction that did not run as one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionError {
    /// `MULTI`, a command or `EXEC` was refused.
    Refused(Box<Refusal>),
    /// Not one reply for `MULTI`, each command and `EXEC`.
    ReplyCount {
        /// The number of replies needed.
        expected: usize,
        /// The number of replies given.
        got: usize,
    },
    /// A reply of a shape a transaction never has.
    Protocol,
}

impl TransactionError {
    /// The first error reply in wire order, the one that names the cause.
    #[must_use]
    pub fn first_error(&self) -> Option<&ServerError> {
        match self {
            Self::Refused(refusal) => refusal
                .multi
                .as_ref()
                .or_else(|| refusal.queued.first().map(|(_, error)| error))
                .or(refusal.exec.as_ref()),
            Self::ReplyCount { .. } | Self::Protocol => None,
        }
    }
}

impl std::fmt::Display for TransactionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(_) => f.write_str("the transaction was refused"),
            Self::ReplyCount { expected, got } => {
                write!(f, "a transaction needs {expected} replies, got {got}")
            }
            Self::Protocol => f.write_str("unexpected reply in a transaction"),
        }
    }
}

impl std::error::Error for TransactionError {}

fn error_of(value: &Value) -> Option<ServerError> {
    match value {
        Value::Error(text) => Some(ServerError::parse(text)),
        _ => None,
    }
}

/// Judges the replies of `MULTI`, `commands` queued commands and `EXEC`.
///
/// # Errors
/// [`TransactionError`].
pub fn read_transaction(
    commands: usize,
    replies: &[Value],
) -> Result<TransactionOutcome, TransactionError> {
    let expected = commands.saturating_add(2);
    let count = TransactionError::ReplyCount {
        expected,
        got: replies.len(),
    };
    if commands.checked_add(2) != Some(replies.len()) {
        return Err(count);
    }
    let Some((multi, rest)) = replies.split_first() else {
        return Err(count);
    };
    let Some((exec, queued)) = rest.split_last() else {
        return Err(count);
    };
    let multi_error = error_of(multi);
    if multi_error.is_none() && !matches!(multi, Value::Simple(text) if text == b"OK") {
        return Err(TransactionError::Protocol);
    }
    let mut refused = Vec::new();
    for (place, reply) in queued.iter().enumerate() {
        match error_of(reply) {
            Some(error) => refused.push((place, error)),
            None if multi_error.is_some()
                || matches!(reply, Value::Simple(text) if text == b"QUEUED") => {}
            None => return Err(TransactionError::Protocol),
        }
    }
    let exec_error = error_of(exec);
    if multi_error.is_some() || exec_error.is_some() {
        return Err(TransactionError::Refused(Box::new(Refusal {
            multi: multi_error,
            queued: refused,
            exec: exec_error,
        })));
    }
    if !refused.is_empty() {
        return Err(TransactionError::Protocol);
    }
    match exec {
        Value::Null => Ok(TransactionOutcome::Aborted),
        Value::Array(results) if results.len() == commands => Ok(TransactionOutcome::Committed(
            results
                .iter()
                .map(|result| error_of(result).map_or_else(|| Ok(result.clone()), Err))
                .collect(),
        )),
        _ => Err(TransactionError::Protocol),
    }
}
