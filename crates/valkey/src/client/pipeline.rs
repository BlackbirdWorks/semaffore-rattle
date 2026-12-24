use std::time::Duration;

use sr_resp::{encode_command, read_transaction, TransactionError, TransactionOutcome, Value};

use super::ClientError;

/// The commands of one round trip, plain or as one `MULTI`/`EXEC`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pipeline {
    commands: Vec<Vec<Vec<u8>>>,
    atomic: bool,
    asking: bool,
    /// See [`Pipeline::give_up_after`].
    silent_after: Option<Duration>,
}

impl Pipeline {
    /// An empty pipeline.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            commands: Vec::new(),
            atomic: false,
            asking: false,
            silent_after: None,
        }
    }

    /// Starts a command.
    pub fn cmd(&mut self, name: &str) -> &mut Self {
        self.commands.push(vec![name.as_bytes().to_vec()]);
        self
    }

    /// Adds an argument to the last command.
    pub fn arg(&mut self, argument: impl AsRef<[u8]>) -> &mut Self {
        if let Some(command) = self.commands.last_mut() {
            command.push(argument.as_ref().to_vec());
        }
        self
    }

    /// Runs the commands as one transaction.
    pub fn atomic(&mut self) -> &mut Self {
        self.atomic = true;
        self
    }

    /// Makes a connection that does not answer this request within `limit`, or within its I/O timeout when that is
    /// shorter, be given up, so that it is dialled again. Any other request only fails itself.
    pub fn give_up_after(&mut self, limit: Duration) -> &mut Self {
        self.silent_after = Some(limit);
        self
    }

    pub(super) const fn silent_after(&self) -> Option<Duration> {
        self.silent_after
    }

    /// The same commands behind `ASKING`, written with them so that no other request comes between.
    pub(super) fn asking(&self) -> Self {
        Self {
            asking: true,
            ..self.clone()
        }
    }

    pub(super) const fn is_atomic(&self) -> bool {
        self.atomic
    }

    /// The commands at these places, as a plain pipeline.
    pub(super) fn only(&self, places: &[usize]) -> Self {
        let commands = places
            .iter()
            .filter_map(|at| self.commands.get(*at).cloned())
            .collect();
        Self {
            commands,
            atomic: false,
            asking: false,
            silent_after: self.silent_after,
        }
    }

    /// The bytes to send and how many replies they get.
    pub(super) fn encode(&self) -> Result<(Vec<u8>, usize), ClientError> {
        let mut bytes = Vec::new();
        let mut write =
            |parts: &[Vec<u8>]| encode_command(&mut bytes, parts).map_err(|_| ClientError::Request);
        if self.atomic {
            if self.asking {
                write(&[b"ASKING".to_vec()])?;
            }
            write(&[b"MULTI".to_vec()])?;
        }
        for command in &self.commands {
            // outside a transaction `ASKING` covers one command only
            if self.asking && !self.atomic {
                write(&[b"ASKING".to_vec()])?;
            }
            write(command)?;
        }
        if self.atomic {
            write(&[b"EXEC".to_vec()])?;
        }
        let count = self.commands.len();
        let extra = match (self.atomic, self.asking) {
            (true, asking) => 2_usize.saturating_add(usize::from(asking)),
            (false, true) => count,
            (false, false) => 0,
        };
        Ok((bytes, count.saturating_add(extra)))
    }

    /// The answer of each command from the replies on the wire; an error reply of one command stays in its place.
    pub(super) fn answer(&self, mut replies: Vec<Value>) -> Result<Vec<Value>, ClientError> {
        if !self.atomic {
            if self.asking {
                return Ok(replies.into_iter().skip(1).step_by(2).collect());
            }
            return Ok(replies);
        }
        if self.asking && !replies.is_empty() {
            replies.remove(0);
        }
        match read_transaction(self.commands.len(), &replies) {
            Ok(TransactionOutcome::Committed(_)) => match replies.into_iter().next_back() {
                Some(Value::Array(results)) => Ok(results),
                _ => Err(ClientError::Malformed(None)),
            },
            Ok(TransactionOutcome::Aborted) => Err(ClientError::Aborted),
            Err(TransactionError::Refused(refusal)) => Err(ClientError::Refused(refusal)),
            Err(TransactionError::ReplyCount { .. } | TransactionError::Protocol) => {
                Err(ClientError::Malformed(None))
            }
        }
    }
}
