use sr_resp::{encode_command, read_transaction, TransactionError, TransactionOutcome, Value};

use super::ClientError;

/// The commands of one round trip, plain or as one `MULTI`/`EXEC`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pipeline {
    commands: Vec<Vec<Vec<u8>>>,
    atomic: bool,
}

impl Pipeline {
    /// An empty pipeline.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            commands: Vec::new(),
            atomic: false,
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

    /// The bytes to send and how many replies they get.
    pub(super) fn encode(&self) -> Result<(Vec<u8>, usize), ClientError> {
        let mut bytes = Vec::new();
        let mut write =
            |parts: &[Vec<u8>]| encode_command(&mut bytes, parts).map_err(|_| ClientError::Request);
        if self.atomic {
            write(&[b"MULTI".to_vec()])?;
        }
        for command in &self.commands {
            write(command)?;
        }
        if self.atomic {
            write(&[b"EXEC".to_vec()])?;
        }
        let wrapper = if self.atomic { 2 } else { 0 };
        Ok((bytes, self.commands.len().saturating_add(wrapper)))
    }

    /// The answer of each command from the replies on the wire; an error reply of one command stays in its place.
    pub(super) fn answer(&self, replies: Vec<Value>) -> Result<Vec<Value>, ClientError> {
        if !self.atomic {
            return Ok(replies);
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
