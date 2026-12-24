//! The writes and single reads of the usage exporter.

use std::time::Duration;

use sr_core::segments::StoreError;
use sr_resp::{ServerError, Value};

use super::send::{Batch, Mode, READ};
use super::ValkeyStore;
use crate::errors::{classify_write, WriteError};

/// A command of the primary that fails on an error reply.
const PRIMARY: Mode = Mode {
    inline: false,
    read: false,
    silent_after: None,
};

/// A write that keeps the error reply of each command.
const WRITE: Mode = Mode {
    inline: true,
    read: false,
    silent_after: None,
};

impl ValkeyStore {
    /// Does the server answer `PING`? Logs the state change (up or down), never anything of the data.
    pub async fn ping(&self) -> bool {
        let batch = Batch::of(&["PING"]);
        let limit = self.io_timeout.max(Duration::from_secs(1));
        let answered = sr_rt::timeout(&*self.timer, limit, self.run_mode(&batch, PRIMARY))
            .await
            .is_ok_and(|answer| answer.is_ok());
        self.note(answered);
        answered
    }

    /// Wait until the server answers, for at most `limit`.
    pub async fn wait_up(&self, limit: Duration) -> bool {
        let wait = async {
            while !self.ping().await {
                sr_rt::sleep(&*self.timer, Duration::from_millis(100)).await;
            }
        };
        sr_rt::timeout(&*self.timer, limit, wait).await.is_ok()
    }

    /// Runs the commands as one `MULTI`/`EXEC`. One round trip; not retried. The answer holds, for each command, the
    /// code of its error reply (`None` for a command that was applied): a command refused inside an applied `EXEC`
    /// (for example `WRONGTYPE`) does not fail the others. A refusal of the whole transaction is judged by its code
    /// ([`WriteError`]); no answer in time is [`WriteError::Lost`].
    ///
    /// # Errors
    /// [`WriteError`] when the transaction fails.
    pub async fn transaction(
        &self,
        commands: &[Vec<String>],
    ) -> Result<Vec<Option<String>>, WriteError> {
        if commands.iter().any(Vec::is_empty) {
            return Err(WriteError::Owed);
        }
        let batch = Batch {
            commands: commands.to_vec(),
            atomic: true,
        };
        self.reached().await?;
        let send = sr_rt::timeout(&*self.timer, self.io_timeout, self.run_mode(&batch, WRITE));
        match send.await {
            Ok(Ok(replies)) if replies.len() == commands.len() => Ok(replies
                .into_iter()
                .map(|reply| match reply {
                    Value::Error(text) => {
                        Some(ServerError::parse(&text).code().unwrap_or("ERR").to_owned())
                    }
                    _ => None,
                })
                .collect()),
            Ok(Err(err)) => Err(self.write_refusal(classify_write(&err))),
            // a timeout, or an answer that does not hold one reply for each command: the outcome is unknown
            Ok(Ok(_)) | Err(_) => Err(WriteError::Lost),
        }
    }

    /// `GET` of one key: the value, or `None` for a missing key. Not retried.
    ///
    /// # Errors
    /// [`WriteError`] when the command fails.
    pub async fn get(&self, key: &str) -> Result<Option<String>, WriteError> {
        let batch = Batch::of(&["GET", key]);
        let send = sr_rt::timeout(&*self.timer, self.io_timeout, self.run_mode(&batch, READ));
        match send.await {
            Ok(Ok(values)) => match values.into_iter().next() {
                Some(Value::Bulk(bytes)) => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
                _ => Ok(None),
            },
            Ok(Err(err)) => Err(classify_write(&err)),
            Err(_) => Err(WriteError::Lost),
        }
    }

    /// `SET` of one key with no expiry. Not retried.
    pub(crate) async fn set(&self, key: &str, value: &str) -> Result<(), WriteError> {
        let batch = Batch::of(&["SET", key, value]);
        self.reached().await?;
        let send = sr_rt::timeout(
            &*self.timer,
            self.io_timeout,
            self.run_mode(&batch, PRIMARY),
        );
        match send.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(err)) => Err(classify_write(&err)),
            Err(_) => Err(WriteError::Lost),
        }
    }

    /// A write waits for the connection: what refuses the dial is no reply to the write, so the write stays owed.
    async fn reached(&self) -> Result<(), WriteError> {
        self.phases.ready().await.map_err(|_| WriteError::Owed)
    }

    fn write_refusal(&self, err: WriteError) -> WriteError {
        if err == WriteError::ReadOnly {
            self.refusal(StoreError::ReadOnly);
        }
        err
    }
}
