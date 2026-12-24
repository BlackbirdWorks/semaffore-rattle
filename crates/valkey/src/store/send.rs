//! A request on the client of the connection: commands as words, routed to a node by the slot of their key.

use std::collections::BTreeMap;
use std::time::Duration;

use sr_resp::{ServerError, Value};

use crate::client::{ClientError, Pipeline};
use crate::errors::slot_of;
use crate::link::Client;
use crate::options::ReadFrom;

/// The commands of one round trip, as words.
#[derive(Debug, Clone, Default)]
pub(super) struct Batch {
    pub(super) commands: Vec<Vec<String>>,
    pub(super) atomic: bool,
}

impl Batch {
    pub(super) fn of(words: &[&str]) -> Self {
        Self {
            commands: vec![words.iter().map(|w| (*w).to_owned()).collect()],
            atomic: false,
        }
    }

    pub(super) const fn plain(commands: Vec<Vec<String>>) -> Self {
        Self {
            commands,
            atomic: false,
        }
    }

    /// The words of the commands, for the client span.
    pub(super) fn words(&self) -> Vec<Vec<&str>> {
        self.commands
            .iter()
            .map(|words| words.iter().map(String::as_str).collect())
            .collect()
    }
}

/// How a batch is run.
#[derive(Debug, Clone, Copy)]
pub(super) struct Mode {
    /// Keep the error replies of single commands in the answer instead of failing the whole call with the first one.
    pub(super) inline: bool,
    /// The commands only read, so a replica may serve them.
    pub(super) read: bool,
    /// Give up a connection that stays silent this long; `None` leaves it, whatever it does.
    pub(super) silent_after: Option<Duration>,
}

/// A read that fails on the first error reply.
pub(super) const READ: Mode = Mode {
    inline: false,
    read: true,
    silent_after: None,
};
/// A read that keeps the error replies.
pub(super) const READ_EACH: Mode = Mode {
    inline: true,
    read: true,
    silent_after: None,
};

fn slot(words: &[String]) -> u16 {
    words.get(1).map_or(0, |key| slot_of(key))
}

impl Batch {
    /// The batch as one pipeline.
    pub(super) fn pipeline(&self) -> Pipeline {
        let commands: Vec<&Vec<String>> = self.commands.iter().collect();
        pipeline(&commands, self.atomic, None)
    }

    /// The hash slot of the first key, `None` with no command.
    pub(super) fn first_slot(&self) -> Option<u16> {
        self.commands.first().map(|words| slot(words))
    }
}

fn pipeline(commands: &[&Vec<String>], atomic: bool, silent_after: Option<Duration>) -> Pipeline {
    let mut pipeline = Pipeline::new();
    if let Some(limit) = silent_after {
        pipeline.give_up_after(limit);
    }
    for words in commands {
        if let Some((name, rest)) = words.split_first() {
            pipeline.cmd(name);
            for word in rest {
                pipeline.arg(word);
            }
        }
    }
    if atomic {
        pipeline.atomic();
    }
    pipeline
}

async fn one(
    client: &Client,
    read_from: ReadFrom,
    mode: Mode,
    slot: u16,
    pipeline: &Pipeline,
) -> Result<Vec<Value>, ClientError> {
    let replica = mode.read && read_from == ReadFrom::PreferReplica;
    match client {
        // GLIDE's standalone client sends every pipeline to the primary, whatever it reads from, and semaffore sends
        // nothing but pipelines
        Client::Standalone(client) => client.send(pipeline).await,
        Client::Cluster(client) if replica => client.read_replica(slot, pipeline).await,
        Client::Cluster(client) => client.send(slot, pipeline).await,
    }
}

/// The replies of the commands of a batch, in order. On a cluster a batch that is no transaction is split by the hash
/// slot of its keys, the parts sent together.
async fn replies(
    client: &Client,
    read_from: ReadFrom,
    batch: &Batch,
    mode: Mode,
) -> Result<Vec<Value>, ClientError> {
    let mut slots: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    if matches!(client, Client::Cluster(_)) && !batch.atomic {
        for (index, words) in batch.commands.iter().enumerate() {
            slots.entry(slot(words)).or_default().push(index);
        }
    }
    if slots.len() < 2 {
        let commands: Vec<&Vec<String>> = batch.commands.iter().collect();
        let first = batch.commands.first().map_or(0, |words| slot(words));
        let pipeline = pipeline(&commands, batch.atomic, mode.silent_after);
        return one(client, read_from, mode, first, &pipeline).await;
    }
    let parts = sr_rt::join_all(slots.into_iter().map(|(slot, indexes)| async move {
        let commands: Vec<&Vec<String>> = indexes
            .iter()
            .filter_map(|index| batch.commands.get(*index))
            .collect();
        let pipeline = pipeline(&commands, false, mode.silent_after);
        let answer = one(client, read_from, mode, slot, &pipeline).await;
        (indexes, answer)
    }))
    .await;
    let mut out: BTreeMap<usize, Value> = BTreeMap::new();
    for (indexes, answer) in parts {
        out.extend(indexes.into_iter().zip(answer?));
    }
    Ok(out.into_values().collect())
}

/// Runs the batch on a client.
pub(super) async fn run_on(
    client: &Client,
    read_from: ReadFrom,
    batch: &Batch,
    mode: Mode,
) -> Result<Vec<Value>, ClientError> {
    let values = replies(client, read_from, batch, mode).await?;
    if !mode.inline {
        if let Some(text) = values.iter().find_map(|value| match value {
            Value::Error(text) => Some(text),
            _ => None,
        }) {
            return Err(ClientError::Server(ServerError::parse(text)));
        }
    }
    Ok(values)
}
