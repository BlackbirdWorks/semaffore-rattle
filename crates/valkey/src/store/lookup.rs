//! The lookup call: one deadline, the read retries, the grouping of a cluster call and the reconnect.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sr_core::segments::{client_span, Command, Reply, SpanNames, StoreError};
use sr_core::trace::{Attr, Child, SpanKind, Trace};
use sr_log::Value as Field;
use sr_resp::Value;
use sr_rt::Semaphore;

use super::replies::decode_replies;
use super::send::{self, Batch, Mode, READ, READ_EACH};
use super::{Revival, ValkeyStore, REVIVE_AFTER_FAILURES, REVIVE_GAP};
use crate::client::ClientError;
use crate::connector::Phase;
use crate::errors::{classify, is_malformed, is_transaction_denied, slot_of};
use crate::link::Client;
use crate::options::ReadFrom;
use crate::shards::{PrimaryNode, Sent, Shard};

/// The most batches of one cluster call in flight at once (semaphore `MaxClusterConcurrency`).
const MAX_CLUSTER_CONCURRENCY: usize = 16;
/// The exception types of the Go client: a deadline, and any other failure.
const TIMED_OUT: &str = "context.deadlineExceededError";
const FAILED: &str = "valkey.Error";

/// The names of the client spans, as the Valkey client library of semaphore records them.
pub(super) fn span_names(transaction: bool) -> SpanNames {
    SpanNames {
        system: "valkey",
        members: "SMISMEMBER",
        exists: "EXISTS",
        wrapper: transaction.then_some(["MULTI", "EXEC"]),
    }
}

/// The client span of a call that may be given up: dropped before the call ended (the lookup bound of the core, a
/// client that left), it is an error as a call that timed out is (valkey-go records the context's end).
pub(super) struct ClientCall {
    pub(super) span: Child,
    ended: bool,
}

impl ClientCall {
    pub(super) const fn new(span: Child) -> Self {
        Self { span, ended: false }
    }

    pub(super) fn failed(&mut self, exception: &str, description: &str) {
        self.ended = true;
        self.span.record_exception(exception, description);
        self.span.fail(description);
    }

    /// Ends the status of the span by the replies: an error reply of one command fails it (the text of the error is not
    /// recorded).
    pub(super) fn settle(&mut self, values: &[Value]) {
        self.ended = true;
        if values.iter().any(|value| matches!(value, Value::Error(_))) {
            self.span.fail("a command answered with an error");
        } else {
            self.span.ok();
        }
    }
}

impl Drop for ClientCall {
    fn drop(&mut self) {
        if !self.ended {
            self.failed(TIMED_OUT, "the call timed out");
        }
    }
}

/// How one batch of a lookup call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Failure {
    /// The batch failed; its own lookups carry the error.
    Batch(StoreError),
    /// The stream cannot be trusted: the whole call fails, whatever the other batches answered.
    Malformed,
}

impl Failure {
    fn of(err: &ClientError) -> Self {
        if is_malformed(err) {
            Self::Malformed
        } else if matches!(err, ClientError::Timeout) {
            // the client's own timeout is the lookup timeout too
            Self::Batch(StoreError::Timeout)
        } else {
            Self::Batch(classify(err))
        }
    }
}

impl From<Failure> for StoreError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Batch(err) => err,
            Failure::Malformed => Self::Protocol,
        }
    }
}

/// What every batch of one lookup call shares.
#[derive(Clone, Copy)]
struct Call<'a> {
    /// Where the client span of a round trip goes.
    trace: &'a Trace,
    /// The one deadline of the call.
    deadline: Instant,
}

/// The places of the commands of one batch of a cluster call, and its replies.
type Group = (Vec<usize>, Result<Vec<Value>, Failure>);

fn key_of(command: &Command) -> &str {
    match command {
        Command::Members { key, .. } | Command::Exists { key } => key,
    }
}

fn batch(commands: &[&Command], transaction: bool) -> Batch {
    let words = |command: &&Command| match *command {
        Command::Members { key, ids } => ["SMISMEMBER".to_owned(), key.clone()]
            .into_iter()
            .chain(ids.iter().cloned())
            .collect(),
        Command::Exists { key } => vec!["EXISTS".to_owned(), key.clone()],
    };
    Batch {
        commands: commands.iter().map(words).collect(),
        atomic: transaction,
    }
}

/// The batches of a lookup call on a cluster (semaphore `groupsOf`), each the places of its commands of one hash slot:
/// first those sent as a `MULTI`/`EXEC`, the sets that check their key (`EXISTS` and `SMISMEMBER` of one key) when
/// `transaction` is set, then the plain ones, every other command.
fn cluster_groups(commands: &[Command], transaction: bool) -> (Vec<Vec<usize>>, Vec<Vec<usize>>) {
    let kinds = |exists: bool| -> BTreeSet<&str> {
        commands
            .iter()
            .filter(|c| matches!(c, Command::Exists { .. }) == exists)
            .map(key_of)
            .collect()
    };
    let (checked, members) = (kinds(true), kinds(false));
    let mut slots: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    let mut plain: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    for (index, command) in commands.iter().enumerate() {
        let key = key_of(command);
        let groups = if transaction && checked.contains(key) && members.contains(key) {
            &mut slots
        } else {
            &mut plain
        };
        groups.entry(slot_of(key)).or_default().push(index);
    }
    (slots.into_values().collect(), plain.into_values().collect())
}

/// The values of the groups of a cluster call put back in the order of the commands: a group that failed fills its
/// own indexes with its error (semaphore `fillAll`), a group that answered the wrong number of replies or sent a
/// malformed stream fails the whole call.
fn merge_groups(
    total: usize,
    groups: impl IntoIterator<Item = Group>,
) -> Result<Vec<Result<Value, StoreError>>, StoreError> {
    let mut out: Vec<Result<Value, StoreError>> = vec![Err(StoreError::Protocol); total];
    for (indexes, answer) in groups {
        match answer {
            Err(Failure::Malformed) => return Err(StoreError::Protocol),
            Err(Failure::Batch(err)) => {
                for index in indexes {
                    if let Some(slot) = out.get_mut(index) {
                        *slot = Err(err.clone());
                    }
                }
            }
            Ok(values) => {
                if values.len() != indexes.len() {
                    return Err(StoreError::Protocol);
                }
                for (index, value) in indexes.into_iter().zip(values) {
                    if let Some(slot) = out.get_mut(index) {
                        *slot = Ok(value);
                    }
                }
            }
        }
    }
    Ok(out)
}

/// The pause before the retry that follows the failure number `failures` of a call (semaphore `valkeydial.backoff`:
/// `2^n` microseconds, at most one second).
fn backoff(failures: u32) -> Duration {
    Duration::from_micros(2_u64.pow(failures.min(20))).min(Duration::from_secs(1))
}

/// Did the store give no answer (semaphore `connectionFailed`)?
const fn unanswered(error: &StoreError) -> bool {
    match error {
        StoreError::Unavailable | StoreError::Timeout | StoreError::Unreached(_) => true,
        StoreError::ReadOnly | StoreError::Protocol | StoreError::WrongType => false,
    }
}

/// The claim on the one reconnect that runs: given back when its task ends, however it ends.
struct Reviving(Arc<Revival>);

impl Drop for Reviving {
    fn drop(&mut self) {
        self.0.running.store(false, Ordering::Release);
    }
}

/// Gives up the connections that serve the commands, so that each is dialled again.
fn renew(client: &Client, batch: &Batch) {
    match client {
        Client::Standalone(client) => client.renew(),
        Client::Cluster(client) => {
            let mut slots: Vec<u16> = batch
                .commands
                .iter()
                .filter_map(|words| words.get(1))
                .map(|key| slot_of(key))
                .collect();
            slots.sort_unstable();
            slots.dedup();
            for slot in slots {
                client.renew(slot);
            }
        }
    }
}

impl ValkeyStore {
    /// Runs a batch on the client, once the connection is made.
    pub(super) async fn run_mode(
        &self,
        batch: &Batch,
        mode: Mode,
    ) -> Result<Vec<Value>, ClientError> {
        self.phases.ready().await?;
        let client = self.endpoint.client.load();
        let Some(client) = client.as_ref() else {
            return Err(ClientError::Connection("closed"));
        };
        send::run_on(client, self.read_from, batch, mode).await
    }

    /// The answer of one send, `None` when the deadline of the call ends first. A cluster read from the primaries
    /// goes to the shard of the node that owns its keys, which fails fast when the node takes no connection.
    async fn timed(
        &self,
        batch: &Batch,
        deadline: Instant,
    ) -> Option<Result<Vec<Value>, ClientError>> {
        let answer = async {
            if let Some(shard) = self.shard_of(batch) {
                match shard.send(&batch.pipeline()).await {
                    Sent::Answer(answer) => return answer,
                    // the slots are read again and the cluster client, which follows redirects, sends it once more
                    Sent::Redirected => {
                        if let Some(Client::Cluster(client)) = self.endpoint.client.load().as_ref()
                        {
                            client.doubt();
                        }
                    }
                }
            }
            self.run_mode(batch, READ_EACH).await
        };
        sr_rt::timeout_at(&*self.timer, deadline, answer).await.ok()
    }

    fn shard_of(&self, batch: &Batch) -> Option<Arc<Shard<PrimaryNode>>> {
        if self.read_from != ReadFrom::Primary {
            return None;
        }
        match self.endpoint.client.load().as_ref() {
            Some(Client::Cluster(client)) => self.shards.owner(client, batch.first_slot()?),
            Some(Client::Standalone(_)) | None => None,
        }
    }

    /// One attempt of one batch.
    async fn once(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
    ) -> Result<Vec<Value>, Failure> {
        let Call { trace, deadline } = call;
        self.start_retry();
        let transaction = !plain && self.tx.enabled();
        let mut span = ClientCall::new(client_span(trace, Some(span_names(transaction)), commands));
        self.sends.fetch_add(1, Ordering::Relaxed);
        let first = self.timed(&batch(commands, transaction), deadline).await;
        match first {
            // a user that may not run MULTI or EXEC, when `atomic` was not set: the call runs again without a
            // transaction (this once; the next calls go out plain), so that no evaluation fails for it
            Some(Err(err)) if transaction && !self.tx.explicit && is_transaction_denied(&err) => {
                span.failed(FAILED, "the transaction commands are not allowed");
                drop(span);
                self.tx.disable(&self.name, &self.log);
                let mut span =
                    ClientCall::new(client_span(trace, Some(span_names(false)), commands));
                self.sends.fetch_add(1, Ordering::Relaxed);
                let second = self.timed(&batch(commands, false), deadline).await;
                Self::ended(&mut span, second)
            }
            first => Self::ended(&mut span, first),
        }
    }

    fn ended(
        span: &mut ClientCall,
        answer: Option<Result<Vec<Value>, ClientError>>,
    ) -> Result<Vec<Value>, Failure> {
        let Some(answer) = answer else {
            span.failed(TIMED_OUT, "the call timed out");
            return Err(Failure::Batch(StoreError::Timeout));
        };
        match answer {
            Ok(values) => {
                span.settle(&values);
                Ok(values)
            }
            Err(err) => {
                span.failed(FAILED, "the call failed");
                Err(Failure::of(&err))
            }
        }
    }

    /// One batch with the read retries, all inside the one deadline of the lookup call. A network error is tried again
    /// after [`backoff`] until the deadline, when the connection has a `retry` block and the batch was sent without a
    /// transaction: valkey-go retries a batch only when every command of it is a read, and `MULTI` and `EXEC` are not,
    /// so a transaction is never sent again. An attempt that would start after the deadline is not made.
    async fn batch_retry(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
    ) -> Result<Vec<Value>, Failure> {
        let deadline = call.deadline;
        // returned only when no attempt fit before the deadline
        let mut last = Failure::Batch(StoreError::Timeout);
        let mut failures: u32 = 0;
        while self.timer.now() < deadline {
            match self.once(commands, plain, call).await {
                Ok(values) => {
                    self.note(true);
                    return Ok(values);
                }
                Err(Failure::Batch(
                    err
                    @ (StoreError::Unavailable | StoreError::Unreached(_) | StoreError::Timeout),
                )) => {
                    self.note(false);
                    // a primary that does not answer may have been replaced
                    if let Some(Client::Cluster(client)) = self.endpoint.client.load().as_ref() {
                        client.doubt();
                    }
                    last = Failure::Batch(err);
                }
                Err(
                    err @ (Failure::Malformed
                    | Failure::Batch(
                        StoreError::ReadOnly | StoreError::Protocol | StoreError::WrongType,
                    )),
                ) => return Err(err),
            }
            // a connection that is not made is refused at once, whatever the retry block says
            if !self.read_retry || (!plain && self.tx.enabled()) || self.phases.now() != Phase::Up {
                break;
            }
            failures = failures.saturating_add(1);
            let left = deadline.saturating_duration_since(self.timer.now());
            sr_rt::sleep(&*self.timer, backoff(failures).min(left)).await;
        }
        Err(last)
    }

    /// The values of all commands, in order: one batch, or on a cluster the batches of [`cluster_groups`] sent
    /// together. A failed batch of a cluster is the error of its own commands only; the others keep their replies.
    /// `Err` is a call that cannot be trusted as a whole or the failure of the one batch of a standalone call.
    async fn values(
        &self,
        commands: &[Command],
        trace: &Trace,
    ) -> Result<Vec<Result<Value, StoreError>>, StoreError> {
        let now = self.timer.now();
        let deadline = now.checked_add(self.lookup_timeout).unwrap_or(now);
        let call = Call { trace, deadline };
        // which client serves the call is known once the connection is made
        let made = sr_rt::timeout_at(&*self.timer, deadline, self.phases.ready()).await;
        if !matches!(made, Ok(Ok(()))) {
            return Err(self.not_connected(trace));
        }
        if !matches!(*self.endpoint.client.load(), Some(Client::Cluster(_))) {
            let all: Vec<&Command> = commands.iter().collect();
            let values = self
                .batch_retry(&all, false, call)
                .await
                .map_err(StoreError::from)?;
            return Ok(values.into_iter().map(Ok).collect());
        }
        let (checked, plain) = cluster_groups(commands, self.tx.enabled());
        // at most this many at once; a batch that ended makes room at once, so a silent node never keeps the later
        // groups from being sent
        let room = Semaphore::new(MAX_CLUSTER_CONCURRENCY);
        let room = &room;
        let checked = sr_rt::join_all(checked.into_iter().map(|indexes| async move {
            // the semaphore is never closed
            let _permit = room.acquire().await.ok();
            self.group(commands, indexes, false, call).await
        }));
        let (mut answers, rest) =
            sr_rt::join2(checked, self.plain_groups(commands, plain, call)).await;
        answers.extend(rest);
        merge_groups(commands.len(), answers)
    }

    /// The failure of a lookup that found no connection, with the client span a call of a made connection has
    /// (semaphore `traceUnreached`): the class and nothing of the address, the user or the password.
    fn not_connected(&self, trace: &Trace) -> StoreError {
        self.note(false);
        let class = self.phases.class();
        let mut span = trace.child("valkey lookup", SpanKind::Client);
        span.set("db.system.name", Attr::Str("valkey".to_owned()));
        span.set("error.type", Attr::Str(class.word().to_owned()));
        span.fail(class.word());
        StoreError::Unreached(class)
    }

    /// One batch of a cluster call, with the places of its commands.
    async fn group(
        &self,
        commands: &[Command],
        indexes: Vec<usize>,
        plain: bool,
        call: Call<'_>,
    ) -> Group {
        let chosen: Vec<&Command> = indexes.iter().filter_map(|i| commands.get(*i)).collect();
        let answer = self.batch_retry(&chosen, plain, call).await;
        (indexes, answer)
    }

    /// The plain lookups of a cluster call, one request for each hash slot, all sent together. semaphore sends them in
    /// one `DoMulti`, which has a reply or an error for each command, so they have one client span.
    async fn plain_groups(
        &self,
        commands: &[Command],
        groups: Vec<Vec<usize>>,
        call: Call<'_>,
    ) -> Vec<Group> {
        if groups.is_empty() {
            return Vec::new();
        }
        let all: Vec<&Command> = groups
            .iter()
            .flatten()
            .filter_map(|i| commands.get(*i))
            .collect();
        let mut span = client_span(call.trace, Some(span_names(false)), &all);
        let off = Trace::off();
        let unspanned = Call {
            trace: &off,
            ..call
        };
        let answers = sr_rt::join_all(
            groups
                .into_iter()
                .map(|indexes| self.group(commands, indexes, true, unspanned)),
        )
        .await;
        if answers.iter().any(|(_, answer)| answer.is_err()) {
            span.fail("the call failed");
        } else if answers
            .iter()
            .filter_map(|(_, answer)| answer.as_ref().ok())
            .flatten()
            .any(|value| matches!(value, Value::Error(_)))
        {
            span.fail("a command answered with an error");
        } else {
            span.ok();
        }
        answers
    }

    /// The lookup call: each real round trip, a retry and the plain call after a refused transaction included, has its
    /// client span under `trace`.
    pub(super) async fn traced_round_trip(
        &self,
        commands: &[Command],
        trace: &Trace,
    ) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
        let values = self.values(commands, trace).await;
        self.revive_after(commands, &values);
        decode_replies(commands, values?)
    }

    /// Watches the lookup calls for a lost connection (semaphore `reviveAfter`): after two in a row that the store
    /// did not answer, one task gives up the connections of the unanswered commands of the last one and sends them
    /// until the store answers or the connect timeout ends, and counts the reconnect.
    fn revive_after(
        &self,
        commands: &[Command],
        values: &Result<Vec<Result<Value, StoreError>>, StoreError>,
    ) {
        let silent: Vec<&Command> = match values {
            Ok(replies) => commands
                .iter()
                .zip(replies)
                .filter(|(_, reply)| reply.as_ref().is_err_and(unanswered))
                .map(|(command, _)| command)
                .collect(),
            Err(err) if unanswered(err) => commands.iter().collect(),
            Err(_) => return,
        };
        if silent.is_empty() {
            self.revival.streak.store(0, Ordering::Relaxed);
            return;
        }
        let streak = self.revival.streak.fetch_add(1, Ordering::Relaxed);
        if streak.saturating_add(1) < REVIVE_AFTER_FAILURES
            || self.phases.now() != Phase::Up
            || self.revival.running.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let claim = Reviving(Arc::clone(&self.revival));
        // only what went unanswered: the connections of the healthy nodes of a cluster are serving others
        let batch = batch(&silent, false);
        let endpoint = Arc::clone(&self.endpoint);
        let waiter = Arc::clone(&self.waiter);
        let timer = Arc::clone(&self.timer);
        let read_from = self.read_from;
        let log = self.log.clone();
        let (name, bound) = (self.name.clone(), self.connect_timeout);
        let task = self.handle.spawn(async move {
            let fields = [("connection", Field::display(&name))];
            log.info("segment store: opening the lost connection again", &fields);
            let answered = sr_rt::timeout(&*timer, bound, async {
                loop {
                    let client = endpoint.client.load();
                    let Some(client) = client.as_ref() else {
                        return;
                    };
                    renew(client, &batch);
                    match send::run_on(client, read_from, &batch, READ).await {
                        Err(err) if unanswered(&classify(&err)) => waiter.wait(REVIVE_GAP).await,
                        Ok(_) | Err(_) => return,
                    }
                }
            })
            .await
            .is_ok();
            if answered {
                claim.0.succeeded.fetch_add(1, Ordering::Release);
                log.info("segment store: the connection is open again", &fields);
            } else {
                log.info(
                    "segment store: the connection could not be opened again",
                    &fields,
                );
            }
            waiter.wait(REVIVE_GAP).await;
        });
        self.revive.keep(task);
    }
}
