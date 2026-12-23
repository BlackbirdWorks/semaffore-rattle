//! The start check of a connection and the try of a refused transaction.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::{Check, Class};
use sr_core::segments::{sent_span, InitError, ProbePlan, SnapshotProbe, PROBE_ID};
use sr_core::trace::Component;
use sr_resp::{ServerError, Value};

use super::lookup::{span_names, ClientCall};
use super::send::{self, Batch, Mode, READ, READ_EACH};
use super::transaction::Claim;
use super::{class_of, ValkeyStore};
use crate::client::ClientError;
use crate::connector::Phase;
use crate::errors::{is_denied, is_transaction_denied, reply_code, slot_of};
use crate::link::Client;

/// What [`InitError::Transaction`] says of this store, as semaphore words it.
const TRANSACTION_REFUSED: &str = "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)";

/// The probe commands that the lookups send in a transaction on a cluster: the `EXISTS` and `SMISMEMBER` of one key
/// (semaphore `probeTransaction` sends the others plain, and they were probed so already).
fn paired(commands: &[Vec<String>]) -> Vec<Vec<String>> {
    let has = |name: &str, key: Option<&String>| {
        commands
            .iter()
            .any(|c| c.first().is_some_and(|w| w == name) && c.get(1) == key)
    };
    commands
        .iter()
        .filter(|c| has("EXISTS", c.get(1)) && has("SMISMEMBER", c.get(1)))
        .cloned()
        .collect()
}

/// The commands of the check for a plan, as words, each with the name an error gives it (`probeCommands`). In a
/// transaction (`lookups_only`) the snapshot reads are left out: they never run in one.
fn probe_commands(plan: &ProbePlan, lookups_only: bool) -> Vec<(&'static str, Vec<String>)> {
    let words = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    let mut out = Vec::new();
    for (key, checked) in &plan.sets {
        out.push(("SMISMEMBER", words(&["SMISMEMBER", key, PROBE_ID])));
        if *checked {
            out.push(("EXISTS", words(&["EXISTS", key])));
        }
    }
    for key in &plan.keys {
        out.push(("EXISTS", words(&["EXISTS", key])));
    }
    if !lookups_only {
        for snapshot in &plan.snapshots {
            out.push(match snapshot {
                SnapshotProbe::Scan(key) => ("SSCAN", words(&["SSCAN", key, "0", "COUNT", "1"])),
                SnapshotProbe::Get(key) => ("GET", words(&["GET", key])),
            });
        }
    }
    out
}

/// The commands of the start check split by the hash slot of their key, in the order of the slots.
///
/// A transaction on a cluster holds the keys of one slot only, as the lookups send them. A command with no key goes
/// with slot 0.
#[must_use]
pub fn slot_groups(commands: &[Vec<String>]) -> Vec<Vec<Vec<String>>> {
    let mut groups: BTreeMap<u16, Vec<Vec<String>>> = BTreeMap::new();
    for words in commands {
        let slot = words.get(1).map_or(0, |key| slot_of(key));
        groups.entry(slot).or_default().push(words.clone());
    }
    groups.into_values().collect()
}

impl ValkeyStore {
    /// One send of background work with its bound and its client span under the segment pass of this task.
    pub(super) async fn reported(
        &self,
        batch: &Batch,
        limit: Duration,
        mode: Mode,
    ) -> Result<Vec<Value>, ClientError> {
        let trace = self.pass_trace.current_segments();
        let names = Some(span_names(batch.atomic));
        let mut call = ClientCall::new(sent_span(&trace, names, &batch.words()));
        let send = sr_rt::timeout(&*self.timer, limit, self.run_mode(batch, mode));
        let answer = send.await.unwrap_or(Err(ClientError::Timeout));
        match &answer {
            Ok(values) => call.settle(values),
            Err(ClientError::Timeout) => {
                call.failed("context.deadlineExceededError", "the call timed out");
            }
            Err(_) => call.failed("valkey.Error", "the call failed"),
        }
        answer
    }

    /// One try of the start-up check (semaphore `Provider.Init`): `PING` (a user that may not run it is not refused for
    /// it), then the commands the declared segments of the connection need, each alone. A command the user may not run
    /// is [`Class::Permission`]. When the lookups run in a transaction and there is a lookup command, the same commands
    /// run in `MULTI`/`EXEC`: a user that may not run them is refused when `atomic` was set; otherwise the transaction
    /// goes off, with the one warning, and the check goes on. A connection that no segment declared a use of is
    /// [`Class::NotUsed`] until one does.
    pub async fn probe(&self) -> Check {
        match self.dialed().await {
            Check::Passed => {}
            failed @ Check::Failed(..) => return failed,
        }
        let plan = self.plan.load();
        let plan = plan.as_ref().as_ref();
        match self.probe_commands_check(plan).await {
            Check::Passed => self.probe_meta(plan).await,
            other @ Check::Failed(..) => other,
        }
    }

    /// `Init` for the plan of one flag set, `None` while the connection is not made.
    pub(super) async fn init_plan(&self, plan: &ProbePlan) -> Option<Result<(), InitError>> {
        if self.phases.settled(Duration::ZERO).await != Phase::Up {
            return None;
        }
        let checked = match self.probe_commands_check(Some(plan)).await {
            Check::Passed => self.probe_meta(Some(plan)).await,
            other @ Check::Failed(..) => other,
        };
        Some(match checked {
            Check::Passed => Ok(()),
            Check::Failed(Class::Permission, command) => Err(InitError::Command(command)),
            // the one failure of the class `other` that carries a text is the refused transaction
            Check::Failed(Class::Other, detail) if !detail.is_empty() => {
                Err(InitError::Transaction(TRANSACTION_REFUSED))
            }
            Check::Failed(..) => Err(InitError::Unanswered),
        })
    }

    /// The dial and a `PING` (semaphore `valkey.NewClient`): the store is reached and takes the login. A user that may
    /// not run `PING` is not refused for it.
    pub(super) async fn dialed(&self) -> Check {
        // semaphore dials first and checks after: the check waits for the first dial, within the connect timeout
        let bound = self.target.dial_bound.saturating_mul(3);
        if self.phases.settled(bound).await != Phase::Up {
            return Check::Failed(self.failed_class(&self.phases.why()).await, "");
        }
        let limit = self.io_timeout.max(Duration::from_secs(1));
        match self.reported(&Batch::of(&["PING"]), limit, READ).await {
            Ok(_) => {
                self.note(true);
                Check::Passed
            }
            Err(err) if is_denied(&err) => {
                self.note(true);
                Check::Passed
            }
            Err(err) => {
                self.note(false);
                Check::Failed(self.failed_class(&err).await, "")
            }
        }
    }

    /// The `HMGET` of the first segment that follows the metadata (`probeMeta`), sent after the other probes passed: a
    /// refusal turns the following off and the check goes on; a key of another kind is an answer; any other failure
    /// fails the check.
    async fn probe_meta(&self, plan: Option<&ProbePlan>) -> Check {
        let Some(key) = plan.and_then(|plan| plan.meta_key.as_deref()) else {
            return Check::Passed;
        };
        let batch = Batch::of(&["HMGET", key, "version"]);
        match self.reported(&batch, self.io_timeout, READ_EACH).await {
            Ok(values) => match values.first() {
                Some(Value::Error(text)) => {
                    let reply = ServerError::parse(text);
                    match reply.code() {
                        Some("WRONGTYPE") => Check::Passed,
                        Some("NOPERM") => self.deny_meta(),
                        _ if reply.message().contains("unknown command") => self.deny_meta(),
                        _ => Check::Failed(Class::Other, ""),
                    }
                }
                Some(_) => Check::Passed,
                None => Check::Failed(Class::Other, ""),
            },
            Err(err) => Check::Failed(self.failed_class(&err).await, ""),
        }
    }

    /// The class of a failed try of the check: the kind of the client error, and for a failure to make the connection
    /// the class of the relay's own dial.
    async fn failed_class(&self, err: &ClientError) -> Class {
        class_of(&self.handle, &*self.timer, self.dial.as_ref(), err).await
    }

    fn deny_meta(&self) -> Check {
        self.meta_denied.store(true, Ordering::Relaxed);
        Check::Passed
    }

    async fn probe_commands_check(&self, plan: Option<&ProbePlan>) -> Check {
        let Some(plan) = plan else {
            return Check::Failed(Class::NotUsed, "");
        };
        for (name, words) in probe_commands(plan, false) {
            let batch = Batch::plain(vec![words]);
            match self.reported(&batch, self.io_timeout, READ).await {
                Ok(_) => {}
                Err(err) if is_denied(&err) => return Check::Failed(Class::Permission, name),
                Err(err) => return Check::Failed(self.failed_class(&err).await, ""),
            }
        }
        if !plan.has_lookup_commands() || !self.tx.enabled() {
            return Check::Passed;
        }
        let commands: Vec<Vec<String>> = probe_commands(plan, true)
            .into_iter()
            .map(|(_, words)| words)
            .collect();
        // one transaction for each hash slot on a cluster, as the lookups send them; all sent together
        let groups = if matches!(*self.endpoint.client.load(), Some(Client::Cluster(_))) {
            slot_groups(&paired(&commands))
        } else {
            vec![commands]
        };
        let calls = groups.into_iter().map(|commands| async move {
            let batch = Batch {
                commands,
                atomic: true,
            };
            self.reported(&batch, self.io_timeout, READ).await
        });
        let mut denied = false;
        for answer in sr_rt::join_all(calls).await {
            match answer {
                Ok(_) => {}
                Err(err) if is_transaction_denied(&err) => denied = true,
                Err(err) => return Check::Failed(self.failed_class(&err).await, ""),
            }
        }
        if !denied {
            return Check::Passed;
        }
        if self.tx.explicit {
            // semaphore: an `ErrInit` that wraps `ErrServer` with no reply code is `ClassOther`
            Check::Failed(Class::Other, TRANSACTION_REFUSED)
        } else {
            self.tx.disable(&self.name, &self.log);
            Check::Passed
        }
    }

    /// When the transaction is off for a refusal and a try is due, the one caller that claims it starts it in the
    /// background and goes on at once: no evaluation waits for the try or pays its round trip (semaphore
    /// `startRetryTx`). The try is one lookup command in `MULTI`/`EXEC`; it is back on when the command runs, any other
    /// reply leaves it off until the next try.
    pub(super) fn start_retry(&self) {
        if !self.tx.claim() {
            return;
        }
        let client = self.endpoint.client.load();
        let tx = Arc::clone(&self.tx);
        let name = self.name.clone();
        let limit = self.io_timeout;
        let timer = Arc::clone(&self.timer);
        let log = self.log.clone();
        let read_from = self.read_from;
        // the first lookup probe of the connection is the command (semaphore `retryTx`): a key the segments already
        // read, never a key of the relay's own
        let command = self
            .plan
            .load()
            .as_ref()
            .as_ref()
            .and_then(|plan| probe_commands(plan, true).into_iter().next())
            .map(|(_, words)| words);
        let tracer = self.tracer.clone();
        // a try that is ended gives its claim back, so the next one can run
        let mut guard = Claim {
            tx: Arc::clone(&tx),
            settled: false,
        };
        let task = self.handle.spawn(async move {
            // background work with a root span of its own, never a child of the request that claimed it
            let _span = tracer.map(|t| t.0.background(Component::Segments, "transaction recheck"));
            // no lookup command declared: nothing to try, the claim goes back
            let (Some(words), Some(client)) = (command, client.as_ref()) else {
                return;
            };
            let batch = Batch {
                commands: vec![words],
                atomic: true,
            };
            let send = send::run_on(client, read_from, &batch, READ);
            let answer = sr_rt::timeout(&*timer, limit, send).await;
            guard.settle();
            // a key of another kind (WRONGTYPE) is an answer of the command: MULTI and EXEC ran
            let ran = match &answer {
                Ok(Ok(_)) => true,
                Ok(Err(err)) => reply_code(err).as_deref() == Some("WRONGTYPE"),
                Err(_) => false,
            };
            if ran {
                tx.restored(&name, &log);
            } else {
                tx.failed();
            }
        });
        self.retry.keep(task);
    }
}
