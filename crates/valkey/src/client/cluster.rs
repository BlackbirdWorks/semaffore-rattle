//! The cluster client: a request goes to the node of its hash slot, and once more where `MOVED` or `ASK` sends it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_resp::{ErrorKind, Redirect, ServerError, Value};
use sr_rt::{Handle, JoinHandle, Notify, Timer};

use super::{ClientError, Connection, Pipeline, Redial, Settings};

/// How often the slots are read with no request asking for it (GLIDE's periodic check).
const REFRESH_PERIOD: Duration = Duration::from_secs(60);
/// The least time between two reads of the slots.
const REFRESH_PAUSE: Duration = Duration::from_secs(1);

/// What a cluster client is made from.
#[derive(Clone)]
pub struct ClusterSettings {
    /// The addresses asked for the slots, as host and port.
    pub seeds: Vec<(String, u16)>,
    /// What every node connection is made from; its host and port are the node's.
    pub node: Settings,
    /// Connect a node with its first request, not with the client.
    pub lazy: bool,
}

/// A host, a port, and whether the connection is to a replica.
type Key = (String, u16, bool);

/// One range of slots and who serves it.
struct Range {
    start: u16,
    end: u16,
    primary: (String, u16),
    replicas: Vec<(String, u16)>,
}

#[derive(Default)]
struct Table {
    ranges: Vec<Range>,
    nodes: BTreeMap<Key, Arc<Redial>>,
}

/// What the client and the task that reads the slots share.
struct Inner {
    handle: Handle,
    timer: Arc<dyn Timer>,
    settings: ClusterSettings,
    /// Replaced whole; the lock is never held across a wait.
    table: Mutex<Arc<Table>>,
    wanted: Notify,
    refreshes: AtomicU64,
    turn: AtomicUsize,
}

/// The nodes of a cluster. Dropping it ends every connection and the task that reads the slots.
pub struct Cluster {
    inner: Arc<Inner>,
    refresher: JoinHandle<()>,
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Cluster")
    }
}

/// The ranges of one node's answer to `CLUSTER SLOTS`; `asked` stands for an empty host.
fn ranges(reply: Option<&Value>, asked: &str) -> Result<Vec<Range>, ClientError> {
    let reply = reply.ok_or(ClientError::Malformed(None))?;
    if let Value::Error(text) = reply {
        return Err(ClientError::Server(ServerError::parse(text)));
    }
    let slots = sr_resp::parse_slots(reply).map_err(|_| ClientError::Malformed(None))?;
    let address = |node: sr_resp::Node| {
        let host = match node.host.as_str() {
            "" | "?" => asked.to_owned(),
            _ => node.host,
        };
        (host, node.port)
    };
    Ok(slots
        .into_iter()
        .map(|range| Range {
            start: range.start,
            end: range.end,
            primary: address(range.primary),
            replicas: range.replicas.into_iter().map(address).collect(),
        })
        .collect())
}

fn slots_command() -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("CLUSTER").arg("SLOTS");
    pipeline
}

/// Where the server sends a command it does not serve.
fn redirect_of(error: &ServerError) -> Option<(Redirect, bool)> {
    match error.kind() {
        ErrorKind::Moved(to) => Some((to.clone(), false)),
        ErrorKind::Ask(to) => Some((to.clone(), true)),
        ErrorKind::ReadOnly
        | ErrorKind::NoPerm
        | ErrorKind::NoAuth
        | ErrorKind::WrongPass
        | ErrorKind::WrongType
        | ErrorKind::Loading
        | ErrorKind::ClusterDown
        | ErrorKind::TryAgain
        | ErrorKind::ExecAbort
        | ErrorKind::Busy
        | ErrorKind::NotBusy
        | ErrorKind::MasterDown
        | ErrorKind::NoScript
        | ErrorKind::CrossSlot
        | ErrorKind::OutOfMemory
        | ErrorKind::Generic
        | ErrorKind::Other => None,
    }
}

fn redirect_in(reply: &Value) -> Option<(Redirect, bool)> {
    match reply {
        Value::Error(text) => redirect_of(&ServerError::parse(text)),
        _ => None,
    }
}

/// The redirect of a refused transaction: one of its queued commands named it.
fn refused_redirect(answer: &Result<Vec<Value>, ClientError>) -> Option<(Redirect, bool)> {
    let Err(ClientError::Refused(refusal)) = answer else {
        return None;
    };
    refusal
        .queued
        .iter()
        .find_map(|(_, error)| redirect_of(error))
}

impl Inner {
    fn table(&self) -> Arc<Table> {
        Arc::clone(&self.table.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn node_settings(&self, key: &Key) -> Settings {
        Settings {
            host: key.0.clone(),
            port: key.1,
            replica: key.2,
            ..self.settings.node.clone()
        }
    }

    fn lazy_node(&self, key: &Key) -> Arc<Redial> {
        Arc::new(Redial::lazy(
            &self.handle,
            Arc::clone(&self.timer),
            self.node_settings(key),
        ))
    }

    /// The node of the key, made and listed when a redirect names one the slots did not.
    fn node(&self, key: Key) -> Arc<Redial> {
        let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(node) = table.nodes.get(&key) {
            return Arc::clone(node);
        }
        let node = self.lazy_node(&key);
        let mut nodes = table.nodes.clone();
        nodes.insert(key, Arc::clone(&node));
        let ranges = table.ranges.iter().map(Range::copy).collect();
        *table = Arc::new(Table { ranges, nodes });
        node
    }

    /// A table of these ranges: a node that stays keeps its connection, a gone one ends with its last request.
    fn publish(&self, ranges: Vec<Range>, made: BTreeMap<Key, Arc<Redial>>) {
        let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        let mut nodes = made;
        for range in &ranges {
            let primary = (range.primary.0.clone(), range.primary.1, false);
            let replicas = range
                .replicas
                .iter()
                .map(|(host, port)| (host.clone(), *port, true));
            for key in std::iter::once(primary).chain(replicas) {
                nodes.entry(key).or_insert_with_key(|key| {
                    let kept = table.nodes.get(key).map(Arc::clone);
                    kept.unwrap_or_else(|| self.lazy_node(key))
                });
            }
        }
        *table = Arc::new(Table { ranges, nodes });
    }

    /// Asks a connection of its own, which is closed after.
    async fn ask_seed(&self, host: &str, port: u16) -> Result<Vec<Range>, ClientError> {
        let settings = self.node_settings(&(host.to_owned(), port, false));
        let connection =
            Connection::connect(&self.handle, Arc::clone(&self.timer), &settings).await?;
        let replies = connection.send(&slots_command()).await;
        connection.close().await;
        ranges(replies?.first(), host)
    }

    async fn ask_seeds(&self) -> Result<Vec<Range>, ClientError> {
        let mut last = ClientError::Connection("no address");
        for (host, port) in &self.settings.seeds {
            match self.ask_seed(host, *port).await {
                Ok(ranges) => return Ok(ranges),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    /// The primaries in turn, then the seeds; an answer with no slot changes nothing.
    async fn refresh(&self) {
        let table = self.table();
        for (key, node) in table.nodes.iter().filter(|(key, _)| !key.2) {
            let Ok(replies) = node.send(&slots_command()).await else {
                continue;
            };
            match ranges(replies.first(), &key.0) {
                Ok(ranges) if !ranges.is_empty() => {
                    self.publish(ranges, BTreeMap::new());
                    return;
                }
                Ok(_) | Err(_) => {}
            }
        }
        if let Ok(ranges) = self.ask_seeds().await {
            if !ranges.is_empty() {
                self.publish(ranges, BTreeMap::new());
            }
        }
    }

    /// Reads the slots when a request says so and every period; ends only when aborted.
    async fn keep_fresh(self: Arc<Self>) {
        loop {
            let period = sr_rt::sleep(&*self.timer, REFRESH_PERIOD);
            sr_rt::race2(self.wanted.notified(), period).await;
            self.refresh().await;
            self.refreshes.fetch_add(1, Ordering::Release);
            sr_rt::sleep(&*self.timer, REFRESH_PAUSE).await;
        }
    }

    /// The connection that serves the slot.
    fn serving(
        &self,
        slot: u16,
        replica: bool,
    ) -> Result<((String, u16), Arc<Redial>), ClientError> {
        let table = self.table();
        let range = table
            .ranges
            .iter()
            .find(|range| range.start <= slot && slot <= range.end);
        let unserved = || ClientError::Connection("no node serves the slot");
        let range = range.ok_or_else(unserved)?;
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        let chosen = turn
            .checked_rem(range.replicas.len())
            .filter(|_| replica)
            .and_then(|at| range.replicas.get(at));
        let ((host, port), readonly) = match chosen {
            Some(address) => (address, true),
            None => (&range.primary, false),
        };
        let node = table.nodes.get(&(host.clone(), *port, readonly));
        Ok((
            (host.clone(), *port),
            Arc::clone(node.ok_or_else(unserved)?),
        ))
    }

    /// Sends where the redirect says, once: what comes back is the answer.
    async fn follow(
        &self,
        redirect: &(Redirect, bool),
        answered: &str,
        pipeline: &Pipeline,
    ) -> Result<Vec<Value>, ClientError> {
        let (to, ask) = redirect;
        let host = match to.host.as_str() {
            "" => answered.to_owned(),
            host => host.to_owned(),
        };
        if !ask {
            self.wanted.notify_one();
        }
        let node = self.node((host, to.port, false));
        if *ask {
            node.send(&pipeline.asking()).await
        } else {
            node.send(pipeline).await
        }
    }

    /// The replies of a plain pipeline with each redirected command sent again.
    async fn follow_each(
        &self,
        mut replies: Vec<Value>,
        answered: &str,
        pipeline: &Pipeline,
    ) -> Result<Vec<Value>, ClientError> {
        let mut again: Vec<((Redirect, bool), Vec<usize>)> = Vec::new();
        for (at, reply) in replies.iter().enumerate() {
            let Some(to) = redirect_in(reply) else {
                continue;
            };
            match again.iter_mut().find(|(known, _)| *known == to) {
                Some((_, places)) => places.push(at),
                None => again.push((to, vec![at])),
            }
        }
        for (to, places) in again {
            let answers = self.follow(&to, answered, &pipeline.only(&places)).await?;
            for (at, answer) in places.into_iter().zip(answers) {
                if let Some(reply) = replies.get_mut(at) {
                    *reply = answer;
                }
            }
        }
        Ok(replies)
    }

    async fn send(
        &self,
        slot: u16,
        replica: bool,
        pipeline: &Pipeline,
    ) -> Result<Vec<Value>, ClientError> {
        let ((host, _), node) = self.serving(slot, replica)?;
        let answer = node.send(pipeline).await;
        if matches!(
            answer,
            Err(ClientError::Connection(_) | ClientError::Timeout)
        ) {
            self.wanted.notify_one();
        }
        if let Some(to) = refused_redirect(&answer) {
            return self.follow(&to, &host, pipeline).await;
        }
        match answer {
            Ok(replies) if !pipeline.is_atomic() => {
                self.follow_each(replies, &host, pipeline).await
            }
            other => other,
        }
    }
}

impl Range {
    fn copy(&self) -> Self {
        Self {
            start: self.start,
            end: self.end,
            primary: self.primary.clone(),
            replicas: self.replicas.clone(),
        }
    }
}

impl Cluster {
    /// Reads the slots from the first seed that answers and connects every primary, or none of them when `lazy`.
    ///
    /// # Errors
    /// [`ClientError`]: of the last seed when none answers, or of a primary that cannot be connected.
    pub async fn connect(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        settings: ClusterSettings,
    ) -> Result<Self, ClientError> {
        let inner = Arc::new(Inner {
            handle: handle.clone(),
            timer,
            settings,
            table: Mutex::new(Arc::default()),
            wanted: Notify::new(),
            refreshes: AtomicU64::new(0),
            turn: AtomicUsize::new(0),
        });
        let ranges = inner.ask_seeds().await?;
        let mut made = BTreeMap::new();
        if !inner.settings.lazy {
            let keys: BTreeSet<Key> = ranges
                .iter()
                .map(|range| (range.primary.0.clone(), range.primary.1, false))
                .collect();
            let connected = sr_rt::join_all(keys.into_iter().map(|key| {
                let inner = &inner;
                async move {
                    let settings = inner.node_settings(&key);
                    let node =
                        Redial::connect(&inner.handle, Arc::clone(&inner.timer), settings).await;
                    (key, node)
                }
            }))
            .await;
            let mut failed = None;
            for (key, node) in connected {
                match node {
                    Ok(node) => drop(made.insert(key, Arc::new(node))),
                    Err(error) => failed = Some(error),
                }
            }
            if let Some(error) = failed {
                close_all(made).await;
                return Err(error);
            }
        }
        inner.publish(ranges, made);
        let refresher = handle.spawn(Arc::clone(&inner).keep_fresh());
        Ok(Self { inner, refresher })
    }

    /// One round trip on the primary of the slot, followed once when `MOVED` or `ASK` sends it elsewhere.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn send(&self, slot: u16, pipeline: &Pipeline) -> Result<Vec<Value>, ClientError> {
        self.inner.send(slot, false, pipeline).await
    }

    /// One round trip of read commands on the replicas of the slot in turn, on its primary when there is none.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn read_replica(
        &self,
        slot: u16,
        pipeline: &Pipeline,
    ) -> Result<Vec<Value>, ClientError> {
        self.inner.send(slot, true, pipeline).await
    }

    /// Gives up the connections of the nodes that serve the slot; each is dialled again.
    pub fn renew(&self, slot: u16) {
        for replica in [false, true] {
            if let Ok((_, node)) = self.inner.serving(slot, replica) {
                node.renew();
            }
        }
    }

    /// The primary that serves the slot and its connection.
    pub(crate) fn primary_node(&self, slot: u16) -> Option<((String, u16), Arc<Redial>)> {
        self.inner.serving(slot, false).ok()
    }

    /// Asks for a read of the slots: a caller that gave up on a node before its request timed out tells so.
    pub fn doubt(&self) {
        self.inner.wanted.notify_one();
    }

    /// The primaries of the last read of the slots.
    #[must_use]
    pub fn primaries(&self) -> Vec<(String, u16)> {
        let table = self.inner.table();
        let primaries: BTreeSet<&(String, u16)> =
            table.ranges.iter().map(|range| &range.primary).collect();
        primaries.into_iter().cloned().collect()
    }

    /// How many times the slots have been read after the connect.
    #[must_use]
    pub fn refreshes(&self) -> u64 {
        self.inner.refreshes.load(Ordering::Acquire)
    }

    /// Ends every task and connection and waits for them.
    pub async fn close(self) {
        self.refresher.abort();
        // an aborted task answers with a join error, which says nothing new
        let _ = self.refresher.await;
        let table = std::mem::take(
            &mut *self
                .inner
                .table
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        if let Some(table) = Arc::into_inner(table) {
            close_all(table.nodes).await;
        }
    }
}

/// Closes each node that no request holds; another one ends with its last request.
async fn close_all(nodes: BTreeMap<Key, Arc<Redial>>) {
    for node in nodes.into_values() {
        if let Some(node) = Arc::into_inner(node) {
            node.close().await;
        }
    }
}
