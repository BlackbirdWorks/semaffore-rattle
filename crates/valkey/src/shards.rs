//! One shard for each primary of a cluster.
//!
//! A node client that has lost its connection holds a request until it has one again. So while a request waits, the
//! node is dialled: a refused dial ends the request, and the node is down until a later dial passes. One task of the
//! shard dials, one dial at a time: every waiting request sees its result, and no request's end cancels it. A request
//! that ends unanswered starts the dial too, as its bound may be shorter than the wait for one.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sr_core::poll::{Class, Waiter};
use sr_core::source::BoxFuture;
use sr_resp::{ErrorKind, ServerError, Value};
use sr_rt::{watch, Handle, JoinHandle, Race2, Timer};

use crate::client::{ClientError, Cluster, Pipeline, Redial};
use crate::dial::Dial;

/// How long a request waits before its node is dialled.
const DIAL_AFTER: Duration = Duration::from_millis(100);
/// How often a node that is waited for, or is down, is dialled (semaphore `segmentstore.DefaultRetryInterval`).
const PROBE_EVERY: Duration = Duration::from_secs(1);

/// The connection to one node, as a [`Shard`] uses it.
pub trait Node: Send + Sync + 'static {
    /// Sends the pipeline once; the error reply of one command stays in the answer.
    fn send<'a>(&'a self, pipeline: &'a Pipeline)
        -> BoxFuture<'a, Result<Vec<Value>, ClientError>>;

    /// Dials the address of the node: why no connection can be made, `None` when one can, or nothing is known.
    fn dial(&self) -> BoxFuture<'_, Option<Class>>;
}

/// What a [`Shard`] got for a request.
#[derive(Debug)]
pub enum Sent {
    /// The answer of the node, or the failure of the call.
    Answer(Result<Vec<Value>, ClientError>),
    /// The node said that the slot is elsewhere (`MOVED`, `ASK`): the request is for another node.
    Redirected,
}

/// One primary: its connection, and whether it is down.
pub struct Shard<N> {
    node: Arc<N>,
    down: watch::Sender<bool>,
    waiter: Arc<dyn Waiter>,
    handle: Handle,
    timer: Arc<dyn Timer>,
    dialing: Mutex<Dialing>,
}

/// The one task of a shard that dials its node, ended with the shard.
#[derive(Default)]
struct Dialing {
    task: Option<JoinHandle<()>>,
    started: Option<Instant>,
    closed: bool,
}

impl<N> std::fmt::Debug for Shard<N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Shard")
    }
}

/// Does a dial say that the node takes no connection? A name that does not resolve does not say so: a lookup fails
/// for a time also while the connection that was made answers, and semaphore's library keeps such a connection.
async fn takes_no_connection<N: Node>(node: &N) -> bool {
    matches!(node.dial().await, Some(Class::Refused))
}

/// Did the node say that the slot is elsewhere?
fn redirected(answer: &Result<Vec<Value>, ClientError>) -> bool {
    let moved =
        |error: &ServerError| matches!(error.kind(), ErrorKind::Moved(_) | ErrorKind::Ask(_));
    match answer {
        Ok(values) => values.iter().any(|value| match value {
            Value::Error(text) => moved(&ServerError::parse(text)),
            _ => false,
        }),
        Err(ClientError::Refused(refusal)) => refusal.queued.iter().any(|(_, error)| moved(error)),
        Err(error) => error.server_error().is_some_and(moved),
    }
}

/// Dials the node when a request is dropped with no answer: the caller's bound (the default `lookupTimeout`) may end
/// before [`DIAL_AFTER`].
struct Unanswered<'a, N: Node>(Option<&'a Shard<N>>);

impl<N: Node> Drop for Unanswered<'_, N> {
    fn drop(&mut self) {
        if let Some(shard) = self.0 {
            shard.start_dial();
        }
    }
}

impl<N: Node> Shard<N> {
    /// A shard over the connection; `waiter` paces the dials of a node that is down, `timer` the waits of a request,
    /// and the dialling task runs on the runtime of `handle`.
    #[must_use]
    pub fn new(node: N, waiter: Arc<dyn Waiter>, handle: &Handle, timer: Arc<dyn Timer>) -> Self {
        Self {
            node: Arc::new(node),
            down: watch::channel(false).0,
            waiter,
            handle: handle.clone(),
            timer,
            dialing: Mutex::new(Dialing::default()),
        }
    }

    /// Is the node known to be down?
    #[must_use]
    pub fn is_down(&self) -> bool {
        *self.down.borrow()
    }

    /// Does the task that dials the node run?
    #[must_use]
    pub fn is_dialling(&self) -> bool {
        let dialing = self.dialing.lock().unwrap_or_else(PoisonError::into_inner);
        dialing
            .task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    }

    /// Ends the dialling task and waits for its end; the shard dials no more.
    pub async fn close(&self) {
        let task = {
            let mut dialing = self.dialing.lock().unwrap_or_else(PoisonError::into_inner);
            dialing.closed = true;
            dialing.task.take()
        };
        if let Some(task) = task {
            task.abort();
            // an aborted task answers with a join error, which says nothing new
            let _ = task.await;
        }
    }

    /// Sends the pipeline to the node. A node that is down, or that refuses a connection while the request waits,
    /// fails the call at once. A node that does not answer holds the call until the caller's bound, or the client's.
    pub async fn send(&self, pipeline: &Pipeline) -> Sent {
        // semaffore words the refusal as a timeout of the client
        let refused = || Sent::Answer(Err(ClientError::Timeout));
        if self.is_down() {
            return refused();
        }
        let mut unanswered = Unanswered(Some(self));
        let mut down = self.down.subscribe();
        let watch = async {
            let dials = async {
                sr_rt::sleep(&*self.timer, DIAL_AFTER).await;
                loop {
                    self.start_dial();
                    sr_rt::sleep(&*self.timer, PROBE_EVERY).await;
                }
            };
            let became_down = async {
                // the sender lives in the shard, so the wait ends only when the node is down
                if down.wait_for(|down| *down).await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            sr_rt::race2(became_down, dials).await;
        };
        match sr_rt::race2(self.node.send(pipeline), watch).await {
            Race2::First(answer) => {
                unanswered.0 = None;
                if redirected(&answer) {
                    Sent::Redirected
                } else {
                    Sent::Answer(answer)
                }
            }
            Race2::Second(()) => refused(),
        }
    }

    /// Dials the node in the shard's task, unless a dial is running or one started less than [`PROBE_EVERY`] ago. A
    /// refused dial marks the node down, and the task stays to dial it until a dial passes.
    fn start_dial(&self) {
        let mut dialing = self.dialing.lock().unwrap_or_else(PoisonError::into_inner);
        let now = self.timer.now();
        if dialing.closed
            || dialing
                .task
                .as_ref()
                .is_some_and(|task| !task.is_finished())
            || dialing
                .started
                .is_some_and(|at| now.saturating_duration_since(at) < PROBE_EVERY)
        {
            return;
        }
        dialing.started = Some(now);
        let node = Arc::clone(&self.node);
        let down = self.down.clone();
        let waiter = Arc::clone(&self.waiter);
        dialing.task = Some(self.handle.spawn(async move {
            if !takes_no_connection(node.as_ref()).await {
                return;
            }
            drop(down.send_replace(true));
            loop {
                waiter.wait(PROBE_EVERY).await;
                if !takes_no_connection(node.as_ref()).await {
                    break;
                }
            }
            drop(down.send_replace(false));
        }));
    }
}

impl<N> Drop for Shard<N> {
    fn drop(&mut self) {
        let dialing = self
            .dialing
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(task) = dialing.task.take() {
            task.abort();
        }
    }
}

/// The connection of the cluster client to one primary, and the relay's own dial of its address.
pub(crate) struct PrimaryNode {
    redial: Arc<Redial>,
    dial: Option<Dial>,
    handle: Handle,
    timer: Arc<dyn Timer>,
}

impl Node for PrimaryNode {
    fn send<'a>(
        &'a self,
        pipeline: &'a Pipeline,
    ) -> BoxFuture<'a, Result<Vec<Value>, ClientError>> {
        Box::pin(self.redial.send(pipeline))
    }

    fn dial(&self) -> BoxFuture<'_, Option<Class>> {
        Box::pin(async {
            match &self.dial {
                Some(dial) => dial.class(&self.handle, &*self.timer).await,
                None => None,
            }
        })
    }
}

/// The shard of one primary, with the connection it is over.
type Owned = (Arc<Redial>, Arc<Shard<PrimaryNode>>);

/// The shards of a cluster connection, each made with the first lookup of its primary.
#[derive(Default)]
struct Table {
    shards: BTreeMap<(String, u16), Owned>,
    closed: bool,
}

/// What a shard is made with.
pub(crate) struct Shards {
    handle: Handle,
    timer: Arc<dyn Timer>,
    waiter: Arc<dyn Waiter>,
    /// The bound of one dial.
    bound: Duration,
    table: Mutex<Table>,
}

impl Shards {
    pub(crate) fn new(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        waiter: Arc<dyn Waiter>,
        bound: Duration,
    ) -> Self {
        Self {
            handle: handle.clone(),
            timer,
            waiter,
            bound,
            table: Mutex::default(),
        }
    }

    /// The shard of the primary that owns the slot. A primary keeps its shard while the client keeps its connection.
    pub(crate) fn owner(&self, cluster: &Cluster, slot: u16) -> Option<Arc<Shard<PrimaryNode>>> {
        let (address, redial) = cluster.primary_node(slot)?;
        let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        if table.closed {
            return None;
        }
        if let Some((known, shard)) = table.shards.get(&address) {
            if Arc::ptr_eq(known, &redial) {
                return Some(Arc::clone(shard));
            }
        }
        // a shard of an address that is no primary any more ends with its last request
        let primaries = cluster.primaries();
        table.shards.retain(|known, _| primaries.contains(known));
        let node = PrimaryNode {
            redial: Arc::clone(&redial),
            dial: Dial::of(std::slice::from_ref(&address), None, self.bound),
            handle: self.handle.clone(),
            timer: Arc::clone(&self.timer),
        };
        let shard = Arc::new(Shard::new(
            node,
            Arc::clone(&self.waiter),
            &self.handle,
            Arc::clone(&self.timer),
        ));
        table.shards.insert(address, (redial, Arc::clone(&shard)));
        Some(shard)
    }

    /// Ends and joins the dialling task of every shard, and lets go of the connections.
    pub(crate) async fn close(&self) {
        let shards = {
            let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
            table.closed = true;
            std::mem::take(&mut table.shards)
        };
        for (_, shard) in shards.into_values() {
            shard.close().await;
        }
    }
}
