//! The life of the connection, apart from the requests: one owned task dials it with the connect timeout and dials it
//! again after a failure, and a request that finds it not made follows semaphore (`segmentstore.connection.await`): it
//! waits for the end of the first dial, at most one lookup timeout, and once that wait was spent, or the first dial
//! ended in a failure, it fails at once until a dial succeeds.

use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use sr_core::poll::{Class, Waiter};
use sr_core::swap::Swap;
use sr_core::trace::{Attr, Span};
use sr_log::Logger;
use sr_rt::{watch, Handle, JoinHandle, Timer};

use crate::client::ClientError;
use crate::link::{Client, Link};
use crate::options::{DialTracer, ReadFrom};
use crate::topology::{self, Topology};

/// Where the first dial of the connection is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The first dial has not ended.
    Dialing,
    /// The first dial failed; the task tries again.
    Down,
    /// The client is made.
    Up,
}

/// The phase of the connection, shared by the task that dials and the requests that wait for it.
pub(crate) struct Phases {
    tx: watch::Sender<Phase>,
    timer: Arc<dyn Timer>,
    /// When the first request began to wait: the one wait of semaphore (`gaveUp`) is spent at `began + wait`, whatever
    /// deadline of its own cut a request short before.
    began: OnceLock<Instant>,
    wait: Duration,
    /// Why the last dial failed, for the class of a request that is refused (semaphore `check.lastDial`).
    last: Mutex<Option<ClientError>>,
    /// The class of that failure, for the lookups that are refused (semaphore `unreachedClass`).
    class: Mutex<Option<Class>>,
}

impl Phases {
    /// A connection whose first dial is running; a request waits for it at most `wait`.
    pub(crate) fn new(wait: Duration, timer: Arc<dyn Timer>) -> Self {
        Self {
            tx: watch::channel(Phase::Dialing).0,
            timer,
            began: OnceLock::new(),
            wait,
            last: Mutex::new(None),
            class: Mutex::new(None),
        }
    }

    /// Why the connection is not made: the error of the last dial, a timeout when none ended.
    pub(crate) fn why(&self) -> ClientError {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .unwrap_or(ClientError::Timeout)
    }

    /// Why a lookup finds no connection: the class of the last failed dial, a timeout while none is known.
    pub(crate) fn class(&self) -> Class {
        self.class
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or(Class::Timeout)
    }

    fn classed(&self, class: Class) {
        *self.class.lock().unwrap_or_else(PoisonError::into_inner) = Some(class);
    }

    fn fail(&self, err: ClientError) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(err);
        self.set(Phase::Down);
    }

    fn set(&self, phase: Phase) {
        self.tx.send_modify(|now| {
            // a later failure never takes the first outcome back: only a success changes a Down
            if phase == Phase::Up || *now == Phase::Dialing {
                phase
            } else {
                *now
            }
        });
    }

    /// The phase now.
    pub(crate) fn now(&self) -> Phase {
        *self.tx.borrow()
    }

    /// Waits for the first dial to end, at most `limit`; the phase it is in then.
    pub(crate) async fn settled(&self, limit: Duration) -> Phase {
        let mut rx = self.tx.subscribe();
        // not `wait_for`: Rattle refuses a future of another crate that holds its predicate
        let ended = async {
            loop {
                let phase = *rx.borrow_and_update();
                if phase != Phase::Dialing {
                    return Some(phase);
                }
                if rx.changed().await.is_err() {
                    return None;
                }
            }
        };
        match sr_rt::timeout(&*self.timer, limit, ended).await {
            Ok(Some(phase)) => phase,
            Ok(None) | Err(_) => self.now(),
        }
    }

    /// The rule of a request: `Ok` when the connection is made. While the first dial runs the request waits for it, one
    /// lookup timeout at most; a request that finds the wait spent, or the first dial failed, is refused at once.
    pub(crate) async fn ready(&self) -> Result<(), ClientError> {
        let phase = match self.now() {
            Phase::Dialing => {
                let began = *self.began.get_or_init(|| self.timer.now());
                let spent = self.timer.now().saturating_duration_since(began);
                self.settled(self.wait.saturating_sub(spent)).await
            }
            ended @ (Phase::Down | Phase::Up) => ended,
        };
        if phase == Phase::Up {
            Ok(())
        } else {
            Err(self.why())
        }
    }
}

/// The client of the connection, none until it is made.
#[derive(Default)]
pub(crate) struct Endpoint {
    pub(crate) client: Swap<Option<Client>>,
    pub(crate) read_only: std::sync::atomic::AtomicBool,
}

/// What the task dials with.
pub(crate) struct Dial {
    pub(crate) name: String,
    pub(crate) link: Link,
    /// The relay's own dial of the first address: it tells a refusal or a name that does not resolve at once, where
    /// the client reports it only after its own connect tries (valkey-go fails at once).
    pub(crate) probe: Option<crate::dial::Dial>,
    pub(crate) topology: Topology,
    /// The bound of one dial: the connect timeout of the connection (explicit, else five seconds as valkey-go).
    pub(crate) bound: Duration,
    pub(crate) retry: Duration,
    pub(crate) waiter: Arc<dyn Waiter>,
    pub(crate) tracer: Option<DialTracer>,
    pub(crate) endpoint: Arc<Endpoint>,
    pub(crate) phases: Arc<Phases>,
    pub(crate) log: Logger,
}

/// Starts the task. It ends when the connection is made, or when the store closes it or is dropped (which aborts it).
pub(crate) fn spawn(handle: &Handle, dial: Dial) -> JoinHandle<()> {
    handle.spawn(dial.run())
}

impl Dial {
    /// One dial: the quick look at the address, then the client. The look has the connect timeout of its own, so a
    /// slow handshake that the look passed leaves the client its whole connect timeout (a cluster: the seed nodes and
    /// then the nodes of the topology, each within the connect timeout, so three). `told` is set when the look has
    /// classed the failure. The class of the last failed dial stays until this one has its own.
    async fn attempt(&self, told: &mut bool) -> Result<Client, ClientError> {
        if let Some(probe) = &self.probe {
            let class = probe.class(&self.link.handle, &*self.link.timer).await;
            if let Some(class @ (Class::Refused | Class::Dns)) = class {
                self.phases.classed(class);
                *told = true;
                return Err(ClientError::Timeout);
            }
        }
        let bound = match self.topology {
            Topology::Single => self.bound,
            Topology::Cluster | Topology::Detect => self.bound.saturating_mul(3),
        };
        let connect = topology::connect(&self.link, self.topology, &self.name, &self.log);
        sr_rt::timeout(&*self.link.timer, bound, connect)
            .await
            .unwrap_or(Err(ClientError::Timeout))
    }

    /// The client of a replica-only endpoint, connected within the connect timeout. A failure keeps the connector
    /// dialling.
    async fn static_up(&self) -> bool {
        let again = Link {
            read_only_endpoint: true,
            ..self.link.clone()
        };
        let made = sr_rt::timeout(&*self.link.timer, self.bound, again.standalone()).await;
        let Ok(Ok(client)) = made else {
            return false;
        };
        self.publish(Client::Standalone(client));
        self.endpoint
            .read_only
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.log.info(
            "the valkey connection is read-only: the endpoint has no primary",
            &[("connection", sr_log::Value::display(&self.name))],
        );
        true
    }

    /// A cluster whose client was not made: the slots are asked from the first seed that answers, and each node
    /// connects with its first request (semaphore's library connects a node when it is first used).
    async fn node_by_node(&self) -> bool {
        if self.topology == Topology::Single
            || self.link.read_from != ReadFrom::Primary
            || self.link.db != 0
        {
            return false;
        }
        let lazy = self.link.cluster(true);
        match sr_rt::timeout(&*self.link.timer, self.bound, lazy).await {
            Ok(Ok(client)) => {
                self.publish(Client::Cluster(client));
                true
            }
            Ok(Err(_)) | Err(_) => false,
        }
    }

    fn publish(&self, client: Client) {
        self.endpoint.client.store(Arc::new(Some(client)));
    }

    /// The span of one try (Go `valkeyotel` `trackDialing`: kind client, the server address, a root when the dial is
    /// background work). The address is the first of the connection, which the try starts with.
    fn span(&self) -> Option<Box<dyn Span>> {
        let mut span = self.tracer.as_ref()?.0.dial("valkey.dial")?;
        span.set("db.system", Attr::Str("valkey".to_owned()));
        if let Some((host, port)) = self.link.addresses.first() {
            span.set("server.address", Attr::Str(host.clone()));
            span.set("server.port", Attr::Int(i64::from(*port)));
        }
        Some(span)
    }

    /// Ends the span of a try; a failed one carries the class of the failure, never the text of the client.
    fn ended(span: Option<Box<dyn Span>>, class: Option<Class>) {
        let Some(mut span) = span else {
            return;
        };
        match class {
            Some(class) => {
                span.set("error.type", Attr::Str(class.word().to_owned()));
                span.fail(class.word());
            }
            None => span.ok(),
        }
    }

    /// One try and, after a failure, the wait for the next; true when the connection is made.
    async fn step(&self) -> bool {
        let span = self.span();
        let mut told = false;
        let err = match self.attempt(&mut told).await {
            Ok(client) => {
                Self::ended(span, None);
                self.publish(client);
                self.phases.set(Phase::Up);
                return true;
            }
            // a replica-only endpoint (one address): the client in the static way is the connection
            Err(ClientError::NoPrimary)
                if self.link.addresses.len() == 1 && self.static_up().await =>
            {
                Self::ended(span, None);
                self.phases.set(Phase::Up);
                return true;
            }
            Err(err) => err,
        };
        // the cluster client connects every node or none: a node that hangs must not keep the others out
        if self.node_by_node().await {
            Self::ended(span, None);
            self.phases.set(Phase::Up);
            return true;
        }
        self.phases.fail(err.clone());
        if !told {
            // set after the failure is published: the look may take a connect timeout
            let class = crate::store::class_of(
                &self.link.handle,
                &*self.link.timer,
                self.probe.as_ref(),
                &err,
            )
            .await;
            self.phases.classed(class);
        }
        Self::ended(span, Some(self.phases.class()));
        self.waiter.wait(self.retry).await;
        false
    }

    async fn run(self) {
        while !self.step().await {}
    }
}
