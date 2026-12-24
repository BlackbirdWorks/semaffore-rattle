//! The segment store of one `type: valkey` connection: how it is made and what it keeps.

mod lookup;
mod port;
mod probe;
mod replies;
mod send;
mod transaction;
mod write;

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_config::{StoreTls, ValkeyConnection};
use sr_core::poll::{Class, Target, TimerWaiter, Waiter};
use sr_core::secret::{resolve_secret_with, Lookup};
use sr_core::segments::{ProbePlan, StoreError};
use sr_core::swap::Swap;
use sr_core::trace::PassTrace;
use sr_log::{Logger, Value as Field};
use sr_rt::{Handle, JoinHandle, Timer};

use crate::client::{ClientError, Credentials};
use crate::connector::{self, Endpoint, Phases};
use crate::dial::{Dial, Roots, SystemRoots};
use crate::errors::classify_check;
use crate::link::Link;
use crate::options::{DialTracer, GlideOptions, ReadFrom};
use crate::shards::Shards;
use crate::topology::Topology;

pub use probe::slot_groups;
use transaction::Transaction;

const TARGET: &str = "semaffore_valkey";
/// Default timeout of one lookup call (semaphore `DefaultLookupTimeout`).
const DEFAULT_LOOKUP_TIMEOUT: Duration = Duration::from_millis(100);
/// Default connect timeout.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Default request timeout of the client (ten lookup timeouts, at least one second).
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(1);
/// How often a connection that is not made is dialled again (semaphore `segmentstore.DefaultRetryInterval`).
const CONNECT_RETRY: Duration = Duration::from_secs(1);
/// The lookups in a row that fail for a store that does not answer before a reconnect starts (semaphore
/// `reviveAfterFailures`).
const REVIVE_AFTER_FAILURES: u32 = 2;
/// The wait between two tries of a reconnect, and after one before the next may start (semaphore `reviveGap`).
const REVIVE_GAP: Duration = Duration::from_millis(250);

/// A Valkey connection that cannot be built.
#[derive(Debug)]
#[non_exhaustive]
pub enum ValkeyBuildError {
    /// A setting that this relay does not serve yet.
    NotSupported(String, &'static str),
    /// No address.
    NoAddress(String),
    /// An address that is not `host:port`.
    Address(String),
    /// A secret that cannot be read.
    Secret(String),
    /// The CA bundle file cannot be read.
    CaBundle(String),
    /// The client refused the settings.
    Client(String),
}

impl std::fmt::Display for ValkeyBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSupported(name, what) => {
                write!(f, "connection {name:?}: {what} is not supported yet")
            }
            Self::NoAddress(name) => {
                write!(
                    f,
                    "connection {name:?}: a valkey connection needs an address"
                )
            }
            Self::Address(name) => write!(f, "connection {name:?}: the address is not host:port"),
            Self::Secret(name) => write!(f, "connection {name:?}: a secret could not be read"),
            Self::CaBundle(name) => {
                write!(
                    f,
                    "connection {name:?}: the CA bundle file could not be read"
                )
            }
            Self::Client(name) => write!(f, "connection {name:?}: the client could not be made"),
        }
    }
}

impl std::error::Error for ValkeyBuildError {}

/// A task of a store: ended and waited for by [`Self::end`], aborted when the store is dropped without a close.
#[derive(Default)]
struct Owned(Mutex<Option<JoinHandle<()>>>);

impl Owned {
    fn keep(&self, task: JoinHandle<()>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
    }

    async fn end(&self) {
        let task = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(task) = task {
            task.abort();
            // an aborted task answers with a join error, which says nothing new
            let _ = task.await;
        }
    }
}

/// The state of the reconnect of a connection (semaphore `reconnectState`).
#[derive(Debug, Default)]
struct Revival {
    streak: AtomicU32,
    running: AtomicBool,
    succeeded: AtomicU64,
}

/// The segment store of one `type: valkey` connection.
pub struct ValkeyStore {
    name: String,
    handle: Handle,
    timer: Arc<dyn Timer>,
    log: Logger,
    endpoint: Arc<Endpoint>,
    read_from: ReadFrom,
    tx: Arc<Transaction>,
    /// The first address, dialled by the relay itself to tell why a connection cannot be made.
    dial: Option<Dial>,
    /// The commands the segments of the connection need, told by the loader; `None` until a segment uses it.
    plan: Swap<Option<ProbePlan>>,
    /// The connection writes `startup`: its start check ends with the dial.
    eager: bool,
    /// The start check was refused the metadata read; the first read of the metadata takes it.
    meta_denied: AtomicBool,
    /// The task of the last try of the transaction; ended with the store.
    retry: Owned,
    /// The tracer of the background work of the store.
    tracer: Option<DialTracer>,
    /// The task that owns the connection's life ([`connector`]); ended with the store.
    late: Owned,
    /// Whether the connection was made, as lookups wait for it (Go: `connection.first`).
    phases: Arc<Phases>,
    pass_trace: PassTrace,
    read_retry: bool,
    lookup_timeout: Duration,
    io_timeout: Duration,
    /// The bound of one reconnect (`timeouts.connect`).
    connect_timeout: Duration,
    /// What the reconnect after a lost connection keeps.
    revival: Arc<Revival>,
    /// The task of the last reconnect; ended with the store.
    revive: Owned,
    /// Waits between the tries of a reconnect.
    waiter: Arc<dyn Waiter>,
    /// The fast fail of a cluster node that takes no connection.
    shards: Shards,
    /// What the connection is, for the text of a failed start.
    target: Target,
    up: AtomicBool,
    refused_logged: AtomicBool,
    read_only_refusals: AtomicU64,
    sends: AtomicU64,
}

impl std::fmt::Debug for ValkeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValkeyStore")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// The class of a failed try to make or use a connection.
pub(crate) async fn class_of(
    handle: &Handle,
    timer: &dyn Timer,
    dial: Option<&Dial>,
    err: &ClientError,
) -> Class {
    let class = classify_check(err);
    // the client says timeout, or words a connect failure in no known way: the relay's own dial tells why
    let ask = class == Class::Timeout
        || (class == Class::Other && matches!(err, ClientError::Connection(_)));
    match dial {
        Some(dial) if ask => dial.class(handle, timer).await.unwrap_or(class),
        _ => class,
    }
}

fn split_address(name: &str, address: &str) -> Result<(String, u16), ValkeyBuildError> {
    let bad = || ValkeyBuildError::Address(name.to_owned());
    let (host, port) = address.rsplit_once(':').ok_or_else(bad)?;
    let port = port.parse::<u16>().map_err(|_| bad())?;
    if host.is_empty() {
        return Err(bad());
    }
    Ok((host.to_owned(), port))
}

/// Does the connection retry a read after a network error (semaphore `StoreRetry.NetworkRetry`)? A `retry` block that
/// does not say `attempts: 0` turns it on; the count never bounds it, the one deadline of the call does. A batch with a
/// transaction is never sent again, whatever this says.
fn retries_of(conn: &ValkeyConnection) -> bool {
    conn.retry.is_some_and(|r| r.attempts != Some(0))
}

/// The request timeout of the client: the connection's `timeouts.io`, else the default of the deployment.
fn io_timeout_of(set: Option<sr_config::Duration>, options: &GlideOptions) -> Duration {
    set.map_or_else(
        || options.default_io_timeout.unwrap_or(DEFAULT_IO_TIMEOUT),
        sr_config::Duration::get,
    )
}

/// valkey-go's `ConnWriteTimeout` as semaphore sets it (`valkeydial.ClientOption`, Apache-2.0 library behaviour):
/// `timeouts.io`, else ten lookup timeouts, at least a second and at most a minute.
fn write_timeout_of(conn: &ValkeyConnection) -> Duration {
    let lookup = conn
        .lookup_timeout
        .map_or(DEFAULT_LOOKUP_TIMEOUT, sr_config::Duration::get);
    conn.timeouts.and_then(|t| t.io).map_or_else(
        || {
            lookup
                .saturating_mul(10)
                .clamp(Duration::from_secs(1), Duration::from_secs(60))
        },
        sr_config::Duration::get,
    )
}

/// The name the certificate is checked against is the address host: another one is not served.
fn refuse_server_name(name: &str, conn: &ValkeyConnection) -> Result<(), ValkeyBuildError> {
    if conn
        .tls
        .as_ref()
        .is_some_and(|t| t.enable && t.server_name.is_some())
    {
        return Err(ValkeyBuildError::NotSupported(
            name.to_owned(),
            "tls.serverName (the GLIDE client checks the certificate against the address host)",
        ));
    }
    Ok(())
}

/// The credentials of the connection: none without a password.
async fn credentials(
    handle: &Handle,
    name: &str,
    conn: &ValkeyConnection,
    var: &Lookup,
) -> Result<Option<Credentials>, ValkeyBuildError> {
    if conn.password.is_none() {
        return Ok(None);
    }
    let password = resolve_secret_with(handle, conn.password.as_ref(), var)
        .await
        .ok()
        .flatten()
        .ok_or_else(|| ValkeyBuildError::Secret(name.to_owned()))?;
    let user = conn.username.clone().filter(|u| !u.is_empty());
    Ok(Some(Credentials::new(user, password)))
}

/// What the connection trusts when TLS is on: the system roots plus the CA bundle.
async fn roots(
    handle: &Handle,
    name: &str,
    tls: Option<&StoreTls>,
    options: &GlideOptions,
) -> Result<Option<Roots>, ValkeyBuildError> {
    let Some(tls) = tls else {
        return Ok(None);
    };
    let ca = match tls.ca_bundle_file.as_deref() {
        Some(path) => Some(
            sr_rt::fs::read(handle, std::path::Path::new(path))
                .await
                .map_err(|_| ValkeyBuildError::CaBundle(name.to_owned()))?,
        ),
        None => None,
    };
    let system = options
        .system_roots
        .clone()
        .unwrap_or(SystemRoots::Platform);
    Ok(Some(Roots::new(system, ca)))
}

/// What the client of the connection is made from, and the relay's own dial of the first address.
async fn link(
    (handle, timer): (&Handle, &Arc<dyn Timer>),
    name: &str,
    conn: &ValkeyConnection,
    options: &GlideOptions,
    var: &Lookup,
) -> Result<(Link, Option<Dial>), ValkeyBuildError> {
    let addresses = conn
        .addresses
        .iter()
        .map(|a| split_address(name, a))
        .collect::<Result<Vec<_>, _>>()?;
    let timeouts = conn.timeouts;
    let connect_timeout = timeouts
        .and_then(|t| t.connect)
        .map_or(DEFAULT_CONNECT_TIMEOUT, sr_config::Duration::get);
    let tls = conn.tls.as_ref().filter(|t| t.enable);
    let roots = roots(handle, name, tls, options).await?;
    let credentials = credentials(handle, name, conn, var).await?;
    let dial = Dial::of(&addresses, roots.clone(), connect_timeout);
    let tls = match roots {
        Some(roots) => {
            let trust = handle.spawn_blocking(move || roots.trust()).await;
            let Ok(Ok(trust)) = trust else {
                return Err(ValkeyBuildError::Client(name.to_owned()));
            };
            Some(trust)
        }
        None => None,
    };
    let link = Link {
        handle: handle.clone(),
        timer: Arc::clone(timer),
        addresses,
        read_from: options.read_from.unwrap_or(ReadFrom::Primary),
        io_timeout: io_timeout_of(timeouts.and_then(|t| t.io), options),
        connect_timeout,
        write_timeout: write_timeout_of(conn),
        tls,
        credentials,
        db: conn.db.unwrap_or(0),
        read_only_endpoint: options.read_only_endpoint,
    };
    Ok((link, dial))
}

impl ValkeyStore {
    /// Make the store of a connection with the deployment settings of `options`, on the runtime of `handle` with the
    /// waits of `timer`. The connection is made in the background: a store that is down never fails this call.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    pub async fn connect_with(
        runtime: (&Handle, &Arc<dyn Timer>),
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
        var: &Lookup,
    ) -> Result<Self, ValkeyBuildError> {
        let (handle, timer) = runtime;
        if conn.sentinel.is_some() {
            return Err(ValkeyBuildError::NotSupported(name.to_owned(), "sentinel"));
        }
        if options.cluster && options.read_only_endpoint {
            return Err(ValkeyBuildError::NotSupported(
                name.to_owned(),
                "a read-only endpoint in cluster mode (the cluster client reads replicas through readFrom)",
            ));
        }
        refuse_server_name(name, conn)?;
        if conn.addresses.is_empty() {
            return Err(ValkeyBuildError::NoAddress(name.to_owned()));
        }
        let lookup_timeout = conn
            .lookup_timeout
            .map_or(DEFAULT_LOOKUP_TIMEOUT, sr_config::Duration::get);
        let (link, dial) = link(runtime, name, conn, options, var).await?;
        let (io_timeout, connect_timeout, read_from) =
            (link.io_timeout, link.connect_timeout, link.read_from);
        let log = options
            .logger
            .as_ref()
            .map_or_else(Logger::disabled, |log| log.at(TARGET));
        let waiter: Arc<dyn Waiter> = options.retry_waiter.as_ref().map_or_else(
            || Arc::new(TimerWaiter::new(Arc::clone(timer))) as Arc<dyn Waiter>,
            |w| Arc::clone(&w.0),
        );
        let endpoint = Arc::new(Endpoint::default());
        endpoint
            .read_only
            .store(options.read_only_endpoint, Ordering::Relaxed);
        let phases = Arc::new(Phases::new(lookup_timeout, Arc::clone(timer)));
        // with several seeds the client tries each of them: a look at the first address alone would call a live
        // store down
        let probe = (link.addresses.len() == 1).then(|| dial.clone()).flatten();
        let task = connector::spawn(
            handle,
            connector::Dial {
                name: name.to_owned(),
                link,
                probe,
                topology: Topology::of(conn, options),
                bound: connect_timeout,
                retry: CONNECT_RETRY,
                waiter: Arc::clone(&waiter),
                tracer: options.dial_tracer.clone(),
                endpoint: Arc::clone(&endpoint),
                phases: Arc::clone(&phases),
                log: log.clone(),
            },
        );
        let late = Owned::default();
        late.keep(task);
        Ok(Self {
            name: name.to_owned(),
            handle: handle.clone(),
            timer: Arc::clone(timer),
            log,
            endpoint,
            read_from,
            late,
            phases,
            pass_trace: options.pass_trace.clone(),
            tx: Arc::new(Transaction::new(
                conn.atomic,
                options.transaction_recheck,
                Arc::clone(timer),
            )),
            dial,
            plan: Swap::default(),
            eager: conn.startup.is_some(),
            meta_denied: AtomicBool::new(false),
            retry: Owned::default(),
            tracer: options.dial_tracer.clone(),
            read_retry: retries_of(conn),
            lookup_timeout,
            io_timeout,
            connect_timeout,
            revival: Arc::default(),
            revive: Owned::default(),
            shards: Shards::new(
                handle,
                Arc::clone(timer),
                Arc::clone(&waiter),
                connect_timeout,
            ),
            waiter,
            target: Target {
                kind: "valkey",
                endpoint: conn.addresses.join(","),
                dial_bound: connect_timeout,
            },
            up: AtomicBool::new(true),
            refused_logged: AtomicBool::new(false),
            read_only_refusals: AtomicU64::new(0),
            sends: AtomicU64::new(0),
        })
    }

    /// The bound of one lookup call (`segments.resolver.callTimeout`). The one deadline of a lookup is the smaller of
    /// it and `lookupTimeout`, so each node group ends here and the replies of the others are kept.
    #[must_use]
    pub fn with_call_timeout(mut self, limit: Duration) -> Self {
        self.lookup_timeout = self.lookup_timeout.min(limit);
        self
    }

    /// How many sends the lookup calls made so far: each try of a batch counts, a retry and the plain send after a
    /// refused transaction included.
    #[must_use]
    pub fn lookup_sends(&self) -> u64 {
        self.sends.load(Ordering::Relaxed)
    }

    /// Is the connection a read-only endpoint (no primary at the address, served in the static way)?
    #[must_use]
    pub fn read_only_endpoint(&self) -> bool {
        self.endpoint.read_only.load(Ordering::Relaxed)
    }

    /// Do the lookups run in a transaction now? Off when the user may not run `MULTI` or `EXEC`.
    #[must_use]
    pub fn transaction_enabled(&self) -> bool {
        self.tx.enabled()
    }

    /// How many tries of the refused transaction have ended (never part of an evaluation's round trip).
    #[must_use]
    pub fn transaction_tries(&self) -> u64 {
        self.tx.tries()
    }

    /// How many writes the server has refused with `READONLY` (a counter for the operator, never a key or value).
    #[must_use]
    pub fn read_only_refusals(&self) -> u64 {
        self.read_only_refusals.load(Ordering::Relaxed)
    }

    /// Ends every task of the store and waits for it, so the shutdown owns them: the one that dials, the reconnect,
    /// the try of a refused transaction and those of the client.
    pub async fn close(&self) {
        for owned in [&self.late, &self.revive, &self.retry] {
            owned.end().await;
        }
        self.shards.close().await;
        let client = self.endpoint.client.swap(Arc::new(None));
        if let Some(Some(client)) = Arc::into_inner(client) {
            client.close().await;
        }
    }

    /// The logger of the store, for what writes through it.
    pub(crate) const fn logger(&self) -> &Logger {
        &self.log
    }

    /// Counts a `READONLY` refusal and logs the first one: the endpoint is a replica, which is a configuration fault.
    fn refusal(&self, err: StoreError) {
        if err == StoreError::ReadOnly {
            self.read_only_refusals.fetch_add(1, Ordering::Relaxed);
            if !self.refused_logged.swap(true, Ordering::Relaxed) {
                self.log.error(
                    "the valkey endpoint is read-only (a replica): writes need the endpoint of the primary; not retried",
                    &[("connection", Field::display(&self.name))],
                );
            }
        }
    }

    fn note(&self, up: bool) {
        if self.up.swap(up, Ordering::Relaxed) != up {
            let fields = [("connection", Field::display(&self.name))];
            if up {
                self.log.info("segment store reachable", &fields);
            } else {
                self.log.warn(
                    "segment store not reachable: its segments follow their onError",
                    &fields,
                );
            }
        }
    }
}
