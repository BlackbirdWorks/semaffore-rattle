//! The deployment settings of a store.

use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::Waiter;
use sr_core::trace::{PassTrace, SharedTracer};

use crate::dial::SystemRoots;

/// Where reads go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadFrom {
    /// The primary only.
    Primary,
    /// A replica when there is one.
    PreferReplica,
}

/// Deployment settings that the bootstrap does not carry (yet).
#[derive(Clone, Default)]
pub struct GlideOptions {
    /// The segment pass that the calls of the background work are told under.
    pub pass_trace: PassTrace,
    /// Use the cluster client without asking the server. When unset, the server is asked at the connect whether it is
    /// a cluster (unless the connection sets `forceSingleClient`), as semaphore does.
    pub cluster: bool,
    /// Where reads go: `None` is the primary only. A replica-only deployment (a Global Datastore secondary) needs
    /// a replica strategy.
    pub read_from: Option<ReadFrom>,
    /// The address is a read-only endpoint (a replica, for example a Global Datastore secondary) with no primary
    /// among the addresses. The standalone client then trusts the address as given instead of asking for a primary
    /// with `INFO REPLICATION`. Writes are refused by the server with `READONLY`.
    pub read_only_endpoint: bool,
    /// The request timeout when the connection sets none (`timeouts.io`). `None` takes one second, the default of the
    /// lookups; the usage exporter takes 30 seconds, as semaphore's exporter does (`cloudtimeout.Default`, the bound
    /// of one flush), because one transaction of 500 flags is about a thousand commands.
    pub default_io_timeout: Option<Duration>,
    /// The wait before the first try of a refused transaction; `None` is one minute (it doubles up to 15 minutes).
    pub transaction_recheck: Option<Duration>,
    /// The roots the platform trusts, when not read from the platform (a test puts a run-time root here).
    pub system_roots: Option<SystemRoots>,
    /// The wait between the tries of the connection that is not made yet; `None` is a timer. A test drives it.
    pub retry_waiter: Option<RetryWaiter>,
    /// The tracer of the `valkey.dial` span of each try of the background dial; `None` traces nothing.
    pub dial_tracer: Option<DialTracer>,
    /// The logger of the store; `None` is silent.
    pub logger: Option<sr_log::Logger>,
}

/// The [`Waiter`] of the connection's retries, shared.
#[derive(Clone)]
pub struct RetryWaiter(pub Arc<dyn Waiter>);

/// The tracer of the background work of a store: the dial of the connection and the recheck of the transaction.
#[derive(Clone)]
pub struct DialTracer(pub SharedTracer);

impl std::fmt::Debug for DialTracer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DialTracer")
    }
}

impl std::fmt::Debug for RetryWaiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetryWaiter")
    }
}
