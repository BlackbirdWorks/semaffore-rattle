//! The accept loop of a listener (`listen.rs` of semaffore): cleartext HTTP/1.1 and h2c or TLS, the time limits, the bound on
//! handshakes, and the stop that drains and then closes what is left. Every connection is a task owned by the loop, so
//! nothing outlives [`serve`].

use std::collections::VecDeque;
use std::future::{pending, Future};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sr_core::poll::Waiter;
use sr_core::source::BoxFuture;
use sr_h2::frame::PREFACE;
use sr_log::{Logger, Value};
use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{
    oneshot, race2, race3, watch, Handle, JoinSet, Notify, OwnedPermit, Race2, Race3, Semaphore,
    Timer,
};
use sr_tls::{looks_like_plain_http, ServerTls, PLAIN_HTTP_ANSWER};

use crate::h1::SharedService;
use crate::tls::{Identity, DEFAULT_INTERVAL};
use crate::transport::{Secured, Transport};

/// How long a client has to finish the TLS handshake (the Go `ReadTimeout`, set before the handshake).
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// `ReadHeaderTimeout`: the time to send the request line and the headers.
pub const READ_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// `ReadTimeout`: the time to read a whole request, its body included.
pub const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// `WriteTimeout` of the main listener, counted from the end of the request headers; the ops listener has none.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// `IdleTimeout`: a kept-alive connection may stay silent this long between two requests.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// The graceful stop when nothing else is given.
pub const DEFAULT_DRAIN: Duration = Duration::from_secs(5);
/// Handshakes in progress at once, the bound on their memory and tasks; the next connection waits.
const MAX_PENDING_HANDSHAKES: usize = 1024;
/// The age from which a handshake gives way to a connection that waits for its place.
const HANDSHAKE_GRACE: Duration = Duration::from_secs(3);
const ACCEPT_PAUSE: Duration = Duration::from_secs(1);
/// As `net/http`: only the whole preface makes a cleartext connection HTTP/2.
const PREFACE_TELLS: usize = PREFACE.len();

/// The time limits of one listener.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Time to send the request line and the headers; slower: closed with no status.
    pub read_header: Duration,
    /// Time to read a whole request, its body included; slower: closed with no status.
    pub read: Duration,
    /// Time from the end of the request headers to the end of the response; none on the ops listener.
    pub write: Option<Duration>,
    /// Time a connection may stay without a request.
    pub idle: Duration,
    /// Time the connections get to finish after the stop; then they are closed.
    pub drain: Duration,
    /// Serve HTTP/2 over cleartext (prior knowledge) next to HTTP/1.1.
    pub h2c: bool,
}

impl Limits {
    /// The limits of the main listener.
    #[must_use]
    pub const fn api(h2c: bool, drain: Duration) -> Self {
        Self {
            read_header: READ_HEADER_TIMEOUT,
            read: READ_TIMEOUT,
            write: Some(WRITE_TIMEOUT),
            idle: IDLE_TIMEOUT,
            drain,
            h2c,
        }
    }

    /// The limits of the ops listener: no write timeout.
    #[must_use]
    pub const fn ops(h2c: bool, drain: Duration) -> Self {
        Self {
            write: None,
            ..Self::api(h2c, drain)
        }
    }
}

/// A listener that serves TLS.
pub struct TlsListener {
    identity: Identity,
    waiter: Arc<dyn Waiter>,
    handshake_timeout: Duration,
    max_pending: usize,
}

impl TlsListener {
    /// A listener that looks at the certificate files every [`DEFAULT_INTERVAL`] on `waiter`.
    #[must_use]
    pub fn new(identity: Identity, waiter: Arc<dyn Waiter>) -> Self {
        Self {
            identity,
            waiter,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            max_pending: MAX_PENDING_HANDSHAKES,
        }
    }

    /// The time a client has to finish the handshake.
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// How many handshakes may be in progress at once, at least one.
    #[must_use]
    pub fn with_max_pending_handshakes(mut self, count: usize) -> Self {
        self.max_pending = count.max(1);
        self
    }
}

/// What a listener counts, shared with its connections. [`Stats::wait_until`] waits for a count without a clock.
#[derive(Default)]
pub struct Stats {
    connections: AtomicUsize,
    requests: AtomicUsize,
    resumed: AtomicU64,
    failures: AtomicU64,
    tasks: AtomicUsize,
    changed: Notify,
}

/// Counts one connection or one request for as long as it lives.
pub(crate) struct Counted {
    stats: Arc<Stats>,
    of: fn(&Stats) -> &AtomicUsize,
}

impl Stats {
    /// Connections that are held, in handshake or served.
    #[must_use]
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::Acquire)
    }

    /// Requests in flight.
    #[must_use]
    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::Acquire)
    }

    /// Requests whose first byte ended an idle time: their header limit runs from then on.
    #[must_use]
    pub fn resumed(&self) -> u64 {
        self.resumed.load(Ordering::Acquire)
    }

    pub(crate) fn resume(&self) {
        self.resumed.fetch_add(1, Ordering::AcqRel);
        self.changed.notify_waiters();
    }

    /// Handshakes that did not complete.
    #[must_use]
    pub fn handshake_failures(&self) -> u64 {
        self.failures.load(Ordering::Acquire)
    }

    /// Resolves once `wanted` holds; it is asked again after each change.
    pub async fn wait_until(&self, wanted: impl Fn(&Self) -> bool) {
        loop {
            let changed = self.changed.notified();
            if wanted(self) {
                return;
            }
            changed.await;
        }
    }

    fn count(self: &Arc<Self>, of: fn(&Self) -> &AtomicUsize) -> Counted {
        of(self).fetch_add(1, Ordering::AcqRel);
        self.changed.notify_waiters();
        Counted {
            stats: Arc::clone(self),
            of,
        }
    }

    pub(crate) fn request(self: &Arc<Self>) -> Counted {
        self.count(|stats| &stats.requests)
    }

    /// Counts a request task for as long as its future lives.
    pub(crate) fn task(self: &Arc<Self>) -> Counted {
        self.count(|stats| &stats.tasks)
    }

    fn connection(self: &Arc<Self>) -> Counted {
        self.count(|stats| &stats.connections)
    }

    fn failed(&self) {
        self.failures.fetch_add(1, Ordering::AcqRel);
        self.changed.notify_waiters();
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        (self.of)(&self.stats).fetch_sub(1, Ordering::AcqRel);
        self.stats.changed.notify_waiters();
    }
}

/// What a listener runs on.
#[derive(Clone)]
pub struct Env {
    /// Spawns the connections.
    pub handle: Handle,
    /// Every limit is waited on it.
    pub timer: Arc<dyn Timer>,
    /// The log.
    pub log: Logger,
    /// The counts.
    pub stats: Arc<Stats>,
}

/// Where a listener takes its connections from: the bound socket, or a script in a test.
pub trait Accept: Send + Sync {
    /// The next connection and its peer.
    ///
    /// # Errors
    /// What the system refused; the listener asks again, after a pause unless the client gave up.
    fn accept(&self) -> BoxFuture<'_, std::io::Result<(TcpStream, SocketAddr)>>;
}

impl Accept for TcpListener {
    fn accept(&self) -> BoxFuture<'_, std::io::Result<(TcpStream, SocketAddr)>> {
        Box::pin(TcpListener::accept(self))
    }
}

/// One listener.
pub struct Server<A = TcpListener> {
    /// The bound socket.
    pub socket: A,
    /// The routes.
    pub service: Arc<dyn crate::service::Service>,
    /// Serve TLS with this certificate; cleartext when none.
    pub tls: Option<TlsListener>,
    /// The time limits.
    pub limits: Limits,
}

/// What every connection of a listener shares.
#[derive(Clone)]
struct Shared {
    service: SharedService,
    limits: Limits,
    env: Env,
    drained: watch::Receiver<bool>,
}

/// One connection that is past its handshake.
pub(crate) struct Conn {
    pub(crate) io: Transport,
    pub(crate) peer: SocketAddr,
    pub(crate) no_delay: bool,
    pub(crate) service: SharedService,
    pub(crate) limits: Limits,
    pub(crate) timer: Arc<dyn Timer>,
    pub(crate) log: Logger,
    pub(crate) stats: Arc<Stats>,
    pub(crate) handle: Handle,
    pub(crate) drained: watch::Receiver<bool>,
}

/// An accepted socket.
struct Accepted {
    socket: TcpStream,
    peer: SocketAddr,
    no_delay: bool,
    at: Instant,
}

/// The place of one handshake, free again when it is dropped.
struct Slot {
    _place: OwnedPermit,
    /// Told when the handshake has to make room.
    evicted: oneshot::Receiver<()>,
}

/// The handshakes of a listener, oldest first; a sender whose handshake ended is closed.
struct Handshakes {
    places: Arc<Semaphore>,
    max: usize,
    oldest_first: VecDeque<(Instant, oneshot::Sender<()>)>,
}

impl Handshakes {
    fn new(max: usize) -> Self {
        Self {
            places: Arc::new(Semaphore::new(max)),
            max,
            oldest_first: VecDeque::new(),
        }
    }

    /// A place for one more handshake. When all are taken it waits for one, and once the oldest handshake is older than
    /// [`HANDSHAKE_GRACE`] that one is closed. Safe to drop and call again.
    async fn admit(&mut self, timer: &dyn Timer) -> Option<Slot> {
        loop {
            if self.oldest_first.len() >= self.max {
                self.oldest_first.retain(|(_, evict)| !evict.is_closed());
            }
            // one is closed at a time: while its place is not yet free, the set is one short of full
            let due = self
                .oldest_first
                .front()
                .filter(|_| self.oldest_first.len() >= self.max)
                .and_then(|(since, _)| since.checked_add(HANDSHAKE_GRACE))
                .map(|due| timer.sleep_until(due));
            let grace = async move {
                match due {
                    Some(due) => due.await,
                    None => pending().await,
                }
            };
            match race2(Arc::clone(&self.places).acquire_owned(), grace).await {
                Race2::First(place) => {
                    let (evict, evicted) = oneshot::channel();
                    self.oldest_first.push_back((timer.now(), evict));
                    // the semaphore is never closed
                    return place.ok().map(|place| Slot {
                        _place: place,
                        evicted,
                    });
                }
                Race2::Second(()) => {
                    if let Some((_, oldest)) = self.oldest_first.pop_front() {
                        // one that ended since the look needs no word
                        let _ = oldest.send(());
                    }
                }
            }
        }
    }
}

/// Serve until `shutdown` resolves, then let the requests in flight finish for at most `limits.drain` and close what is
/// left. The certificate files of a TLS listener are looked at again while it runs.
pub async fn serve<A: Accept>(
    server: Server<A>,
    env: Env,
    shutdown: impl Future<Output = ()> + Send,
) {
    // TODO(rattle-route): boxed to get past compiler proof bug, remove
    let run: BoxFuture<'_, ()> = Box::pin(serve_unboxed(server, env, shutdown));
    run.await
}

async fn serve_unboxed<A: Accept>(
    server: Server<A>,
    env: Env,
    shutdown: impl Future<Output = ()> + Send,
) {
    let env = Env {
        log: env.log.at("semaffore_http::listen"),
        ..env
    };
    let Server {
        socket,
        service,
        tls,
        limits,
    } = server;
    let Some(tls) = tls else {
        accept_loop(socket, service, limits, env, None, shutdown).await;
        return;
    };
    let identity = Arc::new(tls.identity);
    let entry = Entry {
        identity: Arc::clone(&identity),
        timeout: tls.handshake_timeout,
        max_pending: tls.max_pending,
    };
    let serving = accept_loop(socket, service, limits, env, Some(entry), shutdown);
    let fresh = identity.keep_fresh(tls.waiter.as_ref(), DEFAULT_INTERVAL);
    match race2(serving, fresh).await {
        Race2::First(()) => {}
        Race2::Second(never) => match never {},
    }
}

/// How an accepted connection of a TLS listener starts.
#[derive(Clone)]
struct Entry {
    identity: Arc<Identity>,
    timeout: Duration,
    max_pending: usize,
}

enum Next {
    Stop,
    Ended,
    Accepted(std::io::Result<(TcpStream, SocketAddr)>),
    Admitted(Option<Slot>),
}

async fn ended(connections: &mut JoinSet<()>) {
    if connections.is_empty() {
        pending::<()>().await;
    }
    connections.join_next().await;
}

async fn accept_loop<A: Accept>(
    socket: A,
    service: SharedService,
    limits: Limits,
    env: Env,
    entry: Option<Entry>,
    shutdown: impl Future<Output = ()> + Send,
) {
    let (drain, drained) = watch::channel(false);
    let shared = Shared {
        service,
        limits,
        env: env.clone(),
        drained,
    };
    let mut connections = JoinSet::new(&env.handle);
    let mut handshakes = entry
        .as_ref()
        .map(|entry| Handshakes::new(entry.max_pending));
    // an accepted connection that waits for the place of its handshake; the ones after it wait in the kernel
    let mut waiting: Option<Accepted> = None;
    let mut shutdown = Box::pin(shutdown);
    loop {
        let timer = env.timer.as_ref();
        let next = if let (Some(handshakes), true) = (handshakes.as_mut(), waiting.is_some()) {
            let admit = handshakes.admit(timer);
            match race3(shutdown.as_mut(), ended(&mut connections), admit).await {
                Race3::First(()) => Next::Stop,
                Race3::Second(()) => Next::Ended,
                Race3::Third(slot) => Next::Admitted(slot),
            }
        } else {
            let accept = socket.accept();
            match race3(shutdown.as_mut(), ended(&mut connections), accept).await {
                Race3::First(()) => Next::Stop,
                Race3::Second(()) => Next::Ended,
                Race3::Third(accepted) => Next::Accepted(accepted),
            }
        };
        match next {
            Next::Stop => break,
            Next::Ended => {}
            Next::Accepted(Ok((socket, peer))) => {
                let accepted = Accepted {
                    no_delay: send_without_delay(&socket, &env.log),
                    socket,
                    // a socket of both families gives an IPv4 peer as `::ffff:a.b.c.d`; Go names it `a.b.c.d`
                    peer: SocketAddr::new(peer.ip().to_canonical(), peer.port()),
                    at: env.timer.now(),
                };
                if entry.is_some() {
                    waiting = Some(accepted);
                } else {
                    let count = env.stats.connection();
                    connections.spawn(plain(shared.clone(), accepted, count));
                }
            }
            Next::Accepted(Err(error)) => {
                // a client that gave up before the accept is not the listener's failure; anything else (no descriptor
                // left) is waited out, unless the stop comes first
                if passing(&error) {
                    continue;
                }
                env.log.warn(
                    "accepting a connection failed",
                    &[("error", Value::display(error))],
                );
                let pause = sr_rt::sleep(env.timer.as_ref(), ACCEPT_PAUSE);
                if matches!(race2(shutdown.as_mut(), pause).await, Race2::First(())) {
                    break;
                }
            }
            Next::Admitted(slot) => {
                if let (Some(accepted), Some(slot), Some(entry)) = (waiting.take(), slot, &entry) {
                    let count = env.stats.connection();
                    connections.spawn(secured(
                        shared.clone(),
                        entry.clone(),
                        accepted,
                        slot,
                        count,
                    ));
                }
            }
        }
    }
    drop(socket);
    drop(waiting);
    let _ = drain.send(true);
    stop(&mut connections, &env, limits.drain).await;
}

async fn stop(connections: &mut JoinSet<()>, env: &Env, drain: Duration) {
    let finished = sr_rt::timeout(env.timer.as_ref(), drain, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    if finished.is_ok() {
        return;
    }
    // the hard stop: what is left is closed
    let aborted = connections.len();
    let cut = env.stats.requests();
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    // an aborted connection aborts its request tasks; their futures are waited for
    env.stats
        .wait_until(|stats| stats.tasks.load(Ordering::Acquire) == 0)
        .await;
    if cut > 0 {
        env.log.error(
            "the server was closed at the hard stop, requests in flight were cut",
            &[
                ("connections", Value::from(aborted)),
                ("in_flight_requests", Value::from(cut)),
            ],
        );
    } else {
        env.log.debug(
            "the server was closed at the hard stop, no request in flight",
            &[("connections", Value::from(aborted))],
        );
    }
}

fn passing(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{ConnectionAborted, ConnectionReset, Interrupted};
    matches!(
        error.kind(),
        ConnectionAborted | ConnectionReset | Interrupted
    )
}

/// Set `TCP_NODELAY`, as Go does on every TCP connection; what the socket then reports is returned.
fn send_without_delay(socket: &TcpStream, log: &Logger) -> bool {
    if let Err(error) = socket.set_nodelay(true) {
        log.debug(
            "setting TCP_NODELAY failed",
            &[("error", Value::display(error))],
        );
    }
    socket.nodelay().unwrap_or(false)
}

impl Shared {
    fn conn(self, io: Transport, accepted: (SocketAddr, bool)) -> Conn {
        Conn {
            io,
            peer: accepted.0,
            no_delay: accepted.1,
            service: self.service,
            limits: self.limits,
            timer: self.env.timer,
            log: self.env.log,
            stats: self.env.stats,
            handle: self.env.handle,
            drained: self.drained,
        }
    }
}

async fn plain(shared: Shared, accepted: Accepted, _count: Counted) {
    let conn = shared.conn(
        Transport::Plain(accepted.socket),
        (accepted.peer, accepted.no_delay),
    );
    if !conn.limits.h2c {
        conn.serve_h1(Vec::new(), accepted.at).await;
        return;
    }
    match conn.choose(accepted.at).await {
        Some((true, seen)) => conn.serve_h2(seen, accepted.at).await,
        Some((false, seen)) => conn.serve_h1(seen, accepted.at).await,
        None => conn.io.close().await,
    }
}

impl Conn {
    /// Whether a cleartext connection starts with the HTTP/2 preface, and what was read to tell. None when it left, did
    /// not tell within the header time, or the listener stops.
    async fn choose(&self, accepted: Instant) -> Option<(bool, Vec<u8>)> {
        let due = accepted
            .checked_add(self.limits.read_header)
            .unwrap_or(accepted);
        let mut drained = self.drained.clone();
        let mut seen = Vec::new();
        let mut room = [0_u8; PREFACE_TELLS];
        while seen.len() < PREFACE_TELLS {
            let left = room.get_mut(seen.len()..)?;
            let stopped = async {
                if drained.wait_true().await.is_err() {
                    pending::<()>().await;
                }
            };
            let read = race3(stopped, self.io.read(left), self.timer.sleep_until(due)).await;
            let Race3::Second(Ok(length @ 1..)) = read else {
                return None;
            };
            seen.extend_from_slice(left.get(..length)?);
            if !PREFACE.starts_with(&seen) {
                return Some((false, seen));
            }
        }
        Some((true, seen))
    }
}

/// The first bytes of the socket, as many as it takes to tell whether they start an HTTP request.
async fn sniff(socket: &TcpStream) -> std::io::Result<Vec<u8>> {
    const PREFIXES: [&[u8]; 5] = [b"GET /", b"HEAD ", b"POST ", b"PUT /", b"OPTIO"];
    let mut seen = [0_u8; 5];
    let mut count = 0_usize;
    while let Some(room) = seen.get_mut(count..).filter(|room| !room.is_empty()) {
        let read = socket.read(room).await?;
        count = count.saturating_add(read);
        let head = seen.get(..count).unwrap_or_default();
        if read == 0 || !PREFIXES.iter().any(|known| known.starts_with(head)) {
            break;
        }
    }
    Ok(seen.get(..count).unwrap_or_default().to_vec())
}

async fn handshake(entry: &Entry, socket: TcpStream) -> Option<Transport> {
    let seen = sniff(&socket).await.ok()?;
    if looks_like_plain_http(&seen) {
        // the client may be gone already: the handshake has failed either way
        let _ = socket.write_all(PLAIN_HTTP_ANSWER).await;
        let _ = socket.shutdown();
        return None;
    }
    let session = entry.identity.current().session().ok()?;
    let secured = Secured::new(socket, session, seen);
    secured.handshake().await.ok()?;
    Some(Transport::Tls(Box::new(secured)))
}

async fn secured(shared: Shared, entry: Entry, accepted: Accepted, slot: Slot, _count: Counted) {
    let Slot { _place, evicted } = slot;
    let timer = Arc::clone(&shared.env.timer);
    let finished = sr_rt::timeout(
        timer.as_ref(),
        entry.timeout,
        handshake(&entry, accepted.socket),
    );
    // the listener that stops drops the senders, which is no eviction
    let evicted = async {
        if evicted.await.is_err() {
            pending::<()>().await;
        }
    };
    let outcome = match race2(evicted, finished).await {
        Race2::First(()) => None,
        Race2::Second(outcome) => outcome.ok().flatten(),
    };
    drop(_place);
    let Some(io) = outcome else {
        // nothing of the peer: not its address, not its bytes
        shared
            .env
            .log
            .debug("a tls handshake did not complete", &[]);
        shared.env.stats.failed();
        return;
    };
    let started = shared.env.timer.now();
    let conn = shared.conn(io, (accepted.peer, accepted.no_delay));
    if conn.io.is_h2() {
        conn.serve_h2(Vec::new(), started).await;
    } else {
        conn.serve_h1(Vec::new(), started).await;
    }
}
