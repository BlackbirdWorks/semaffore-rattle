//! One connection: a writer task and a reader task over a FIFO of requests in flight.
//!
//! What a deadline and silence do to it behaves as valkey-go v1.0.80, Apache-2.0 (`pipe.go`).

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sr_resp::{Decoder, Limits, ServerError, Value};
use sr_rt::net::{lookup_host, TcpStream};
use sr_rt::{mpsc, oneshot, watch, Handle, JoinHandle, Notify, Race2};
use sr_rt::{OwnedPermit, Semaphore, Timer};
use sr_tls::{ClientTls, RustlsClient};

use super::transport::Transport;
use super::{ClientError, Pipeline};

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(1);
/// valkey-go's `ConnWriteTimeout` when none is set.
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// valkey-go's `DefaultTCPKeepAlive`, which is also the gap of its `PING`.
const DEFAULT_KEEPALIVE: Duration = Duration::from_secs(1);
/// Most requests queued, and most written and not answered.
const IN_FLIGHT: usize = 1024;
const LIB_NAME: &str = "semaffore-rattle";

/// The login of a connection.
#[derive(Clone)]
pub struct Credentials {
    username: Option<String>,
    password: String,
}

impl Credentials {
    /// A password, for a user or for the default one.
    #[must_use]
    pub const fn new(username: Option<String>, password: String) -> Self {
        Self { username, password }
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credentials")
    }
}

/// What a connection is made from.
#[derive(Clone)]
pub struct Settings {
    /// The host name or address; also the name a certificate is checked against.
    pub host: String,
    /// The port.
    pub port: u16,
    /// Set when TLS is on.
    pub tls: Option<Arc<RustlsClient>>,
    /// The login, none without a password.
    pub credentials: Option<Credentials>,
    /// The database of a standalone server.
    pub db: i64,
    /// A connection to a replica of a cluster, which says `READONLY`.
    pub replica: bool,
    /// The bound of the dial and the handshake.
    pub connect_timeout: Duration,
    /// The bound of one call; a later reply is read and discarded.
    pub io_timeout: Duration,
    /// How long a keepalive `PING` waits for its reply before the connection is given up.
    pub write_timeout: Duration,
    /// How long nothing is received before a `PING` is sent.
    pub keepalive: Duration,
}

impl Settings {
    /// A plain connection with no login, five seconds to connect and one second for a reply.
    #[must_use]
    pub const fn new(host: String, port: u16) -> Self {
        Self {
            host,
            port,
            tls: None,
            credentials: None,
            db: 0,
            replica: false,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            io_timeout: DEFAULT_IO_TIMEOUT,
            write_timeout: DEFAULT_WRITE_TIMEOUT,
            keepalive: DEFAULT_KEEPALIVE,
        }
    }
}

type Answer = Result<Vec<Value>, ClientError>;

/// A request on its way to the writer.
struct Job {
    bytes: Vec<u8>,
    replies: usize,
    answer: oneshot::Sender<Answer>,
}

/// A request that was written and waits for its replies.
struct Pending {
    want: usize,
    got: Vec<Value>,
    answer: oneshot::Sender<Answer>,
    _slot: OwnedPermit,
}

#[derive(Default)]
struct InFlight {
    pending: VecDeque<Pending>,
    failed: Option<ClientError>,
}

struct Shared {
    transport: Transport,
    in_flight: Mutex<InFlight>,
    /// Set once, when the connection has failed.
    broken: watch::Sender<bool>,
    /// The TLS session owes bytes that only the writer may send.
    owes: Notify,
    /// Calls that have begun and have not ended.
    calls: AtomicUsize,
    /// Set for good once two calls have been under way together: from then on a deadline fails only its caller.
    pipelined: AtomicBool,
    /// Reads from the socket, so that the keepalive knows whether the server has said anything.
    received: AtomicU64,
}

/// One call. Given up while the connection has only ever served one call at a time, it takes the connection with it,
/// as valkey-go's synchronous path does: nothing else reads the socket there, so the deadline is the socket's.
struct Call<'a> {
    shared: &'a Shared,
    alone: bool,
    answered: bool,
}

impl<'a> Call<'a> {
    fn begin(shared: &'a Shared) -> Self {
        let before = shared.calls.fetch_add(1, Ordering::AcqRel);
        if before > 0 {
            shared.pipelined.store(true, Ordering::Release);
        }
        Self {
            shared,
            alone: before == 0 && !shared.pipelined.load(Ordering::Acquire),
            answered: false,
        }
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        self.shared.calls.fetch_sub(1, Ordering::AcqRel);
        if self.alone && !self.answered {
            self.shared.fail(&ClientError::Timeout);
        }
    }
}

impl Shared {
    fn in_flight(&self) -> MutexGuard<'_, InFlight> {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The one end of a connection: the first reason stays, every request in flight gets it.
    fn fail(&self, error: &ClientError) {
        let waiting = {
            let mut in_flight = self.in_flight();
            if in_flight.failed.is_none() {
                in_flight.failed = Some(error.clone());
            }
            std::mem::take(&mut in_flight.pending)
        };
        // before any caller learns of the loss: one that asks again at once must wait for the next connection
        self.broken.send_replace(true);
        for pending in waiting {
            // a caller that gave up no longer listens
            drop(pending.answer.send(Err(error.clone())));
        }
        self.transport.shutdown();
    }

    fn failure(&self) -> ClientError {
        self.in_flight()
            .failed
            .clone()
            .unwrap_or(ClientError::Connection("closed"))
    }

    async fn broken(&self) {
        let mut broken = self.broken.subscribe();
        while !*self.broken.borrow() {
            if broken.changed().await.is_err() {
                return;
            }
        }
    }
}

/// One connection to one server. Dropping it ends both of its tasks.
pub struct Connection {
    shared: Arc<Shared>,
    queue: mpsc::Sender<Job>,
    timer: Arc<dyn Timer>,
    io_timeout: Duration,
    write_timeout: Duration,
    keepalive: Duration,
    writer: JoinHandle<()>,
    reader: JoinHandle<()>,
}

impl Connection {
    /// Dials, logs in and starts the two tasks, within the connect timeout.
    ///
    /// # Errors
    /// [`ClientError`]: no connection, no answer in time, or the refusal of the login or of a handshake command.
    pub async fn connect(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        settings: &Settings,
    ) -> Result<Self, ClientError> {
        let (transport, decoder) = sr_rt::timeout(
            &*timer,
            settings.connect_timeout,
            establish(handle, settings),
        )
        .await
        .map_err(|_| ClientError::Timeout)??;
        let shared = Arc::new(Shared {
            transport,
            in_flight: Mutex::new(InFlight::default()),
            broken: watch::channel(false).0,
            owes: Notify::new(),
            calls: AtomicUsize::new(0),
            pipelined: AtomicBool::new(false),
            received: AtomicU64::new(0),
        });
        let (queue, jobs) = mpsc::channel(IN_FLIGHT);
        let writer = handle.spawn(write(Arc::clone(&shared), jobs));
        let reader = handle.spawn(read(Arc::clone(&shared), decoder));
        Ok(Self {
            shared,
            queue,
            timer,
            io_timeout: settings.io_timeout,
            write_timeout: settings.write_timeout,
            keepalive: settings.keepalive,
            writer,
            reader,
        })
    }

    /// One round trip within the I/O timeout. The error reply of one command of a plain pipeline, and of one command of
    /// an applied transaction, stays in the answer. A transaction is written whole and never sent again.
    ///
    /// A call that is given up, by the timeout or by its caller, ends the connection while no two calls have ever been
    /// under way together; afterwards its replies are read and discarded and the connection stays.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn send(&self, pipeline: &Pipeline) -> Result<Vec<Value>, ClientError> {
        self.send_within(pipeline, self.io_timeout).await
    }

    async fn send_within(&self, pipeline: &Pipeline, limit: Duration) -> Answer {
        let (bytes, replies) = pipeline.encode()?;
        if replies == 0 {
            return Ok(Vec::new());
        }
        if *self.shared.broken.borrow() {
            return Err(self.shared.failure());
        }
        let (answer, answered) = oneshot::channel();
        let job = Job {
            bytes,
            replies,
            answer,
        };
        let mut call = Call::begin(&self.shared);
        let exchange = async {
            if self.queue.send(job).await.is_err() {
                return Err(self.shared.failure());
            }
            // a sender dropped with no answer: the request was still queued when the connection failed
            answered
                .await
                .unwrap_or_else(|_| Err(self.shared.failure()))
        };
        let outcome = sr_rt::timeout(&*self.timer, limit, exchange).await;
        call.answered = outcome.is_ok();
        // before the caller learns of it
        drop(call);
        let replies = outcome.map_err(|_| ClientError::Timeout)??;
        pipeline.answer(replies)
    }

    /// Asks `PING` when a whole keepalive gap has passed with nothing received, and gives the connection up when the
    /// reply does not come within the write timeout. Never ends; drop it once the connection is broken.
    pub(super) async fn keep_alive(&self) {
        let mut ping = Pipeline::new();
        ping.cmd("PING");
        let mut seen = self.shared.received.load(Ordering::Acquire);
        loop {
            sr_rt::sleep(&*self.timer, self.keepalive).await;
            let now = self.shared.received.load(Ordering::Acquire);
            // a call alone on the connection has its own deadline, which ends it
            let alone = !self.shared.pipelined.load(Ordering::Acquire)
                && self.shared.calls.load(Ordering::Acquire) > 0;
            if now == seen && !alone {
                let answer = self.send_within(&ping, self.write_timeout).await;
                if answer == Err(ClientError::Timeout) {
                    self.shared.fail(&ClientError::Timeout);
                }
            }
            seen = self.shared.received.load(Ordering::Acquire);
        }
    }

    /// Ends the connection, so that its owner dials a new one.
    pub(super) fn abandon(&self) {
        self.shared.fail(&ClientError::Connection("replaced"));
    }

    /// Is the connection lost?
    #[must_use]
    pub fn is_broken(&self) -> bool {
        *self.shared.broken.borrow()
    }

    /// Ends when the connection has failed.
    pub async fn broken(&self) {
        self.shared.broken().await;
    }

    /// Ends both tasks and waits for them.
    pub async fn close(self) {
        self.shared.fail(&ClientError::Connection("closed"));
        self.writer.abort();
        self.reader.abort();
        // aborted tasks answer with a join error, which says nothing new
        let _ = self.writer.await;
        let _ = self.reader.await;
    }
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Connection")
    }
}

async fn resolve(handle: &Handle, host: &str, port: u16) -> Result<Vec<SocketAddr>, ClientError> {
    lookup_host(handle, host, port)
        .await
        .map_err(|_| ClientError::Connection("the name does not resolve"))
}

/// The socket, TLS and the login, in the order GLIDE sends them.
async fn establish(
    handle: &Handle,
    settings: &Settings,
) -> Result<(Transport, Decoder), ClientError> {
    let mut stream = Err(ClientError::Connection("the name has no address"));
    for address in resolve(handle, &settings.host, settings.port).await? {
        stream = TcpStream::connect(handle, address)
            .await
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::ConnectionRefused => ClientError::Connection("refused"),
                _ => ClientError::Connection("connect failed"),
            });
        if stream.is_ok() {
            break;
        }
    }
    let stream = stream?;
    // without it a small request waits for the reply of the one before
    stream
        .set_nodelay(true)
        .map_err(|_| ClientError::Connection("connect failed"))?;
    let session = match &settings.tls {
        Some(tls) => Some(
            tls.session(&settings.host)
                .map_err(|_| ClientError::Connection("TLS failed"))?,
        ),
        None => None,
    };
    let transport = Transport::new(stream, session);
    let mut decoder = Decoder::new(Limits::default());
    transport.handshake(&mut decoder).await?;
    login(&transport, &mut decoder, settings).await?;
    Ok((transport, decoder))
}

/// One handshake command and its reply.
async fn ask(
    transport: &Transport,
    decoder: &mut Decoder,
    words: &[&str],
) -> Result<Result<Value, ServerError>, ClientError> {
    let mut bytes = Vec::new();
    sr_resp::encode_command(&mut bytes, words).map_err(|_| ClientError::Request)?;
    transport.send(&bytes).await?;
    let mut buffer = vec![0_u8; 4096];
    loop {
        match decoder
            .next_value()
            .map_err(|error| ClientError::Malformed(Some(error)))?
        {
            Some(Value::Push(_)) => {}
            Some(Value::Error(text)) => return Ok(Err(ServerError::parse(&text))),
            Some(value) => return Ok(Ok(value)),
            None => {
                let length = transport.receive(&mut buffer).await?;
                transport.open(buffer.get(..length).unwrap_or_default(), decoder)?;
            }
        }
    }
}

async fn login(
    transport: &Transport,
    decoder: &mut Decoder,
    settings: &Settings,
) -> Result<(), ClientError> {
    let login = settings.credentials.as_ref();
    let mut hello = vec!["HELLO", "3"];
    if let Some(login) = login {
        let user = login.username.as_deref().unwrap_or("default");
        hello.extend(["AUTH", user, &login.password]);
    }
    if let Err(error) = ask(transport, decoder, &hello).await? {
        // a server older than `HELLO` speaks RESP2, which the decoder reads as well
        if !error.message().contains("unknown command") {
            return Err(ClientError::Server(error));
        }
        if let Some(login) = login {
            let mut auth = vec!["AUTH"];
            auth.extend(login.username.as_deref());
            auth.push(&login.password);
            ask(transport, decoder, &auth)
                .await?
                .map_err(ClientError::Server)?;
        }
    }
    // the name is for the server's client list only: a refusal is no failure
    drop(
        ask(
            transport,
            decoder,
            &["CLIENT", "SETINFO", "LIB-NAME", LIB_NAME],
        )
        .await?,
    );
    if settings.db != 0 {
        let db = settings.db.to_string();
        ask(transport, decoder, &["SELECT", &db])
            .await?
            .map_err(ClientError::Server)?;
    }
    if settings.replica {
        ask(transport, decoder, &["READONLY"])
            .await?
            .map_err(ClientError::Server)?;
    }
    Ok(())
}

/// The writer task: the only one that writes to the socket once the handshake is over. It ends when the connection
/// fails or the queue closes.
async fn write(shared: Arc<Shared>, mut jobs: mpsc::Receiver<Job>) {
    let slots = Arc::new(Semaphore::new(IN_FLIGHT));
    let work = async {
        loop {
            let job = match sr_rt::race2(jobs.recv(), shared.owes.notified()).await {
                Race2::First(Some(job)) => job,
                Race2::First(None) => return ClientError::Connection("closed"),
                Race2::Second(()) => match shared.transport.send(&[]).await {
                    Ok(()) => continue,
                    Err(error) => return error,
                },
            };
            let Ok(slot) = Arc::clone(&slots).acquire_owned().await else {
                return ClientError::Connection("closed");
            };
            {
                let mut in_flight = shared.in_flight();
                if let Some(error) = &in_flight.failed {
                    drop(job.answer.send(Err(error.clone())));
                    return error.clone();
                }
                // listed before it is written, so that a reply never comes before its request is known
                in_flight.pending.push_back(Pending {
                    want: job.replies,
                    got: Vec::new(),
                    answer: job.answer,
                    _slot: slot,
                });
            }
            if let Err(error) = shared.transport.send(&job.bytes).await {
                return error;
            }
        }
    };
    if let Race2::First(error) = sr_rt::race2(work, shared.broken()).await {
        shared.fail(&error);
    }
}

/// Gives the replies that are complete to their requests.
fn deliver(shared: &Shared, decoder: &mut Decoder) -> Result<(), ClientError> {
    loop {
        let value = match decoder.next_value() {
            Ok(Some(Value::Push(_))) => continue,
            Ok(Some(value)) => value,
            Ok(None) => return Ok(()),
            Err(error) => return Err(ClientError::Malformed(Some(error))),
        };
        let done = {
            let mut in_flight = shared.in_flight();
            let Some(head) = in_flight.pending.front_mut() else {
                return Err(ClientError::Malformed(None));
            };
            head.got.push(value);
            if head.got.len() < head.want {
                None
            } else {
                in_flight.pending.pop_front()
            }
        };
        if let Some(done) = done {
            // a caller that gave up no longer listens: its replies end here
            drop(done.answer.send(Ok(done.got)));
        }
    }
}

/// The reader task. It reads also while nothing is in flight, so that a close is seen at once. A reply that is late
/// fails nothing here: what its caller's deadline does is [`Connection::send`]'s.
async fn read(shared: Arc<Shared>, mut decoder: Decoder) {
    let mut buffer = vec![0_u8; 16 * 1024];
    let error = loop {
        let length = match shared.transport.receive(&mut buffer).await {
            Ok(length) => length,
            Err(error) => break error,
        };
        shared.received.fetch_add(1, Ordering::Release);
        let wire = buffer.get(..length).unwrap_or_default();
        match shared.transport.open(wire, &mut decoder) {
            Ok(true) => shared.owes.notify_one(),
            Ok(false) => {}
            Err(error) => break error,
        }
        if let Err(error) = deliver(&shared, &mut decoder) {
            break error;
        }
    };
    shared.fail(&error);
}
