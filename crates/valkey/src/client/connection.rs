//! One connection: a writer task and a reader task over a FIFO of requests in flight.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sr_resp::{Decoder, Limits, ServerError, Value};
use sr_rt::net::{lookup_host, TcpStream};
use sr_rt::{mpsc, oneshot, watch, BoxFuture, Handle, JoinHandle, Notify, Race2, Race3};
use sr_rt::{OwnedPermit, Semaphore, Timer};
use sr_tls::{ClientTls, RustlsClient};

use super::transport::Transport;
use super::{ClientError, Pipeline};

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(1);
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
    /// The bound of one call, and of a reply that is awaited.
    pub io_timeout: Duration,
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
    /// A request entered an empty queue of the reader.
    written: Notify,
    /// The TLS session owes bytes that only the writer may send.
    owes: Notify,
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
        for pending in waiting {
            // a caller that gave up no longer listens
            drop(pending.answer.send(Err(error.clone())));
        }
        self.transport.shutdown();
        self.broken.send_replace(true);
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
            written: Notify::new(),
            owes: Notify::new(),
        });
        let (queue, jobs) = mpsc::channel(IN_FLIGHT);
        let writer = handle.spawn(write(Arc::clone(&shared), jobs));
        let reader = handle.spawn(read(
            Arc::clone(&shared),
            decoder,
            Arc::clone(&timer),
            settings.io_timeout,
        ));
        Ok(Self {
            shared,
            queue,
            timer,
            io_timeout: settings.io_timeout,
            writer,
            reader,
        })
    }

    /// One round trip within the I/O timeout. The error reply of one command of a plain pipeline, and of one command of
    /// an applied transaction, stays in the answer. A transaction is written whole and never sent again. A call that is
    /// given up leaves its replies to be read and discarded.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn send(&self, pipeline: &Pipeline) -> Result<Vec<Value>, ClientError> {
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
        let exchange = async {
            if self.queue.send(job).await.is_err() {
                return Err(self.shared.failure());
            }
            // a sender dropped with no answer: the request was still queued when the connection failed
            answered
                .await
                .unwrap_or_else(|_| Err(self.shared.failure()))
        };
        let replies = sr_rt::timeout(&*self.timer, self.io_timeout, exchange)
            .await
            .map_err(|_| ClientError::Timeout)??;
        pipeline.answer(replies)
    }

    /// Has the connection failed?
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
            shared.written.notify_one();
            if let Err(error) = shared.transport.send(&job.bytes).await {
                return error;
            }
        }
    };
    if let Race2::First(error) = sr_rt::race2(work, shared.broken()).await {
        shared.fail(&error);
    }
}

/// Gives the replies that are complete to their requests. True when one request was completed.
fn deliver(shared: &Shared, decoder: &mut Decoder) -> Result<bool, ClientError> {
    let mut completed = false;
    loop {
        let value = match decoder.next_value() {
            Ok(Some(Value::Push(_))) => continue,
            Ok(Some(value)) => value,
            Ok(None) => return Ok(completed),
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
            completed = true;
            // a caller that gave up no longer listens: its replies end here
            drop(done.answer.send(Ok(done.got)));
        }
    }
}

/// The reader task. It reads also while nothing is in flight, so that a close is seen at once, and fails the connection
/// when the oldest request has waited for the I/O timeout.
async fn read(
    shared: Arc<Shared>,
    mut decoder: Decoder,
    timer: Arc<dyn Timer>,
    io_timeout: Duration,
) {
    let mut buffer = vec![0_u8; 16 * 1024];
    let mut stall: Option<BoxFuture<()>> = None;
    let error = loop {
        if shared.in_flight().pending.is_empty() {
            stall = None;
        } else if stall.is_none() {
            stall = Some(sr_rt::sleep(&*timer, io_timeout));
        }
        let stalled = async {
            match stall.as_mut() {
                Some(sleep) => sleep.await,
                None => std::future::pending().await,
            }
        };
        let event = sr_rt::race3(
            shared.transport.receive(&mut buffer),
            shared.written.notified(),
            stalled,
        )
        .await;
        match event {
            Race3::First(Err(error)) => break error,
            Race3::First(Ok(length)) => {
                let wire = buffer.get(..length).unwrap_or_default();
                match shared.transport.open(wire, &mut decoder) {
                    Ok(true) => shared.owes.notify_one(),
                    Ok(false) => {}
                    Err(error) => break error,
                }
                match deliver(&shared, &mut decoder) {
                    // the next request in line has its own time
                    Ok(true) => stall = None,
                    Ok(false) => {}
                    Err(error) => break error,
                }
            }
            Race3::Second(()) => {}
            Race3::Third(()) => break ClientError::Timeout,
        }
    };
    shared.fail(&error);
}
