//! A scripted server on the runtime under test, and the harness that checks for leaks after each test.
#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sr_http1::{Event, Limits, RequestParser};
use sr_httpclient::{
    Config, HttpClient, HttpError, HttpRequest, HttpResponse, HttpSend, Method, TlsStream, Url,
};
use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{Handle, JoinHandle, JoinSet, ManualTimer, Runtime, Timer};
use sr_tls::{
    ClientSettings, Protocol, Rustls, RustlsClient, RustlsServer, ServerSettings, ServerTls,
    TlsBackend, Version,
};

/// How long a test waits for something that must happen before it gives up.
const CEILING: Duration = Duration::from_secs(60);

/// What the server does with a request.
pub enum Reply {
    /// Sends the bytes and reads the next request.
    Send(Vec<u8>),
    /// Sends the bytes and closes.
    SendThenClose(Vec<u8>),
    /// Never answers, and waits for the client to close.
    Hang(Vec<u8>),
}

/// A request as the server read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    /// The number of its connection, from 0.
    pub connection: usize,
    pub method: String,
    pub target: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(known, _)| known.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// Gets the request and its number on its connection, from 0.
pub type Script = Arc<dyn Fn(&Seen, usize) -> Reply + Send + Sync>;

pub fn answer(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

pub fn always(bytes: Vec<u8>) -> Script {
    Arc::new(move |_, _| Reply::Send(bytes.clone()))
}

#[derive(Default)]
pub struct Counts {
    pub accepted: AtomicUsize,
    pub closed: AtomicUsize,
    pub requests: AtomicUsize,
    pub seen: Mutex<Vec<Seen>>,
}

enum Io {
    Plain(TcpStream),
    Tls(Box<TlsStream<<RustlsServer as ServerTls>::Session>>),
}

impl Io {
    async fn read(&mut self, out: &mut [u8]) -> usize {
        match self {
            Self::Plain(tcp) => tcp.read(out).await.unwrap_or(0),
            Self::Tls(tls) => tls.read(out).await.unwrap_or(0),
        }
    }

    async fn write(&mut self, bytes: &[u8]) -> bool {
        match self {
            Self::Plain(tcp) => tcp.write_all(bytes).await.is_ok(),
            Self::Tls(tls) => tls.write_all(bytes).await.is_ok(),
        }
    }

    async fn close(&mut self) {
        if let Self::Tls(tls) = self {
            let _ = tls.close().await;
        }
    }
}

enum Step {
    Complete,
    Again,
    Starved,
    NotARequest,
}

// apart from `serve`: Rattle can't send a future that holds what the parser hands out across an `await`
fn step(
    parser: &mut RequestParser,
    unread: &mut Vec<u8>,
    seen: &mut Option<Seen>,
    connection: usize,
) -> Step {
    let Ok((used, event)) = parser.feed(unread) else {
        return Step::NotARequest;
    };
    let step = match event {
        Some(Event::Head(head)) => {
            *seen = Some(Seen {
                connection,
                method: head.method().to_owned(),
                target: head.target().to_owned(),
                headers: head
                    .headers()
                    .iter()
                    .map(|(name, value)| {
                        (name.to_owned(), String::from_utf8_lossy(value).into_owned())
                    })
                    .collect(),
                body: Vec::new(),
            });
            Step::Again
        }
        Some(Event::Data(data)) => {
            seen.as_mut().expect("head").body.extend_from_slice(data);
            Step::Again
        }
        Some(Event::End(_)) => Step::Complete,
        None => Step::Starved,
    };
    unread.drain(..used);
    step
}

async fn serve(
    mut io: Io,
    connection: usize,
    script: Script,
    counts: Arc<Counts>,
    arrived: Sender<()>,
) {
    let mut chunk = vec![0; 4096];
    let mut unread: Vec<u8> = Vec::new();
    'connection: for nth in 0.. {
        let mut parser = RequestParser::new(Limits::new(1 << 16, 1 << 24));
        let mut seen: Option<Seen> = None;
        loop {
            match step(&mut parser, &mut unread, &mut seen, connection) {
                Step::Complete => break,
                Step::Again => {}
                Step::Starved => {
                    let length = io.read(&mut chunk).await;
                    if length == 0 {
                        break 'connection;
                    }
                    unread.extend_from_slice(&chunk[..length]);
                }
                Step::NotARequest => {
                    // a TLS hello sent to a plain server is no request: wait for the client to give up
                    while io.read(&mut chunk).await > 0 {}
                    break 'connection;
                }
            }
        }
        let seen = seen.expect("a request");
        counts.requests.fetch_add(1, Ordering::SeqCst);
        counts.seen.lock().expect("seen").push(seen.clone());
        let _ = arrived.send(());
        match script(&seen, nth) {
            Reply::Send(bytes) => {
                if !io.write(&bytes).await {
                    break;
                }
            }
            Reply::SendThenClose(bytes) => {
                io.write(&bytes).await;
                io.close().await;
                break;
            }
            Reply::Hang(bytes) => {
                io.write(&bytes).await;
                while io.read(&mut chunk).await > 0 {}
                break;
            }
        }
    }
    drop(io);
    counts.closed.fetch_add(1, Ordering::SeqCst);
}

pub struct Server {
    pub port: u16,
    pub counts: Arc<Counts>,
    arrived: Receiver<()>,
    accept: JoinHandle<()>,
}

impl Server {
    pub fn url(&self, path: &str) -> Url {
        Url::parse(&format!("http://127.0.0.1:{}{path}", self.port)).expect("url")
    }

    pub fn tls_url(&self, path: &str) -> Url {
        Url::parse(&format!("https://127.0.0.1:{}{path}", self.port)).expect("url")
    }

    pub fn wait_for_request(&self) {
        self.arrived.recv_timeout(CEILING).expect("a request");
    }

    pub fn accepted(&self) -> usize {
        self.counts.accepted.load(Ordering::SeqCst)
    }

    pub fn requests(&self) -> usize {
        self.counts.requests.load(Ordering::SeqCst)
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.counts.seen.lock().expect("seen").clone()
    }

    /// Waits until `count` connections have been closed.
    pub fn wait_for_closed(&self, count: usize) {
        until("connections to close", || {
            self.counts.closed.load(Ordering::SeqCst) >= count
        });
    }
}

/// A bounded wait for a real condition.
pub fn until(what: &str, mut condition: impl FnMut() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < CEILING, "waited too long for {what}");
        std::thread::yield_now();
    }
}

pub struct Certs {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

pub fn certs(names: &str) -> Certs {
    let made = sr_tls_ffi::test_certs_new(names, 1_000_000_000, 4_000_000_000);
    let text = |fill: &dyn Fn(&mut [u8]) -> usize| {
        let mut out = vec![0; 8192];
        let length = fill(&mut out);
        out.truncate(length);
        out
    };
    Certs {
        ca: text(&|out| sr_tls_ffi::test_certs_ca_pem(&made, out)),
        cert: text(&|out| sr_tls_ffi::test_certs_cert_pem(&made, out)),
        key: text(&|out| sr_tls_ffi::test_certs_key_pem(&made, out)),
    }
}

pub fn client_tls(ca: &[u8]) -> RustlsClient {
    Rustls
        .client(&ClientSettings::new(
            false,
            ca,
            &[Protocol::Http11],
            Version::Tls13,
        ))
        .expect("client tls")
}

pub struct Harness {
    pub rt: Runtime,
    pub timer: Arc<ManualTimer>,
}

impl Harness {
    pub fn new() -> Self {
        Self {
            rt: Runtime::new(4).expect("runtime"),
            timer: Arc::new(ManualTimer::new()),
        }
    }

    pub fn handle(&self) -> Handle {
        self.rt.handle()
    }

    pub fn client(&self, config: Config) -> Arc<HttpClient> {
        self.tls_client(None, config)
    }

    pub fn tls_client(&self, tls: Option<RustlsClient>, config: Config) -> Arc<HttpClient> {
        Arc::new(HttpClient::new(
            self.handle(),
            self.timer.clone(),
            tls,
            config,
        ))
    }

    pub fn server(&self, script: Script) -> Server {
        self.serve(script, None)
    }

    pub fn tls_server(&self, certs: &Certs, script: Script) -> Server {
        let tls = Rustls
            .server(
                &certs.cert,
                &certs.key,
                &ServerSettings::new(&[Protocol::Http11], Version::Tls12),
            )
            .expect("server tls");
        self.serve(script, Some(Arc::new(tls)))
    }

    fn serve(&self, script: Script, tls: Option<Arc<RustlsServer>>) -> Server {
        let handle = self.handle();
        let listener = TcpListener::bind(&handle, "127.0.0.1:0".parse().expect("address"), 1024)
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        let counts = Arc::new(Counts::default());
        let (sender, arrived) = channel();
        let shared = counts.clone();
        let accept = handle.clone().spawn(async move {
            let mut connections = JoinSet::new(&handle);
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                let number = shared.accepted.fetch_add(1, Ordering::SeqCst);
                let (script, counts, sender) = (script.clone(), shared.clone(), sender.clone());
                let tls = tls.clone();
                connections.spawn(async move {
                    let io = match tls {
                        None => Io::Plain(tcp),
                        Some(tls) => {
                            let session = tls.session().expect("session");
                            match TlsStream::handshake(tcp, session).await {
                                Ok(stream) => Io::Tls(Box::new(stream)),
                                Err(_) => {
                                    counts.closed.fetch_add(1, Ordering::SeqCst);
                                    return;
                                }
                            }
                        }
                    };
                    serve(io, number, script, counts, sender).await;
                });
            }
        });
        Server {
            port,
            counts,
            arrived,
            accept,
        }
    }

    pub fn deadline(&self) -> Instant {
        self.timer.now() + Duration::from_secs(30)
    }

    pub fn send(
        &self,
        client: &HttpClient,
        request: HttpRequest,
    ) -> Result<HttpResponse, HttpError> {
        self.rt.block_on(client.send(request, self.deadline()))
    }

    pub fn get(&self, client: &HttpClient, url: Url) -> Result<HttpResponse, HttpError> {
        self.send(client, HttpRequest::new(Method::Get, url, 1 << 20))
    }

    pub fn spawn_get(
        &self,
        client: &Arc<HttpClient>,
        url: Url,
    ) -> JoinHandle<Result<HttpResponse, HttpError>> {
        let client = client.clone();
        let deadline = self.deadline();
        self.rt.spawn(async move {
            client
                .send(HttpRequest::new(Method::Get, url, 1 << 20), deadline)
                .await
        })
    }

    /// Nothing is left: no task, no socket, no connection.
    pub fn finish(self, client: Arc<HttpClient>, servers: Vec<Server>) {
        let handle = self.handle();
        let client = Arc::into_inner(client).expect("the only owner of the client");
        assert_eq!(client.open_connections(), client.idle_connections());
        drop(client);
        for server in servers {
            server.accept.abort();
            let _ = self.rt.block_on(server.accept);
        }
        until("tasks to end", || handle.alive_tasks() == 0);
        until("sockets to close", || handle.registered_fds() == 0);
    }
}
