//! A listener on a manual clock, a service with one route per behaviour and a blocking client.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use sr_core::source::BoxFuture;
use sr_http::listen::{serve, Env, Limits, Server, Stats, TlsListener};
use sr_http::service::{Request, Response, Service};
use sr_log::Capture;
use sr_rt::net::TcpListener;
use sr_rt::{oneshot, ManualTimer, Runtime, ThreadTimer};

/// The size of the answer to `/big`: more than the socket buffers hold.
pub const BIG: usize = 32 * 1024 * 1024;

pub const WORDS: &[u8] = b"a body of forty bytes, sent bit by bit.";

struct Routes;

impl Service for Routes {
    fn call<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Response> {
        Box::pin(async move {
            let mut answer = Response {
                status: 200,
                ..Response::default()
            };
            match request.head.target.as_str() {
                "/echo" => loop {
                    match request.body.chunk().await {
                        Ok(Some(part)) => answer.body.extend(part),
                        Ok(None) => break,
                        Err(_) => {
                            answer.status = 400;
                            break;
                        }
                    }
                },
                "/stuck" => std::future::pending().await,
                "/words" => answer.body = WORDS.to_vec(),
                "/empty" => answer.status = 200,
                "/no-content" => answer.status = 204,
                "/not-modified" => answer.status = 304,
                "/peer" => {
                    answer.body = format!("{} {}", request.head.peer.ip(), request.head.no_delay)
                        .into_bytes();
                }
                "/big" => answer.body = vec![b'x'; BIG],
                "/refuse" => {
                    answer.status = 401;
                    answer
                        .headers
                        .append("connection", "close")
                        .expect("header");
                }
                _ => answer.body = b"ok".to_vec(),
            }
            answer
        })
    }
}

pub struct Running {
    pub runtime: Runtime,
    pub timer: Arc<ManualTimer>,
    pub stats: Arc<Stats>,
    pub address: SocketAddr,
    pub log: Capture,
    stop: Option<oneshot::Sender<()>>,
    served: Option<sr_rt::JoinHandle<()>>,
}

impl Running {
    pub fn start(limits: Limits) -> Self {
        Self::on(Runtime::new(2).expect("runtime"), limits, None)
    }

    /// An HTTP/2 client with prior knowledge, its first streams answered by nothing yet.
    pub fn h2(&self) -> super::h2::H2<TcpStream> {
        self.h2_with(&[])
    }

    pub fn h2_with(&self, settings: &[(u16, u32)]) -> super::h2::H2<TcpStream> {
        super::h2::H2::start(self.client().0, settings)
    }

    pub fn bound(address: &str, limits: Limits) -> Self {
        let runtime = Runtime::new(2).expect("runtime");
        Self::serving(runtime, address, limits, None)
    }

    pub fn on(runtime: Runtime, limits: Limits, tls: Option<TlsListener>) -> Self {
        Self::serving(runtime, "127.0.0.1:0", limits, tls)
    }

    fn serving(runtime: Runtime, at: &str, limits: Limits, tls: Option<TlsListener>) -> Self {
        let handle = runtime.handle();
        let any = at.parse().expect("address");
        let socket = TcpListener::bind(&handle, any, 4096).expect("bind");
        let address = socket.local_addr().expect("address");
        let timer = Arc::new(ManualTimer::new());
        let stats = Arc::new(Stats::default());
        let (log, capture) = super::logger();
        let env = Env {
            handle,
            timer: timer.clone(),
            log,
            stats: Arc::clone(&stats),
        };
        let server = Server {
            socket,
            service: Arc::new(Routes),
            tls,
            limits,
        };
        let (stop, stopped) = oneshot::channel();
        let served = runtime.spawn(serve(server, env, async move {
            let _ = stopped.await;
        }));
        Self {
            runtime,
            timer,
            stats,
            address,
            log: capture,
            stop: Some(stop),
            served: Some(served),
        }
    }

    pub fn client(&self) -> Client {
        Client::connect(self.address)
    }

    pub fn until(&self, wanted: impl Fn(&Stats) -> bool) {
        // a ceiling, so that a count that never comes fails the test instead of hanging it
        let ceiling = ThreadTimer::new().expect("timer");
        let waited = sr_rt::timeout(
            &ceiling,
            Duration::from_secs(60),
            self.stats.wait_until(wanted),
        );
        self.runtime.block_on(waited).expect("the count never came");
    }

    /// Waits until the one connection is held and waits for its bytes.
    pub fn settled(&self) {
        self.until(|stats| stats.connections() == 1);
        self.timer.wait_for_sleepers(1);
    }

    pub fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    /// Waits for the listener to end, then checks that nothing of it is left.
    pub fn joined(mut self) -> Capture {
        self.stop();
        let served = self.served.take().expect("served");
        self.runtime.block_on(served).expect("listener");
        // a task's future is dropped a moment before the runtime forgets the task
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while self.runtime.alive_tasks() != 0 && std::time::Instant::now() < until {
            std::thread::yield_now();
        }
        assert_eq!(self.runtime.alive_tasks(), 0, "tasks");
        assert_eq!(self.runtime.handle().registered_fds(), 0, "descriptors");
        assert_eq!(self.stats.connections(), 0);
        assert_eq!(self.stats.requests(), 0);
        self.log.clone()
    }
}

pub struct Client(pub TcpStream);

impl Client {
    pub fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address).unwrap_or_else(|error| {
            panic!(
                "connecting failed: {error}; with `Too many open files` the open-file limit (`ulimit -n`) was reached, \
                 and no test may need more than 2,000 descriptors"
            )
        });
        // a ceiling for a test that would hang; no test waits it out
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .expect("timeout");
        Self(stream)
    }

    pub fn send(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).expect("send");
    }

    /// The head of one answer and its body by `content-length`.
    pub fn answer(&mut self) -> (String, Vec<u8>) {
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") {
            self.0.read_exact(&mut byte).expect("head");
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).expect("text");
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .map_or(0, |length| length.parse().expect("length"));
        let mut body = vec![0; length];
        self.0.read_exact(&mut body).expect("body");
        (head, body)
    }

    /// What comes until the connection ends.
    pub fn rest(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        match self.0.read_to_end(&mut out) {
            Ok(_) => {}
            Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
        }
        out
    }
}
