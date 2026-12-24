//! A scripted in-process Valkey server and the runtime harness of the tests.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sr_resp::{Decoder, Limits, Value};
use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{Handle, JoinHandle, JoinSet, Runtime, Semaphore};
use sr_tls::{PlainRead, RustlsServer, ServerTls, TlsSession};

/// Runs one test body on a runtime of its own; no task and no descriptor may be left.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle.clone()));
    runtime.block_on(until("no task left", || handle.alive_tasks() == 0));
    assert_eq!(
        handle.registered_fds(),
        0,
        "a descriptor of the test is left"
    );
    runtime.shutdown(Duration::from_secs(30));
}

/// Yields until the condition holds; a far ceiling turns a hang into a failure.
pub async fn until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(60), "never: {what}");
        sr_rt::yield_now().await;
    }
}

/// What the server does with one command.
pub enum Act {
    Send(Vec<u8>),
    /// One byte at a time.
    Split(Vec<u8>),
    Mute,
    /// Sends and closes the connection.
    Close(Vec<u8>),
    /// Waits for a permit, then sends.
    Wait(Arc<Semaphore>, Vec<u8>),
}

pub fn send(text: &str) -> Act {
    Act::Send(text.as_bytes().to_vec())
}

pub fn bulk(text: &str) -> String {
    format!("${}\r\n{text}\r\n", text.len())
}

type Script = dyn Fn(usize, &[String]) -> Act + Send + Sync;

#[derive(Default)]
pub struct Log {
    commands: Mutex<Vec<(usize, String)>>,
    accepted: Mutex<usize>,
    closed: Mutex<usize>,
}

impl Log {
    /// Every command so far, as `(connection, words joined by a space)`.
    pub fn commands(&self) -> Vec<(usize, String)> {
        self.commands
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn words(&self) -> Vec<String> {
        self.commands().into_iter().map(|(_, c)| c).collect()
    }

    pub fn accepted(&self) -> usize {
        *self.accepted.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn closed(&self) -> usize {
        *self.closed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct Fake {
    pub address: SocketAddr,
    pub log: Arc<Log>,
    task: JoinHandle<()>,
}

impl Fake {
    /// A server that answers as `script` says.
    pub fn start(
        handle: &Handle,
        script: impl Fn(usize, &[String]) -> Act + Send + Sync + 'static,
    ) -> Self {
        Self::start_tls(handle, None, script)
    }

    /// The same behind TLS when `tls` is given.
    pub fn start_tls(
        handle: &Handle,
        tls: Option<Arc<RustlsServer>>,
        script: impl Fn(usize, &[String]) -> Act + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
        Self::serve_on(handle, listener, tls, script)
    }

    fn serve_on(
        handle: &Handle,
        listener: TcpListener,
        tls: Option<Arc<RustlsServer>>,
        script: impl Fn(usize, &[String]) -> Act + Send + Sync + 'static,
    ) -> Self {
        let address = listener.local_addr().unwrap();
        let log = Arc::new(Log::default());
        let script: Arc<Script> = Arc::new(script);
        let task = handle.spawn(accept(
            handle.clone(),
            listener,
            Arc::clone(&log),
            tls,
            script,
        ));
        Self { address, log, task }
    }

    /// The same on a port the row chose, for a server that comes up later.
    pub fn start_at(
        handle: &Handle,
        port: u16,
        script: impl Fn(usize, &[String]) -> Act + Send + Sync + 'static,
    ) -> Self {
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        Self::serve_on(
            handle,
            TcpListener::bind(handle, address, 1024).unwrap(),
            None,
            script,
        )
    }

    /// Closes the listener and every connection.
    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

/// A connection of the server, plain or behind TLS.
struct Wire {
    stream: TcpStream,
    session: Option<std::sync::Mutex<sr_tls::RustlsSession>>,
}

impl Wire {
    fn session(&self) -> Option<std::sync::MutexGuard<'_, sr_tls::RustlsSession>> {
        self.session
            .as_ref()
            .map(|s| s.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// What the session owes to the peer.
    fn owed(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let mut chunk = vec![0_u8; 16 * 1024];
        if let Some(mut session) = self.session() {
            while session.wants_write() {
                let length = session.write_tls(&mut chunk);
                out.extend_from_slice(&chunk[..length]);
            }
        }
        out
    }

    fn decrypt(&self, mut rest: &[u8]) -> Option<Vec<u8>> {
        let mut session = self.session()?;
        let mut plain = Vec::new();
        let mut chunk = vec![0_u8; 4096];
        while !rest.is_empty() {
            let taken = session.read_tls(rest);
            rest = &rest[taken..];
            session.process().ok()?;
            while let Ok(PlainRead::Data(n)) = session.read_plain(&mut chunk) {
                plain.extend_from_slice(&chunk[..n]);
            }
        }
        Some(plain)
    }

    async fn write_all(&self, bytes: &[u8]) -> std::io::Result<()> {
        if self.session.is_none() {
            return self.stream.write_all(bytes).await;
        }
        if let Some(mut session) = self.session() {
            assert_eq!(session.write_plain(bytes), bytes.len());
        }
        let owed = self.owed();
        self.stream.write_all(&owed).await
    }

    /// The next plaintext; `None` at the end.
    async fn read(&self) -> Option<Vec<u8>> {
        let mut buffer = vec![0_u8; 4096];
        loop {
            let length = match self.stream.read(&mut buffer).await {
                Ok(0) | Err(_) => return None,
                Ok(length) => length,
            };
            if self.session.is_none() {
                buffer.truncate(length);
                return Some(buffer);
            }
            let plain = self.decrypt(&buffer[..length])?;
            let owed = self.owed();
            self.stream.write_all(&owed).await.ok()?;
            if !plain.is_empty() {
                return Some(plain);
            }
        }
    }
}

async fn accept(
    handle: Handle,
    listener: TcpListener,
    log: Arc<Log>,
    tls: Option<Arc<RustlsServer>>,
    script: Arc<Script>,
) {
    let mut connections = JoinSet::new(&handle);
    while let Ok((stream, _)) = listener.accept().await {
        let number = {
            let mut accepted = log.accepted.lock().unwrap_or_else(PoisonError::into_inner);
            *accepted += 1;
            *accepted - 1
        };
        let session = tls
            .as_ref()
            .map(|tls| std::sync::Mutex::new(tls.session().unwrap()));
        let wire = Wire { stream, session };
        connections.spawn(serve(wire, number, Arc::clone(&log), Arc::clone(&script)));
    }
}

async fn serve(stream: Wire, number: usize, log: Arc<Log>, script: Arc<Script>) {
    let mut decoder = Decoder::new(Limits::default());
    'read: while let Some(bytes) = stream.read().await {
        decoder.feed(&bytes);
        while let Ok(Some(Value::Array(parts))) = decoder.next_value() {
            let words: Vec<String> = parts
                .iter()
                .map(|part| match part {
                    Value::Bulk(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                    other => format!("{other:?}"),
                })
                .collect();
            log.commands
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((number, words.join(" ")));
            match script(number, &words) {
                Act::Send(bytes) => {
                    if stream.write_all(&bytes).await.is_err() {
                        break 'read;
                    }
                }
                Act::Split(bytes) => {
                    let _ = stream.stream.set_nodelay(true);
                    for byte in bytes {
                        if stream.write_all(&[byte]).await.is_err() {
                            break 'read;
                        }
                        sr_rt::yield_now().await;
                    }
                }
                Act::Mute => {}
                Act::Close(bytes) => {
                    let _ = stream.write_all(&bytes).await;
                    break 'read;
                }
                Act::Wait(gate, bytes) => {
                    if let Ok(permit) = gate.acquire().await {
                        permit.forget();
                    }
                    if stream.write_all(&bytes).await.is_err() {
                        break 'read;
                    }
                }
            }
        }
    }
    *log.closed.lock().unwrap_or_else(PoisonError::into_inner) += 1;
}

/// A TCP proxy that holds each connection it takes until the row lets one through, so that a slow server is the
/// row's to time.
pub struct Held {
    pub address: SocketAddr,
    gate: Arc<Semaphore>,
    taken: Arc<Mutex<usize>>,
    task: JoinHandle<()>,
}

impl Held {
    pub fn start(handle: &Handle, target: SocketAddr) -> Self {
        let listener = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
        let address = listener.local_addr().unwrap();
        let gate = Arc::new(Semaphore::new(0));
        let taken = Arc::new(Mutex::new(0));
        let (held, count, runtime) = (Arc::clone(&gate), Arc::clone(&taken), handle.clone());
        let task = handle.spawn(async move {
            let mut connections = JoinSet::new(&runtime);
            while let Ok((client, _)) = listener.accept().await {
                *count.lock().unwrap_or_else(PoisonError::into_inner) += 1;
                connections.spawn(forward(runtime.clone(), client, target, Arc::clone(&held)));
            }
        });
        Self {
            address,
            gate,
            taken,
            task,
        }
    }

    /// Lets the next held connection (or the one to come) through.
    pub fn release(&self) {
        self.gate.add_permits(1);
    }

    pub fn taken(&self) -> usize {
        *self.taken.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

async fn forward(handle: Handle, client: TcpStream, target: SocketAddr, gate: Arc<Semaphore>) {
    let Ok(permit) = gate.acquire().await else {
        return;
    };
    permit.forget();
    let Ok(server) = TcpStream::connect(&handle, target).await else {
        return;
    };
    sr_rt::race2(copy(&client, &server), copy(&server, &client)).await;
}

async fn copy(from: &TcpStream, to: &TcpStream) {
    let mut buffer = vec![0_u8; 4096];
    loop {
        let Ok(length) = from.read(&mut buffer).await else {
            return;
        };
        if length == 0 || to.write_all(&buffer[..length]).await.is_err() {
            return;
        }
    }
}
