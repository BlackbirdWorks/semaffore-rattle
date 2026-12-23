//! A scripted in-process Valkey server and the runtime harness of the tests.
#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sr_resp::{Decoder, Limits, Value};
use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{Handle, JoinHandle, JoinSet, Runtime, Semaphore};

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
        let listener = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 1024).unwrap();
        let address = listener.local_addr().unwrap();
        let log = Arc::new(Log::default());
        let script: Arc<Script> = Arc::new(script);
        let task = handle.spawn(accept(handle.clone(), listener, Arc::clone(&log), script));
        Self { address, log, task }
    }

    /// Closes the listener and every connection.
    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

async fn accept(handle: Handle, listener: TcpListener, log: Arc<Log>, script: Arc<Script>) {
    let mut connections = JoinSet::new(&handle);
    while let Ok((stream, _)) = listener.accept().await {
        let number = {
            let mut accepted = log.accepted.lock().unwrap_or_else(PoisonError::into_inner);
            *accepted += 1;
            *accepted - 1
        };
        connections.spawn(serve(stream, number, Arc::clone(&log), Arc::clone(&script)));
    }
}

async fn serve(stream: TcpStream, number: usize, log: Arc<Log>, script: Arc<Script>) {
    let mut decoder = Decoder::new(Limits::default());
    let mut buffer = vec![0_u8; 4096];
    'read: loop {
        let length = match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(length) => length,
        };
        decoder.feed(&buffer[..length]);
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
                    let _ = stream.set_nodelay(true);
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
