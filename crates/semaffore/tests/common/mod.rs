//! What the suites share. The process rows are cargo-harness-only until a Rattle process helper exists.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic
)]

use std::future::Future;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use semaffore::wire::{from_bootstrap, Parts, Wiring};
use sr_config::Bootstrap;
use sr_log::Logger;
use sr_rt::{Handle, Runtime, ThreadTimer, Timer};

/// The line of a relay whose main listener holds its port.
pub const LISTENING: &str = "\"message\":\"listening\"";

const OPS_LISTENING: &str = "\"message\":\"ops listening\"";

/// The bound of every wait of a process row.
pub const BOUND: Duration = Duration::from_secs(30);

/// The binary under test: `RELAY_BIN` when set (another build of the relay), else the one cargo built.
#[must_use]
pub fn relay_bin() -> PathBuf {
    std::env::var_os("RELAY_BIN").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_semaffore")),
        PathBuf::from,
    )
}

/// A folder of its own, removed when dropped.
pub struct TempDir(PathBuf);

impl TempDir {
    #[must_use]
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("t-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A port that is free now, for a relay to bind later (the bootstrap file refuses port 0, as the original). It is below
/// the ports the kernel hands out by itself (`ip_local_port_range`), so no outgoing or port-0 socket takes it, and no
/// two calls of a process give the same one. A candidate that is bound already is passed over.
///
/// The window that stays: the probe lets the port go before the relay binds it, so another process that picks from the
/// same range can take it in between. That row then fails with the relay's `Address already in use` for the port;
/// nothing is started again, and no other socket's answer is read, as a row asks only after its own relay has listened.
#[must_use]
pub fn free_port() -> u16 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    // test processes start at different places
    let start = u64::from(std::process::id()) * 101;
    for _ in 0..PORTS {
        let step = start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % PORTS;
        let port = FIRST_PORT + u16::try_from(step).unwrap();
        if TcpListener::bind(("0.0.0.0", port)).is_ok() {
            return port;
        }
    }
    panic!("no free port")
}

const FIRST_PORT: u16 = 10_000;
const PORTS: u64 = 20_000;

/// The open descriptors of this process.
#[must_use]
pub fn open_descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// Run `row` while no other row of this binary counts descriptors, and require the count to come back.
pub fn leaving_no_descriptor(row: impl FnOnce()) {
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let _held = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    let before = open_descriptors();
    row();
    let mut after = 0;
    let back = until(|| {
        after = open_descriptors();
        after <= before
    });
    assert!(back, "descriptors: {before} before the row, {after} after");
}

/// Run one test body on a runtime of its own. Every task the body started must have ended when it returns, and every
/// descriptor it opened must be closed.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    leaving_no_descriptor(|| run_tasks(body));
}

fn run_tasks<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle));
    no_task_left(&runtime);
    runtime.shutdown(Duration::from_secs(30));
}

/// Require that every task of `runtime` has ended.
pub fn no_task_left(runtime: &Runtime) {
    // an aborted task is dropped by a worker, a moment after the abort
    let began = Instant::now();
    while runtime.alive_tasks() > 0 && began.elapsed() < BOUND {
        std::thread::yield_now();
    }
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
}

/// An AWS environment with nothing set.
pub struct NoAws;

impl sr_awscreds::Environment for NoAws {
    fn var(&self, _: &str) -> Option<String> {
        None
    }
}

#[must_use]
pub fn wiring(handle: &Handle) -> Wiring {
    let timer: Arc<dyn Timer> = Arc::new(ThreadTimer::new().unwrap());
    Wiring {
        handle: handle.clone(),
        timer,
        log: Logger::disabled(),
        aws: Arc::new(NoAws),
    }
}

/// What a tracer of a row runs on.
#[must_use]
pub fn tracer_env(handle: &Handle) -> sr_otel::Env {
    let wiring = wiring(handle);
    sr_otel::Env {
        handle: wiring.handle,
        timer: wiring.timer,
        log: wiring.log,
    }
}

/// The parts of a relay from the text of a bootstrap file, with no tracer.
pub async fn parts(handle: &Handle, yaml: &str) -> Parts {
    let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
    from_bootstrap(&wiring(handle), &bootstrap, &|_| None, None)
        .await
        .unwrap()
}

/// The relay process; its output goes to a file that the row reads. Killed when dropped.
pub struct Relay {
    pub child: Child,
    log: PathBuf,
}

impl Relay {
    #[must_use]
    pub fn start(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let log = dir.join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(relay_bin());
        command
            .args(args)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file));
        for (name, _) in std::env::vars_os() {
            if name
                .to_str()
                .is_some_and(|name| name.starts_with("OTEL_") || name.starts_with("SEMAPHORE_"))
            {
                command.env_remove(name);
            }
        }
        let child = command.envs(env.iter().copied()).spawn().unwrap();
        Self { child, log }
    }

    /// The relay with nothing in its environment but `env`, whose values need not be UTF-8.
    #[must_use]
    pub fn start_bare(dir: &Path, env: &[(&str, &std::ffi::OsStr)]) -> Self {
        let log = dir.join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let child = Command::new(relay_bin())
            .env_clear()
            .envs(env.iter().copied())
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap();
        Self { child, log }
    }

    pub fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success(), "kill -{name}");
    }

    #[must_use]
    pub fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Wait until the output holds `text`, at most [`BOUND`].
    pub fn has_logged(&mut self, text: &str) -> bool {
        self.has_logged_times(text, 1)
    }

    pub fn has_logged_times(&mut self, text: &str, times: usize) -> bool {
        until(|| {
            self.output().matches(text).count() >= times || self.child.try_wait().unwrap().is_some()
        }) && self.output().matches(text).count() >= times
    }

    /// Wait until the relay says that its api or ops listener holds `port`, at most [`BOUND`] or until it ends.
    pub fn has_listened(&mut self, port: u16) -> bool {
        let address = format!(":{port}\"");
        let said = |output: String| {
            output.lines().any(|line| {
                let said = line.contains(LISTENING) || line.contains(OPS_LISTENING);
                said && line.contains(&address)
            })
        };
        until(|| said(self.output()) || self.child.try_wait().unwrap().is_some())
            && said(self.output())
    }

    /// The exit code, when the process ends within [`BOUND`].
    pub fn code(&mut self) -> Option<i32> {
        let mut code = None;
        until(|| {
            code = self
                .child
                .try_wait()
                .unwrap()
                .map(|s| s.code().unwrap_or(-1));
            code.is_some()
        });
        code
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Poll `done` until it holds or [`BOUND`] is over.
pub fn until(mut done: impl FnMut() -> bool) -> bool {
    let began = Instant::now();
    while began.elapsed() < BOUND {
        if done() {
            return true;
        }
        // synchronous bounded poll of the state of a child process
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

/// One request and the whole answer of it.
#[must_use]
pub fn exchange(address: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    String::from_utf8_lossy(&answer).into_owned()
}

/// A server that answers every request `200` with one body and keeps what it was sent: an OTLP collector, or a store
/// that lists nothing. Its thread is joined when it is dropped.
pub struct Collector {
    address: String,
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Collector {
    #[must_use]
    pub fn start(body: &'static str) -> Self {
        Self::failing_after(usize::MAX, body)
    }

    /// Answers the first `good` requests, every later one with `500`.
    #[must_use]
    pub fn failing_after(good: usize, body: &'static str) -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (kept, stopped) = (Arc::clone(&seen), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            for (nth, stream) in socket.incoming().enumerate() {
                if stopped.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = stream else { break };
                let status = if nth < good {
                    "200 OK"
                } else {
                    "500 Internal Server Error"
                };
                serve(stream, (status, body), &kept);
            }
        });
        Self {
            address,
            seen,
            stop,
            thread: Some(thread),
        }
    }

    #[must_use]
    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// The requests so far, head and body.
    #[must_use]
    pub fn requests(&self) -> Vec<Vec<u8>> {
        self.seen.lock().unwrap().clone()
    }

    /// Whether some request holds `text`.
    #[must_use]
    pub fn holds(&self, text: &str) -> bool {
        self.requests()
            .iter()
            .any(|request| request.windows(text.len()).any(|w| w == text.as_bytes()))
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(&self.address);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Reads one request with its body, keeps it, then answers.
fn serve(mut stream: TcpStream, (status, body): (&str, &str), seen: &Mutex<Vec<Vec<u8>>>) {
    let _ = stream.set_read_timeout(Some(BOUND));
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    while let Ok(read @ 1..) = stream.read(&mut chunk) {
        request.extend_from_slice(&chunk[..read]);
        if let Some(head) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            let length = String::from_utf8_lossy(&request[..head])
                .to_ascii_lowercase()
                .lines()
                .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0_usize);
            if request.len().saturating_sub(head + 4) >= length {
                break;
            }
        }
    }
    // kept before the answer: once the sender has its answer, the relay may end at once
    seen.lock().unwrap().push(request);
    let _ = write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}

/// Whether `mkfifo` made a named pipe in the place of what was at `path`; false when the machine has no such command.
#[must_use]
pub fn make_fifo(path: &Path) -> bool {
    std::fs::remove_file(path).unwrap();
    Command::new("mkfifo")
        .arg(path)
        .status()
        .is_ok_and(|status| status.success())
}
