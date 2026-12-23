//! What the suites share. The process rows are cargo-harness-only until a Rattle process helper exists.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic
)]

use std::future::Future;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use semaffore::wire::{from_bootstrap, Parts, Wiring};
use sr_config::Bootstrap;
use sr_log::Logger;
use sr_rt::{Handle, Runtime, ThreadTimer, Timer};

/// The bound of every wait of a process row.
pub const BOUND: Duration = Duration::from_secs(20);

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

/// A port nothing listens on now.
#[must_use]
pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Run one test body on a runtime of its own. Every task the body started must have ended when it returns.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle));
    // an aborted task is dropped by a worker, a moment after the abort
    let began = Instant::now();
    while runtime.alive_tasks() > 0 && began.elapsed() < BOUND {
        std::thread::yield_now();
    }
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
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
