// each test binary uses a part
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects
)]

pub mod conformance;

use std::future::Future;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_core::cache::Clock;
use sr_file::{Resolution, StateDir};
use sr_rt::{Handle, Runtime};
use sr_time::Timestamp;

/// The longest a row waits for something that has to happen: a guard against a hang, never a pause.
pub const GUARD: Duration = Duration::from_secs(20);

/// Every way that a source holds a path below its root.
pub const RESOLUTIONS: [Resolution; 2] = [Resolution::Detect, Resolution::Walk];

/// Runs `test` on a runtime of its own and asserts that it leaves no task behind.
pub fn run<F: Future<Output = ()>>(test: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(test(handle));
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
}

/// A directory of its own that goes with the value.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // Under Bazel two test processes of one target can have the same id, so a name may be taken.
        loop {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("sr-file-{}-{next}", std::process::id()));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) => assert_eq!(error.kind(), ErrorKind::AlreadyExists, "{path:?}"),
            }
        }
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A clock that stands still.
pub struct At(pub Timestamp);

impl Clock for At {
    fn now(&self) -> Timestamp {
        self.0
    }
}

pub fn state_dir(handle: &Handle, dir: impl Into<PathBuf>) -> StateDir {
    StateDir::new(handle, dir, Arc::new(At(Timestamp::UNIX_EPOCH)))
}
