//! What the test files of this crate share: a runtime per test that checks for leaked tasks, and a temporary folder.
#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sr_rt::{Handle, Runtime};

/// Run one test body on a runtime of its own. Every task the body started must have ended when it returns.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle));
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
}

/// A folder of the system's temporary folder, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "sr-core-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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
