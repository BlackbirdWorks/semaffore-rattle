//! Certificates made at test time, a manual clock as the waiter and a captured log.
#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use sr_eval::Clock;
use sr_log::{Capture, Format, Level, Logger};
use sr_time::Timestamp;

/// 2001-09-09.
pub const PAST: i64 = 1_000_000_000;
/// 2096.
pub const FUTURE: i64 = 4_000_000_000;

pub struct Certs {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

fn text(fill: impl Fn(&mut [u8]) -> usize) -> Vec<u8> {
    let mut out = vec![0; 8192];
    let length = fill(&mut out);
    out.truncate(length);
    out
}

pub fn certs() -> Certs {
    let made = sr_tls_ffi::test_certs_new("localhost\n127.0.0.1", PAST, FUTURE);
    Certs {
        ca: text(|out| sr_tls_ffi::test_certs_ca_pem(&made, out)),
        cert: text(|out| sr_tls_ffi::test_certs_cert_pem(&made, out)),
        key: text(|out| sr_tls_ffi::test_certs_key_pem(&made, out)),
    }
}

/// A directory of its own, removed when dropped.
pub struct Dir(pub PathBuf);

impl Dir {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "sr-http-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).expect("directory");
        Self(path)
    }

    pub fn write(&self, certs: &Certs) -> (PathBuf, PathBuf) {
        let (cert, key) = (self.0.join("tls.crt"), self.0.join("tls.key"));
        std::fs::write(&cert, &certs.cert).expect("certificate");
        std::fs::write(&key, &certs.key).expect("key");
        (cert, key)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A clock that stands where it is put.
#[derive(Default)]
pub struct At(pub AtomicU64);

impl Clock for At {
    fn now(&self) -> Timestamp {
        let second = i64::try_from(self.0.load(Ordering::SeqCst)).expect("second");
        Timestamp::from_second(second).expect("instant")
    }
}

pub fn at(second: u64) -> Arc<At> {
    Arc::new(At(AtomicU64::new(second)))
}

pub fn logger() -> (Logger, Capture) {
    let capture = Capture::default();
    let logger = Logger::new(Format::Text, Level::Debug, Arc::new(capture.clone()));
    (logger, capture)
}

pub mod h2;
pub mod requests;
#[allow(unused_imports)]
pub use requests::{request, run, Chunks};
pub mod server;

/// A usage sink that takes everything.
pub struct Sink;

impl sr_core::usage::UsageSink for Sink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _records: &'a [sr_core::usage::UsageRecord],
        _index: usize,
    ) -> sr_core::source::BoxFuture<'a, Result<(), sr_core::usage::UsageError>> {
        Box::pin(async { Ok(()) })
    }
}
