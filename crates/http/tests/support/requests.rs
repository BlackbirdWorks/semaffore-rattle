//! A runtime that checks for leaked tasks, and requests built for the service seam.

use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_core::source::BoxFuture;
use sr_http::service::{Body, BodyError, Head, Request, Version};
use sr_http1::HeaderMap;
use sr_rt::{Handle, Runtime};

/// Run one test body on a runtime of its own; every task it started must have ended when it returns.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle));
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
}

/// A body of parts held in memory, which tells whether it was asked for.
#[derive(Default)]
pub struct Chunks {
    parts: Vec<Vec<u8>>,
    pub asked: Arc<AtomicBool>,
    /// The client leaves after the parts.
    pub broken: bool,
}

impl Chunks {
    pub fn of(body: &[u8]) -> Self {
        let parts = if body.is_empty() {
            Vec::new()
        } else {
            vec![body.to_vec()]
        };
        Self {
            parts,
            ..Self::default()
        }
    }
}

impl Body for Chunks {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        self.asked.store(true, Ordering::SeqCst);
        let next = if self.parts.is_empty() {
            if self.broken {
                Err(BodyError)
            } else {
                Ok(None)
            }
        } else {
            Ok(Some(self.parts.remove(0)))
        };
        Box::pin(async move { next })
    }
}

/// An HTTP/1.1 request of a loopback client.
pub fn request<'a, V: AsRef<[u8]>>(
    method: &str,
    target: &str,
    lines: &[(&str, V)],
    body: &'a mut Chunks,
) -> Request<'a> {
    let mut headers = HeaderMap::new();
    for (name, value) in lines {
        headers.append(name, value.as_ref()).unwrap();
    }
    Request {
        head: Head {
            method: method.to_owned(),
            target: target.to_owned(),
            version: Version::Http11,
            headers,
            authority: None,
            peer: SocketAddr::from((Ipv4Addr::LOCALHOST, 50_000)),
            no_delay: true,
        },
        body,
    }
}
