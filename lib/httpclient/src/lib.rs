//! An HTTP/1.1 client on `sr-rt`, `sr-http1` and `sr-tls`: `http` and `https`, a bounded keep-alive pool, a deadline on
//! every exchange and a cap on every answer. It follows no redirect, uses no proxy and asks for no compression.
//!
//! Adapters take the [`HttpSend`] port, so that a test can answer them without a network. A connection is owned by the
//! future that uses it: dropping the future closes it.

mod client;
mod error;
mod pool;
mod port;
mod tls_stream;
mod url;

pub use client::{Config, HttpClient};
pub use error::{Cause, HttpError};
pub use port::{HttpRequest, HttpResponse, HttpSend, Method, RequestHook, RequestSpan, SendFuture};
pub use tls_stream::{StreamError, TlsStream};
pub use url::{Url, UrlError};
