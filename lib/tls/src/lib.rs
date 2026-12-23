//! TLS as a port: sessions that do no input or output of their own, the factories of their configurations, the adapter
//! over rustls (reached only through the flat functions of `sr-tls-ffi`) and a pass-through fake.
//!
//! A session does no input or output, and [`TlsStream`] is the pump that runs one over a TCP stream.
//!
//! The caller moves the bytes: what the transport gives goes into [`TlsSession::read_tls`], then
//! [`TlsSession::process`], then [`TlsSession::read_plain`]; what [`TlsSession::write_tls`] gives goes to the transport.

mod adapter;
mod error;
mod fake;
#[cfg_attr(feature = "rattle", path = "ffi_rattle.rs")]
mod ffi;
mod plain_http;
mod port;
mod self_signed;
mod stream;

pub use adapter::{Rustls, RustlsClient, RustlsServer, RustlsSession};
pub use error::TlsError;
pub use fake::{Fake, FakeClient, FakeServer, FakeSession};
pub use plain_http::{looks_like_plain_http, PLAIN_HTTP_ANSWER};
pub use port::{
    CertificateInfo, ClientSettings, ClientTls, PlainRead, Protocol, ServerSettings, ServerTls,
    TlsBackend, TlsSession, Version,
};
pub use self_signed::{renewal_due, SelfSignedSpec};
pub use stream::{StreamError, TlsStream};
