//! What a listener hands to the routes and takes back: the seam between the serving layer and `MainService`.

use std::fmt;
use std::net::SocketAddr;

use sr_core::source::BoxFuture;
use sr_http1::HeaderMap;

/// The protocol a request came over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    /// HTTP/1.0.
    Http10,
    /// HTTP/1.1.
    Http11,
    /// HTTP/2.
    H2,
}

/// The request line and the headers.
pub struct Head {
    /// The method, as sent.
    pub method: String,
    /// The path and the query, as sent.
    pub target: String,
    /// The protocol.
    pub version: Version,
    /// The `:authority` of an HTTP/2 request. HTTP/1 names its host in the `host` field.
    pub authority: Option<String>,
    /// The header fields.
    pub headers: HeaderMap,
    /// The client; an IPv4 client of a socket of both families is an IPv4 address.
    pub peer: SocketAddr,
    /// Whether the socket sends without delay.
    pub no_delay: bool,
}

impl fmt::Debug for Head {
    /// The target and the values may name a flag or carry a credential.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Head")
            .field("method", &self.method)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// The body could not be read to its end: the client left, or broke the framing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyError;

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the request body could not be read")
    }
}

impl std::error::Error for BodyError {}

/// Where the bytes of a body come from.
pub trait Body: Send {
    /// The next part, none at the end. Nothing is read from the client before the first call.
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>>;
}

/// A request. Its body is read only when asked for, so that a refusal costs no read.
pub struct Request<'a> {
    /// The request line and the headers.
    pub head: Head,
    /// The body; a limit on its length is the service's.
    pub body: &'a mut dyn Body,
}

impl fmt::Debug for Request<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.head.fmt(f)
    }
}

/// An answer. The listener adds `date`, the framing and `connection`.
#[derive(Debug, Default)]
pub struct Response {
    /// The status.
    pub status: u16,
    /// The header fields, without `content-length` and `transfer-encoding`.
    pub headers: HeaderMap,
    /// The whole body.
    pub body: Vec<u8>,
}

/// The routes of a listener.
pub trait Service: Send + Sync + 'static {
    /// The answer of one request. The future is dropped when the request is cut by a limit or the client leaves.
    fn call<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Response>;
}
