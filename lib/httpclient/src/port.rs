//! The port that adapters send requests through, and the hook that traces them.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Instant;

use sr_http1::HeaderMap;

use crate::error::HttpError;
use crate::url::Url;

/// A request method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// `GET`
    Get,
    /// `HEAD`
    Head,
    /// `POST`
    Post,
    /// `PUT`
    Put,
}

impl Method {
    /// The name on the wire.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
            Self::Put => "PUT",
        }
    }

    /// Whether sending it twice does no more than sending it once.
    #[must_use]
    pub const fn is_idempotent(self) -> bool {
        match self {
            Self::Get | Self::Head | Self::Put => true,
            Self::Post => false,
        }
    }
}

/// One request. `Host` is taken from the URL unless the headers hold one; the framing headers are the client's.
#[derive(Debug, Clone)]
pub struct HttpRequest {
    /// The method.
    pub method: Method,
    /// Where to send it.
    pub url: Url,
    /// Its headers. Debug output names them without their values.
    pub headers: HeaderMap,
    /// Its body, empty for none.
    pub body: Body,
    /// The longest answer body the caller takes.
    pub max_body: u64,
}

impl HttpRequest {
    /// A request with no header and no body.
    #[must_use]
    pub const fn new(method: Method, url: Url, max_body: u64) -> Self {
        Self {
            method,
            url,
            headers: HeaderMap::new(),
            body: Body(Vec::new()),
            max_body,
        }
    }
}

/// The bytes of a request body, which may hold a token: debug output gives their number alone.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Body(pub Vec<u8>);

impl fmt::Debug for Body {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Body({} bytes)", self.0.len())
    }
}

/// A whole answer, whatever its status.
#[derive(Clone)]
pub struct HttpResponse {
    /// The status code.
    pub status: u16,
    /// The headers.
    pub headers: HeaderMap,
    /// The body, which may hold credentials.
    pub body: Vec<u8>,
}

impl fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .field("body_bytes", &self.body.len())
            .finish()
    }
}

/// The future of [`HttpSend::send`].
pub type SendFuture<'a> =
    Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'a>>;

/// Sends requests.
pub trait HttpSend: Send + Sync {
    /// The answer to `request`, whole, before `deadline`. Dropping the future abandons the exchange.
    ///
    /// # Errors
    /// [`HttpError`]; an error status is an answer, not an error.
    fn send(&self, request: HttpRequest, deadline: Instant) -> SendFuture<'_>;
}

/// Told of every request a client sends, so that a layer above can open a client span and name it to the server.
pub trait RequestHook: Send + Sync {
    /// The request is about to be sent; headers such as `traceparent` may be added.
    fn start(&self, method: Method, url: &Url, headers: &mut HeaderMap) -> Box<dyn RequestSpan>;
}

/// One traced request. It is dropped unfinished when the request is abandoned.
pub trait RequestSpan: Send {
    /// The exchange ended: the status of the answer, or why there is none.
    fn finish(self: Box<Self>, outcome: Result<u16, &HttpError>);
}
