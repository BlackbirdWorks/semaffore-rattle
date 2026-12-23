use std::error::Error;
use std::fmt;
use std::io::ErrorKind;

use sr_http1::{ParseError, WriteError};
use sr_tls::TlsError;

/// What went wrong in an exchange. No text holds a URL, a header or a body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cause {
    /// The request cannot be written.
    Request(WriteError),
    /// The URL is `https` and the client has no TLS configuration.
    NoTls,
    /// The host name has no address.
    Dns,
    /// No address accepted a connection.
    Connect(ErrorKind),
    /// The connection was not made in time, the name lookup and the TLS handshake included.
    ConnectTimeout,
    /// The TLS session failed.
    Tls(TlsError),
    /// The connection failed.
    Io(ErrorKind),
    /// The server closed before the answer was whole.
    Closed,
    /// The answer is not HTTP/1.1, or its head is over the limit.
    Protocol(ParseError),
    /// The body is longer than the caller takes.
    BodyTooLarge,
    /// The deadline of the request passed.
    Timeout,
}

/// A failed exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpError {
    cause: Cause,
    status: Option<u16>,
}

impl HttpError {
    /// A failure with no answer yet.
    #[must_use]
    pub const fn new(cause: Cause) -> Self {
        Self {
            cause,
            status: None,
        }
    }

    /// A failure after the head of an answer with `status`, so in its body.
    #[must_use]
    pub const fn after_head(cause: Cause, status: u16) -> Self {
        Self {
            cause,
            status: Some(status),
        }
    }

    /// What went wrong.
    #[must_use]
    pub const fn cause(&self) -> &Cause {
        &self.cause
    }

    /// The status, if the head of the answer had come.
    #[must_use]
    pub const fn status(&self) -> Option<u16> {
        self.status
    }

    /// Whether one of the two time limits ended the exchange.
    #[must_use]
    pub const fn is_timeout(&self) -> bool {
        matches!(self.cause, Cause::Timeout | Cause::ConnectTimeout)
    }
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.cause {
            Cause::Request(error) => write!(f, "the request cannot be written: {error}"),
            Cause::NoTls => f.write_str("the client has no tls configuration"),
            Cause::Dns => f.write_str("the host name cannot be resolved"),
            Cause::Connect(kind) => write!(f, "cannot connect: {kind}"),
            Cause::ConnectTimeout => f.write_str("the connect timeout passed"),
            Cause::Tls(error) => error.fmt(f),
            Cause::Io(kind) => write!(f, "the connection failed: {kind}"),
            Cause::Closed => {
                f.write_str("the server closed the connection before the answer ended")
            }
            Cause::Protocol(error) => write!(f, "invalid answer: {error}"),
            Cause::BodyTooLarge => f.write_str("the body of the answer is too large"),
            Cause::Timeout => f.write_str("the request timeout passed"),
        }
    }
}

impl Error for HttpError {}
