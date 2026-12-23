//! A sans-IO HTTP/1.1 codec, both sides: it reads and writes bytes and owns no socket and no clock.
//!
//! # Request smuggling
//!
//! Any ambiguity in where a message ends is an error, and the connection must be closed after it:
//! `Content-Length` together with `Transfer-Encoding`, differing `Content-Length` values, a `Transfer-Encoding`
//! other than one `chunked`, a `Transfer-Encoding` on HTTP/1.0, a folded or space-padded header name, a bare CR, two
//! `Host` headers, and anything out of place in chunked framing. A parser that has returned an error keeps returning it.
//!
//! # Behaviour
//!
//! Statuses, caps and accepted forms are those of hyper 1.13 as semaffore sets it up, except where the smuggling
//! stance above is stricter.

mod body;
mod error;
mod head;
mod headers;
mod percent;
mod request;
mod response;
mod target;
mod write;

pub use body::{Event, Framing};
pub use error::{HeaderError, ParseError, WriteError};
pub use head::{Limits, Version};
pub use headers::HeaderMap;
pub use percent::{percent_decode, query_pairs, query_unescape};
pub use request::{RequestHead, RequestParser};
pub use response::{ResponseHead, ResponseParser};
pub use write::{keep_alive, write_continue, BodyEncoder, BodyLength, Request, Response};
