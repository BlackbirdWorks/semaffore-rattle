//! A sans-IO HTTP/2 server connection (RFC 9113) with HPACK (RFC 7541): it reads and writes bytes and owns no socket
//! and no clock.
//!
//! Feed it what the peer sent, take [`Event`]s, answer on their streams and write what [`Connection::poll_write`]
//! gives. Limits and error codes are those of `h2` 0.4 under hyper as semaffore sets it up.

mod conn;
mod error;
pub mod frame;
pub mod hpack;
mod reason;
mod request;

pub use conn::{
    Connection, Event, MAX_CONCURRENT_STREAMS, MAX_CONTINUATIONS, MAX_HEADER_LIST,
    MAX_LOCAL_RESETS, MAX_PENDING_RESETS, MAX_STREAM_BUFFER, RECEIVE_WINDOW,
};
pub use error::{ConnectionError, SendError};
pub use reason::Reason;
pub use request::RequestHead;
pub use sr_http1::HeaderMap;
