//! A sans-IO HTTP/2 server connection (RFC 9113) with HPACK (RFC 7541): it reads and writes bytes and owns no socket
//! and no clock.

pub mod frame;
pub mod hpack;
mod reason;

pub use reason::Reason;
