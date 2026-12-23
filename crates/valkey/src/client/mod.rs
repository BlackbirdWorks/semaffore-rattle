//! What GLIDE did underneath the adapter: connections with pipelining and the handshake.

mod connection;
mod error;
mod pipeline;
mod transport;

pub use connection::{Connection, Credentials, Settings};
pub use error::ClientError;
pub use pipeline::Pipeline;
