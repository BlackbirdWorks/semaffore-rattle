//! What GLIDE did underneath the adapter: connections with pipelining and the handshake.

mod cluster;
mod connection;
mod error;
mod pipeline;
mod redial;
mod standalone;
mod tls;
mod transport;

pub use cluster::{Cluster, ClusterSettings};
pub use connection::{Connection, Credentials, Settings};
pub use error::ClientError;
pub use pipeline::Pipeline;
pub use redial::Redial;
pub use standalone::{Discovery, Standalone};
pub use tls::trust;
