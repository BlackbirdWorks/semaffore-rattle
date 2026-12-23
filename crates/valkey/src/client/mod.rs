//! What GLIDE did underneath the adapter: connections, the primary of a standalone server and the slots of a cluster.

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
pub use redial::{reconnect_wait, Redial};
pub use standalone::{Discovery, Standalone};
pub use tls::trust;
