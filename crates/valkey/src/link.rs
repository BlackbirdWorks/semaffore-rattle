//! What a client is made from, and the client.

use std::sync::Arc;
use std::time::Duration;

use sr_rt::{Handle, Timer};
use sr_tls::RustlsClient;

use crate::client::{
    ClientError, Cluster, ClusterSettings, Credentials, Discovery, Settings, Standalone,
};
use crate::options::ReadFrom;

/// What a client is made from.
#[derive(Clone)]
pub struct Link {
    /// The runtime the client's tasks run on.
    pub handle: Handle,
    /// The timer of the client's waits.
    pub timer: Arc<dyn Timer>,
    /// The addresses of the connection, as host and port.
    pub addresses: Vec<(String, u16)>,
    /// Where reads go.
    pub read_from: ReadFrom,
    /// The bound of one request.
    pub io_timeout: Duration,
    /// The bound of one connect.
    pub connect_timeout: Duration,
    /// How long the keepalive's `PING` waits for its reply (valkey-go's `ConnWriteTimeout`).
    pub write_timeout: Duration,
    /// Set when TLS is on.
    pub tls: Option<Arc<RustlsClient>>,
    /// The login, none without a password.
    pub credentials: Option<Credentials>,
    /// The database of a standalone server.
    pub db: i64,
    /// The address is trusted as given, with no primary asked for.
    pub read_only_endpoint: bool,
}

/// The client a connection is made with.
pub enum Client {
    /// The primary of the addresses, and its replicas.
    Standalone(Standalone),
    /// The nodes of a cluster.
    Cluster(Cluster),
}

impl Client {
    /// Ends every task and connection of the client and waits for them.
    pub async fn close(self) {
        match self {
            Self::Standalone(client) => client.close().await,
            Self::Cluster(client) => client.close().await,
        }
    }
}

/// Did the server refuse `INFO` to this user at the connect?
fn is_info_refused(err: &ClientError) -> bool {
    err.server_error()
        .is_some_and(|reply| reply.is_denied() && reply.named_command().as_deref() == Some("info"))
}

impl Link {
    fn node(&self, host: String, port: u16) -> Settings {
        let mut settings = Settings::new(host, port);
        settings.tls.clone_from(&self.tls);
        settings.credentials.clone_from(&self.credentials);
        settings.db = self.db;
        settings.connect_timeout = self.connect_timeout;
        settings.io_timeout = self.io_timeout;
        settings.write_timeout = self.write_timeout;
        settings
    }

    async fn standalone_by(&self, discovery: Discovery) -> Result<Standalone, ClientError> {
        let nodes = self
            .addresses
            .iter()
            .map(|(host, port)| self.node(host.clone(), *port))
            .collect();
        Standalone::connect(&self.handle, Arc::clone(&self.timer), nodes, discovery).await
    }

    /// The standalone client, connected.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn standalone(&self) -> Result<Standalone, ClientError> {
        if self.addresses.is_empty() {
            return Err(ClientError::Connection("no address"));
        }
        if self.read_only_endpoint {
            return self.standalone_by(Discovery::Static).await;
        }
        match self.standalone_by(Discovery::Ask).await {
            // the client looks for the primary with `INFO REPLICATION`, which the user may not run; semaphore asks
            // nothing of the kind, so the one address is trusted as given
            Err(err) if self.addresses.len() == 1 && is_info_refused(&err) => {
                self.standalone_by(Discovery::Static).await
            }
            other => other,
        }
    }

    /// The cluster client; `lazy` connects a node with its first request.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn cluster(&self, lazy: bool) -> Result<Cluster, ClientError> {
        let Some((host, port)) = self.addresses.first() else {
            return Err(ClientError::Connection("no address"));
        };
        let settings = ClusterSettings {
            seeds: self.addresses.clone(),
            node: self.node(host.clone(), *port),
            lazy,
        };
        Cluster::connect(&self.handle, Arc::clone(&self.timer), settings).await
    }
}
