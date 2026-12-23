//! Which client a connection needs, found as semaphore's library (`valkey-go` `NewClient`) finds it: unless one client
//! is forced, the server is asked for its cluster slots when the connection is dialled.

use sr_config::ValkeyConnection;
use sr_log::{Logger, Value as Field};
use sr_resp::{ServerError, Value};

use crate::client::{ClientError, Pipeline, Standalone};
use crate::link::{Client, Link};
use crate::options::GlideOptions;

const TARGET: &str = "semaffore_valkey::topology";

/// The client a connection is made with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Topology {
    /// The standalone client, no question asked.
    Single,
    /// The cluster client.
    Cluster,
    /// Ask the server.
    Detect,
}

impl Topology {
    /// The code's `cluster` forces the cluster client; else `forceSingleClient`, a read-only endpoint and a read
    /// strategy of the code (several addresses are then a primary and its replicas) force the standalone one.
    #[must_use]
    pub const fn of(conn: &ValkeyConnection, options: &GlideOptions) -> Self {
        if options.cluster {
            Self::Cluster
        } else if conn.force_single_client
            || options.read_only_endpoint
            || options.read_from.is_some()
        {
            Self::Single
        } else {
            Self::Detect
        }
    }
}

/// Is the reply of `CLUSTER SLOTS` the one of a server that is no cluster for this connection (semaphore falls back to
/// one client on a text that holds `CLUSTER` or says the command is not allowed)? A transport error is not.
fn says_no_cluster(err: &ClientError) -> bool {
    let Some(reply) = err.server_error() else {
        return false;
    };
    let message = reply.message();
    reply.code().is_some_and(|code| {
        code.contains("CLUSTER")
            || message.to_ascii_uppercase().contains("CLUSTER")
            || message.contains("command is not allowed")
    })
}

async fn ask_slots(client: &Standalone) -> Result<bool, ClientError> {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("CLUSTER").arg("SLOTS");
    let replies = client.send(&pipeline).await?;
    match replies.first() {
        Some(Value::Error(text)) => Err(ClientError::Server(ServerError::parse(text))),
        // the slots are a list; a server that answers anything else has none
        first => Ok(matches!(first, Some(Value::Array(_)))),
    }
}

/// Asks the node at one address for the cluster slots, on a client of its own.
async fn slots(link: &Link, address: &(String, u16)) -> Result<bool, ClientError> {
    let one = Link {
        addresses: vec![address.clone()],
        // a cluster refuses a `SELECT` at the connect, so the question is asked in the first database
        db: 0,
        ..link.clone()
    };
    let client = match one.standalone().await {
        // a replica has no primary to find: the address is then trusted as given. Only then: that way of connecting
        // tells a refused login as a timeout.
        Err(ClientError::NoPrimary) => {
            let replica = Link {
                read_only_endpoint: true,
                ..one
            };
            replica.standalone().await?
        }
        other => other?,
    };
    let answer = ask_slots(&client).await;
    client.close().await;
    answer
}

/// Is the server a cluster? The addresses are asked in turn until one answers.
///
/// # Errors
/// The error of the last address when none answered; the server's own reply when several addresses are given and they
/// are no cluster, as semaphore's client is then never made.
async fn is_cluster(link: &Link) -> Result<bool, ClientError> {
    let mut last = ClientError::Connection("no address");
    for address in &link.addresses {
        match slots(link, address).await {
            Ok(cluster) => return Ok(cluster),
            Err(err) if says_no_cluster(&err) && link.addresses.len() == 1 => return Ok(false),
            Err(err) => last = err,
        }
    }
    Err(last)
}

/// Makes the client of the topology, connected.
///
/// # Errors
/// [`ClientError`]; a database number on a cluster, which the relay does not select.
pub async fn connect(
    link: &Link,
    topology: Topology,
    name: &str,
    log: &Logger,
) -> Result<Client, ClientError> {
    let cluster = match topology {
        Topology::Single => false,
        Topology::Cluster => true,
        Topology::Detect => is_cluster(link).await?,
    };
    if !cluster {
        return link.standalone().await.map(Client::Standalone);
    }
    if link.db != 0 {
        log.at(TARGET).warn(
            "the valkey server is a cluster: a database number (db) is not supported, the connection is not made",
            &[("connection", Field::display(name))],
        );
        return Err(ClientError::Server(ServerError::parse(
            b"ERR SELECT is not allowed in cluster mode",
        )));
    }
    link.cluster(false).await.map(Client::Cluster)
}
