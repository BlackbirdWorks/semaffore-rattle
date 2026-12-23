//! The standalone client over one or more addresses: the primary is the node that says so.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use sr_resp::{ServerError, Value};
use sr_rt::{Handle, Timer};

use super::{ClientError, Connection, Pipeline, Redial, Settings};

/// How the primary of the addresses is found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discovery {
    /// Each node is asked for its role (`INFO REPLICATION`).
    Ask,
    /// The first address is used as given: a read-only endpoint, or a user who may not run `INFO`.
    Static,
}

/// The nodes of a standalone connection. Dropping it ends their connections.
#[derive(Debug)]
pub struct Standalone {
    primary: Redial,
    replicas: Vec<Redial>,
    turn: AtomicUsize,
}

/// What one address said of itself.
struct Node {
    settings: Settings,
    connection: Connection,
    primary: bool,
}

/// Connects one address and asks for its role.
async fn ask(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    settings: Settings,
) -> Result<Node, ClientError> {
    let connection = Connection::connect(handle, Arc::clone(timer), &settings).await?;
    let mut pipeline = Pipeline::new();
    pipeline.cmd("INFO").arg("REPLICATION");
    let replies = connection.send(&pipeline).await?;
    let primary = match replies.first() {
        Some(Value::Error(text)) => return Err(ClientError::Server(ServerError::parse(text))),
        Some(Value::Bulk(text) | Value::Verbatim { data: text, .. }) => is_primary(text),
        _ => return Err(ClientError::Malformed(None)),
    };
    Ok(Node {
        settings,
        connection,
        primary,
    })
}

fn is_primary(info: &[u8]) -> bool {
    info.split(|byte| *byte == b'\n')
        .any(|line| line.trim_ascii() == b"role:master")
}

/// Why no node is the primary: a refused `INFO` first, then a node that answered, then the first failure.
fn no_primary(answered: bool, mut failures: Vec<ClientError>) -> ClientError {
    let denied = failures
        .iter()
        .position(|error| error.server_error().is_some());
    if let Some(at) = denied {
        return failures.swap_remove(at);
    }
    match failures.into_iter().next() {
        Some(error) if !answered => error,
        _ => ClientError::NoPrimary,
    }
}

impl Standalone {
    /// Connects every address side by side and finds the primary. An address that does not answer is left out when
    /// another one is the primary.
    ///
    /// # Errors
    /// [`ClientError::NoPrimary`] when the nodes that answered are replicas; the refusal of `INFO` to this user; the
    /// error of the first address when none answered.
    pub async fn connect(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        nodes: Vec<Settings>,
        discovery: Discovery,
    ) -> Result<Self, ClientError> {
        match discovery {
            Discovery::Static => {
                let Some(first) = nodes.into_iter().next() else {
                    return Err(ClientError::Connection("no address"));
                };
                let primary = Redial::connect(handle, timer, first).await?;
                Ok(Self::of(primary, Vec::new()))
            }
            Discovery::Ask => Self::discover(handle, &timer, nodes).await,
        }
    }

    async fn discover(
        handle: &Handle,
        timer: &Arc<dyn Timer>,
        nodes: Vec<Settings>,
    ) -> Result<Self, ClientError> {
        let asked = sr_rt::join_all(nodes.into_iter().map(|node| ask(handle, timer, node))).await;
        let mut primary = None;
        let mut replicas = Vec::new();
        let mut failures = Vec::new();
        for answer in asked {
            match answer {
                Ok(node) if node.primary && primary.is_none() => primary = Some(node),
                Ok(node) => replicas.push(node),
                Err(error) => failures.push(error),
            }
        }
        let Some(primary) = primary else {
            let error = no_primary(!replicas.is_empty(), failures);
            for node in replicas {
                node.connection.close().await;
            }
            return Err(error);
        };
        let adopt =
            |node: Node| Redial::adopt(handle, Arc::clone(timer), node.settings, node.connection);
        Ok(Self::of(
            adopt(primary),
            replicas.into_iter().map(adopt).collect(),
        ))
    }

    const fn of(primary: Redial, replicas: Vec<Redial>) -> Self {
        Self {
            primary,
            replicas,
            turn: AtomicUsize::new(0),
        }
    }

    /// The first address as given, dialled with its first request.
    #[must_use]
    pub fn lazy(handle: &Handle, timer: Arc<dyn Timer>, node: Settings) -> Self {
        Self::of(Redial::lazy(handle, timer, node), Vec::new())
    }

    /// One round trip on the primary, as [`Redial::send`].
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn send(&self, pipeline: &Pipeline) -> Result<Vec<Value>, ClientError> {
        self.primary.send(pipeline).await
    }

    /// One round trip of read commands on the replicas in turn, on the primary when there is none.
    ///
    /// # Errors
    /// [`ClientError`].
    pub async fn read_replica(&self, pipeline: &Pipeline) -> Result<Vec<Value>, ClientError> {
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        let replica = turn
            .checked_rem(self.replicas.len())
            .and_then(|at| self.replicas.get(at));
        replica.unwrap_or(&self.primary).send(pipeline).await
    }

    /// Gives up every connection; each is dialled again.
    pub fn renew(&self) {
        self.primary.renew();
        for replica in &self.replicas {
            replica.renew();
        }
    }

    /// Ends every connection and waits for its task.
    pub async fn close(self) {
        self.primary.close().await;
        for replica in self.replicas {
            replica.close().await;
        }
    }
}
