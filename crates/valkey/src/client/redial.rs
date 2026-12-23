//! The connection to one server, dialled again after it is lost.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_resp::Value;
use sr_rt::{watch, Handle, JoinHandle, Notify, Timer};

use super::{ClientError, Connection, Pipeline, Settings};

/// The wait before the `n`th dial after a loss, from 0, of every connection to a standalone server or a cluster node:
/// GLIDE's `factor * base^n` of semaffore's reconnect strategy (25 ms, base 2, three steps, then the last one for
/// good), without its jitter.
#[must_use]
pub const fn reconnect_wait(n: u32) -> Duration {
    match n {
        0 => Duration::from_millis(50),
        1 => Duration::from_millis(100),
        _ => Duration::from_millis(200),
    }
}

struct Shared {
    current: watch::Sender<Option<Arc<Connection>>>,
    /// The first request of a lazy client.
    demand: Notify,
    redials: AtomicU64,
}

/// One server and the task that owns its connection. A request that finds no connection waits for one, within the I/O
/// timeout; a request that was sent is never sent again. Dropping the value ends the task and the connection.
pub struct Redial {
    shared: Arc<Shared>,
    timer: Arc<dyn Timer>,
    io_timeout: Duration,
    task: JoinHandle<()>,
}

/// What the task dials with.
struct Dialler {
    handle: Handle,
    timer: Arc<dyn Timer>,
    settings: Settings,
    shared: Arc<Shared>,
}

impl Redial {
    /// A client that is connected when it is returned.
    ///
    /// # Errors
    /// [`ClientError`] of the first connect.
    pub async fn connect(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        settings: Settings,
    ) -> Result<Self, ClientError> {
        let first = Connection::connect(handle, Arc::clone(&timer), &settings).await?;
        Ok(Self::start(handle, timer, settings, Some(Arc::new(first))))
    }

    /// A client over a connection that is made already.
    pub(super) fn adopt(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        settings: Settings,
        connection: Connection,
    ) -> Self {
        Self::start(handle, timer, settings, Some(Arc::new(connection)))
    }

    /// A client that dials with its first request.
    #[must_use]
    pub fn lazy(handle: &Handle, timer: Arc<dyn Timer>, settings: Settings) -> Self {
        Self::start(handle, timer, settings, None)
    }

    fn start(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        settings: Settings,
        first: Option<Arc<Connection>>,
    ) -> Self {
        let shared = Arc::new(Shared {
            current: watch::channel(first.clone()).0,
            demand: Notify::new(),
            redials: AtomicU64::new(0),
        });
        let io_timeout = settings.io_timeout;
        let dialler = Dialler {
            handle: handle.clone(),
            timer: Arc::clone(&timer),
            settings,
            shared: Arc::clone(&shared),
        };
        Self {
            shared,
            timer,
            io_timeout,
            task: handle.spawn(dialler.run(first)),
        }
    }

    /// One round trip, as [`Connection::send`], on the connection there is or the next one.
    ///
    /// # Errors
    /// [`ClientError`]; [`ClientError::Timeout`] when no connection came in time.
    pub async fn send(&self, pipeline: &Pipeline) -> Result<Vec<Value>, ClientError> {
        let exchange = async {
            let mut current = self.shared.current.subscribe();
            loop {
                let connection = self.shared.current.borrow();
                if let Some(connection) = connection.as_ref() {
                    if !connection.is_broken() {
                        return connection.send(pipeline).await;
                    }
                }
                drop(connection);
                self.shared.demand.notify_one();
                if current.changed().await.is_err() {
                    return Err(ClientError::Connection("closed"));
                }
            }
        };
        sr_rt::timeout(&*self.timer, self.io_timeout, exchange)
            .await
            .map_err(|_| ClientError::Timeout)?
    }

    /// Gives up the connection there is: a server that says nothing is only left by dialling it again.
    pub fn renew(&self) {
        if let Some(connection) = self.shared.current.borrow().as_ref() {
            connection.abandon();
        }
    }

    /// How many connections have been lost.
    #[must_use]
    pub fn redials(&self) -> u64 {
        self.shared.redials.load(Ordering::Relaxed)
    }

    /// Ends the task and waits for it; the connection closes with its last user.
    pub async fn close(self) {
        self.task.abort();
        // an aborted task answers with a join error, which says nothing new
        let _ = self.task.await;
        drop(self.shared.current.send_replace(None));
    }
}

impl std::fmt::Debug for Redial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Redial")
    }
}

impl Dialler {
    /// Ends only when aborted.
    async fn run(self, mut connection: Option<Arc<Connection>>) {
        if connection.is_none() {
            self.shared.demand.notified().await;
        }
        let mut failures = 0_u32;
        loop {
            if let Some(lost) = connection.take() {
                lost.broken().await;
                drop(self.shared.current.send_replace(None));
                self.shared.redials.fetch_add(1, Ordering::Relaxed);
                failures = 0;
                sr_rt::sleep(&*self.timer, reconnect_wait(failures)).await;
            }
            let dialled =
                Connection::connect(&self.handle, Arc::clone(&self.timer), &self.settings).await;
            if let Ok(made) = dialled {
                let made = Arc::new(made);
                drop(self.shared.current.send_replace(Some(Arc::clone(&made))));
                connection = Some(made);
            } else {
                failures = failures.saturating_add(1);
                sr_rt::sleep(&*self.timer, reconnect_wait(failures)).await;
            }
        }
    }
}
