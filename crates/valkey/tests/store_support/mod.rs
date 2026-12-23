//! A store on the scripted server, and the pieces its rows share.
#![allow(dead_code, clippy::unwrap_used, clippy::panic)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_config::{Bootstrap, Connection, ValkeyConnection};
use sr_core::poll::Waiter;
use sr_core::segments::Command;
use sr_core::source::BoxFuture;
use sr_rt::{Handle, Semaphore, Timer};
use sr_valkey::{GlideOptions, ValkeyStore};

pub fn connection(ports: &[u16], extra: &str) -> ValkeyConnection {
    let addresses = ports
        .iter()
        .map(|port| format!("\"127.0.0.1:{port}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [{addresses}]{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

pub async fn store_with(
    handle: &Handle,
    timer: &Arc<dyn Timer>,
    ports: &[u16],
    extra: &str,
    options: &GlideOptions,
) -> ValkeyStore {
    ValkeyStore::connect_with(
        (handle, timer),
        "v",
        &connection(ports, extra),
        options,
        &|_| None,
    )
    .await
    .unwrap()
}

pub fn members(key: &str) -> [Command; 1] {
    [Command::Members {
        key: key.to_owned(),
        ids: vec!["alice".to_owned()],
    }]
}

/// A port that nothing listens on.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The waits of the dial retries, ended by the row.
pub struct Gate {
    ticks: Semaphore,
    waits: AtomicUsize,
}

impl Gate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ticks: Semaphore::new(0),
            waits: AtomicUsize::new(0),
        })
    }

    pub fn waits(&self) -> usize {
        self.waits.load(Ordering::SeqCst)
    }

    pub fn tick(&self) {
        self.ticks.add_permits(1);
    }
}

impl Waiter for Gate {
    fn wait(&self, _delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.waits.fetch_add(1, Ordering::SeqCst);
            if let Ok(permit) = self.ticks.acquire().await {
                permit.forget();
            }
        })
    }
}
