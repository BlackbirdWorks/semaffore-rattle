//! What the relay-level Valkey rows share. They run against real Valkey 9.1 servers named by the environment, gated
//! as the rows of the valkey crate are (every address is `127.0.0.1:<port>`); a row whose variable is unset says so
//! and does nothing:
//!
//! - `SR_VALKEY_ADDR`: a standalone primary the rows may empty;
//! - `SR_VALKEY_REPLICA`: its read-only replica;
//! - `SR_VALKEY_CLUSTER=127.0.0.1:<port>,...`: the three primaries of a cluster the rows may empty, in slot order;
//! - `SR_VALKEY_CLUSTER_LAST_ID`: the container of the last primary, which a row stops or pauses.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use semaffore::wire::from_bootstrap;
use sr_config::Bootstrap;
use sr_core::flush::Flusher;
use sr_core::loader::Loader;
use sr_core::state::{Registry, Status};
use sr_core::trace::SharedTracer;
use sr_eval::Clock;
use sr_http::server::{router, AppState};
use sr_http::traced::Traced;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{Handle, ThreadTimer, Timer};
use sr_time::Timestamp;
use sr_valkey::client::{Connection, Pipeline, Settings};

use crate::common::{free_port, wiring, TempDir, BOUND};
use crate::rig::{Answer, Served};

pub const ADDRESS: &str = "SR_VALKEY_ADDR";
pub const REPLICA: &str = "SR_VALKEY_REPLICA";
pub const CLUSTER: &str = "SR_VALKEY_CLUSTER";
pub const CLUSTER_LAST_ID: &str = "SR_VALKEY_CLUSTER_LAST_ID";

/// The ports the variable names, `None` (with a line that says so) when it names none.
pub fn ports(variable: &str) -> Option<Vec<u16>> {
    let ports = std::env::var(variable).ok().and_then(|list| {
        list.split(',')
            .map(|a| a.strip_prefix("127.0.0.1:")?.parse::<u16>().ok())
            .collect::<Option<Vec<_>>>()
    });
    if ports.is_none() {
        eprintln!("skipped: set {variable}=127.0.0.1:<port> to run against a real Valkey");
    }
    ports
}

pub fn port(variable: &str) -> Option<u16> {
    ports(variable).map(|ports| ports[0])
}

/// The named variable's value, `None` (with a line that says so) when it is unset.
pub fn named(variable: &str) -> Option<String> {
    let value = std::env::var(variable).ok();
    if value.is_none() {
        eprintln!("skipped: set {variable} to run against a container the row may stop");
    }
    value
}

/// Poll the condition until it holds or the bound is over.
pub async fn eventually<F: Future<Output = bool>>(mut done: impl FnMut() -> F) -> bool {
    let timer = ThreadTimer::new().unwrap();
    let began = Instant::now();
    while began.elapsed() < BOUND * 2 {
        if done().await {
            return true;
        }
        timer
            .sleep_until(timer.now() + std::time::Duration::from_millis(20))
            .await;
    }
    false
}

/// A reply as `valkey-cli` prints it.
fn printed(value: &sr_resp::Value) -> String {
    use sr_resp::Value as Resp;
    match value {
        Resp::Simple(bytes) | Resp::Bulk(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Resp::Integer(n) => n.to_string(),
        Resp::Double(n) => n.to_string(),
        Resp::Array(items) | Resp::Set(items) => {
            items.iter().map(printed).collect::<Vec<_>>().join("\n")
        }
        Resp::Verbatim { data, .. } => String::from_utf8_lossy(data).into_owned(),
        Resp::Map(pairs) => pairs
            .iter()
            .flat_map(|(key, value)| [printed(key), printed(value)])
            .collect::<Vec<_>>()
            .join("\n"),
        Resp::Null => String::new(),
        Resp::Error(text) => String::from_utf8_lossy(text).into_owned(),
        other => format!("{other:?}"),
    }
}

/// The row's own connection to one server, in the place of `valkey-cli`.
pub struct Server {
    handle: Handle,
    timer: Arc<dyn Timer>,
    pub port: u16,
}

impl Server {
    #[must_use]
    pub fn at(handle: &Handle, port: u16) -> Self {
        Self {
            handle: handle.clone(),
            timer: Arc::new(ThreadTimer::new().unwrap()),
            port,
        }
    }

    /// The server emptied, its counters and its default user as new, no other user.
    pub async fn fresh(handle: &Handle, port: u16) -> Self {
        let server = Self::at(handle, port);
        server.reset().await;
        server
    }

    pub async fn reset(&self) {
        self.cli(&[
            "ACL", "SETUSER", "default", "on", "nopass", "~*", "&*", "+@all",
        ])
        .await;
        self.cli(&["ACL", "DELUSER", "reader", "noinfo", "noboth"])
            .await;
        self.cli(&["FLUSHALL"]).await;
        self.cli(&["CONFIG", "SET", "slowlog-log-slower-than", "10000"])
            .await;
        self.cli(&["SLOWLOG", "RESET"]).await;
        self.cli(&["CONFIG", "RESETSTAT"]).await;
    }

    #[must_use]
    pub fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    async fn connect(&self) -> Result<Connection, String> {
        let settings = Settings::new("127.0.0.1".to_owned(), self.port);
        Connection::connect(&self.handle, Arc::clone(&self.timer), &settings)
            .await
            .map_err(|error| format!("{error:?}"))
    }

    /// Whether the server takes a connection.
    pub async fn answers(&self) -> bool {
        match self.connect().await {
            Ok(connection) => {
                connection.close().await;
                true
            }
            Err(_) => false,
        }
    }

    /// One command; `-c` as the first word follows one `MOVED`, as `valkey-cli -c` does.
    pub async fn cli(&self, words: &[&str]) -> String {
        let (follow, words) = match words.split_first() {
            Some((&"-c", rest)) => (true, rest),
            _ => (false, words),
        };
        let connection = self.connect().await.unwrap();
        let mut pipeline = Pipeline::new();
        pipeline.cmd(words[0]);
        for word in &words[1..] {
            pipeline.arg(word);
        }
        let replies = connection.send(&pipeline).await.unwrap();
        connection.close().await;
        let reply = replies.iter().map(printed).collect::<Vec<_>>().join("\n");
        let moved = follow && reply.contains("MOVED ");
        let target = moved.then(|| {
            let after = reply.rsplit("127.0.0.1:").next().unwrap();
            after
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse::<u16>()
                .unwrap()
        });
        match target {
            Some(port) => {
                let other = Self::at(&self.handle, port);
                Box::pin(other.cli(words)).await
            }
            None => reply,
        }
    }

    /// Calls the server has counted for a command (`INFO commandstats`).
    pub async fn calls(&self, command: &str) -> u64 {
        self.stat(command, "calls=").await
    }

    /// Calls of a command that the server rejected (for example by the ACL).
    pub async fn rejected(&self, command: &str) -> u64 {
        self.stat(command, "rejected_calls=").await
    }

    async fn stat(&self, command: &str, field: &str) -> u64 {
        let info = self.cli(&["INFO", "commandstats"]).await;
        let prefix = format!("cmdstat_{command}:");
        info.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(|rest| {
                rest.split(',')
                    .find_map(|part| part.strip_prefix(field)?.trim().parse().ok())
            })
            .unwrap_or(0)
    }
}

/// The container of a row, stopped or paused while the value lives and brought back on drop.
pub struct Away {
    id: String,
    back: &'static str,
}

fn docker(args: &[&str]) {
    let out = std::process::Command::new("docker")
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "docker {} failed", args[0]);
}

impl Away {
    #[must_use]
    pub fn stop(id: &str) -> Self {
        docker(&["stop", "-t", "0", id]);
        Self {
            id: id.to_owned(),
            back: "start",
        }
    }

    #[must_use]
    pub fn pause(id: &str) -> Self {
        docker(&["pause", id]);
        Self {
            id: id.to_owned(),
            back: "unpause",
        }
    }
}

impl Drop for Away {
    fn drop(&mut self) {
        docker(&[self.back, &self.id]);
    }
}

/// Every node of a cluster answers and says it is whole.
pub async fn cluster_is_whole(nodes: &[Server]) {
    let whole = eventually(|| async {
        for node in nodes {
            if !node.answers().await
                || !node
                    .cli(&["CLUSTER", "INFO"])
                    .await
                    .contains("cluster_state:ok")
            {
                return false;
            }
        }
        true
    })
    .await;
    assert!(whole, "cluster not ok");
}

/// The nodes of the cluster, whole and emptied.
pub async fn cluster(handle: &Handle, ports: &[u16]) -> Vec<Server> {
    let nodes: Vec<Server> = ports.iter().map(|&p| Server::at(handle, p)).collect();
    cluster_is_whole(&nodes).await;
    for node in &nodes {
        node.reset().await;
    }
    nodes
}

struct Fixed(i64);

impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(self.0).unwrap()
    }
}

/// A relay in process over files and the connections of the row, with its real routes on a port of the kernel's
/// choice.
pub struct Relay {
    pub dir: TempDir,
    pub main: Served,
    pub loader: Loader,
    pub registry: Arc<Registry>,
    pub flusher: Option<Arc<Flusher>>,
    pub stores: BTreeMap<String, Arc<dyn sr_core::segments::Store>>,
    pub log: Capture,
}

/// What a relay is made of: the files of the folder, the YAML of the connection `name`, more top-level blocks, and the
/// instant of the answers.
pub struct Setup<'a> {
    pub files: Vec<(&'a str, String)>,
    pub connections: String,
    pub more: String,
    pub at: i64,
}

/// 2025-06-15T12:00:00Z, the clock of the fixtures.
pub const FIXTURE_AT: i64 = 1_749_988_800;

impl Relay {
    /// Wiring, one loader pass, then the routes.
    pub async fn start(handle: &Handle, setup: Setup<'_>) -> Self {
        Self::traced(handle, setup, None).await
    }

    /// [`Relay::start`], with a server span around every request on `tracer`.
    pub async fn traced(handle: &Handle, setup: Setup<'_>, tracer: Option<SharedTracer>) -> Self {
        let dir = TempDir::new();
        for (path, text) in &setup.files {
            crate::rig::write(&dir, path, text);
        }
        let yaml = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  {}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{}\"}}\n{}",
            dir.path().display(),
            setup.connections,
            free_port(),
            setup.more
        );
        let log = Capture::default();
        let logger = Logger::new(Format::Text, Level::Info, Arc::new(log.clone()));
        let mut given = wiring(handle);
        given.log = logger.clone();
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let parts = from_bootstrap(&given, &bootstrap, &|_| None, None)
            .await
            .unwrap();
        let registry = Arc::new(Registry::new().with_logger(logger));
        let status = Arc::new(Status::new());
        let stores = parts.segment_setup.stores.clone();
        let mut loader = Loader::new(
            handle,
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_segments(parts.segment_setup);
        loader.pass().await;
        let state = AppState {
            registry: Arc::clone(&registry),
            status,
            clock: Arc::new(Fixed(setup.at)),
            settings: Arc::new(parts.settings),
        };
        let routes = router(state);
        let main = match tracer {
            Some(tracer) => Served::start(handle, Arc::new(Traced::new(routes, tracer))),
            None => Served::start(handle, Arc::new(routes)),
        };
        Self {
            dir,
            main,
            loader,
            registry,
            flusher: parts.flusher,
            stores,
            log,
        }
    }

    pub fn post(&self, path: &str, headers: &str, body: &str) -> Answer {
        let headers = format!("Content-Type: application/json\r\n{headers}");
        self.main.send("POST", path, &headers, body)
    }

    /// The listener, the loader and the stores are gone when this returns.
    pub async fn stop(self) {
        self.main.stop().await;
    }
}

/// A waiter that never waits: the retry waits of the flusher are not what a row is about.
pub struct NoWait;

impl sr_core::poll::Waiter for NoWait {
    fn wait(&self, _: std::time::Duration) -> sr_core::source::BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}
