//! A relay over flag files: bootstrap file, loader and the real routes on a port of the kernel's choice.

use std::sync::Arc;
use std::time::Duration;

use sr_core::loader::Loader;
use sr_core::state::{Registry, Status};
use sr_eval::Clock;
use sr_http::listen::{serve, Env, Limits, Server, Stats};
use sr_http::server::{router, AppState};
use sr_http::service::Service;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::net::TcpListener;
use sr_rt::{oneshot, Handle, JoinHandle};
use sr_time::Timestamp;

use crate::common::{exchange, free_port, parts, wiring, TempDir};

pub const FLAGS_A: &str = include_str!("../fixtures/flags-a.yaml");
pub const TENANT: &str = "dGVuYW50LWtleQ==";

/// A secret-looking value is kept base64 encoded and decoded where it is used.
pub fn decode(text: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard.decode(text).unwrap();
    String::from_utf8(bytes).unwrap()
}

/// The clock of the fixtures of semaphore.
struct FixtureClock;

impl Clock for FixtureClock {
    fn now(&self) -> Timestamp {
        "2025-06-15T12:00:00Z".parse().unwrap()
    }
}

/// The flag set file of the tenant: one flag file, one API key.
pub fn tenant_set() -> String {
    format!(
        "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags-a.yaml\n",
        decode(TENANT)
    )
}

/// The files of the standard rig.
pub fn standard_files() -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/tenant.yaml", tenant_set()),
        ("flags-a.yaml", FLAGS_A.to_owned()),
    ]
}

pub fn write(dir: &TempDir, path: &str, text: &str) {
    let target = dir.path().join(path);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(target, text).unwrap();
}

/// The rig without the server: files written, loader built, nothing run.
pub struct Prepared {
    pub dir: TempDir,
    pub loader: Loader,
    pub registry: Arc<Registry>,
    pub status: Arc<Status>,
    pub sink: Capture,
    state: AppState,
}

/// The files (path below the root, text) and what is added to the bootstrap file.
pub async fn prepare(handle: &Handle, files: &[(&str, String)], extra: &str) -> Prepared {
    let dir = TempDir::new();
    for (path, text) in files {
        write(&dir, path, text);
    }
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{}\"}}\n{extra}",
        dir.path().display(),
        free_port()
    );
    let parts = parts(handle, &yaml).await;
    let sink = Capture::default();
    let log = Logger::new(Format::Text, Level::Info, Arc::new(sink.clone()));
    let registry = Arc::new(Registry::new().with_logger(log));
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        handle,
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    let state = AppState {
        registry: Arc::clone(&registry),
        status: Arc::clone(&status),
        clock: Arc::new(FixtureClock),
        settings: Arc::new(parts.settings),
    };
    Prepared {
        dir,
        loader,
        registry,
        status,
        sink,
        state,
    }
}

/// A listener on a port of the kernel's choice.
pub struct Served {
    pub address: String,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Served {
    pub fn start(handle: &Handle, service: Arc<dyn Service>) -> Self {
        let socket = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 128).unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let server = Server {
            socket,
            service,
            tls: None,
            limits: Limits::api(false, Duration::from_secs(5)),
        };
        let env = Env {
            handle: handle.clone(),
            timer: wiring(handle).timer,
            log: Logger::disabled(),
            stats: Arc::new(Stats::default()),
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let task = handle.spawn(async move {
            serve(server, env, async move {
                let _ = stopped.await;
            })
            .await;
        });
        Self {
            address,
            stop,
            task,
        }
    }

    pub async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }

    /// One request with `headers` (each line ending in CR LF) and a body.
    pub fn send(&self, method: &str, path: &str, headers: &str, body: &str) -> Answer {
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let text = exchange(&self.address, &request);
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap_or_else(|| panic!("no status: {text:?}"));
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        Answer {
            status,
            head: head.to_owned(),
            body: body.to_owned(),
        }
    }
}

/// A served rig.
pub struct Rig {
    pub dir: TempDir,
    pub loader: Loader,
    pub registry: Arc<Registry>,
    pub sink: Capture,
    pub main: Served,
}

impl Prepared {
    /// What the routes of this rig answer from.
    pub fn state(&self) -> AppState {
        self.state.clone()
    }

    /// Serve the routes; no pass has run unless the caller ran one.
    pub fn serve(self, handle: &Handle) -> Rig {
        Rig {
            main: Served::start(handle, Arc::new(router(self.state))),
            dir: self.dir,
            loader: self.loader,
            registry: self.registry,
            sink: self.sink,
        }
    }
}

/// A relay after one loader pass.
pub async fn start(handle: &Handle, files: &[(&str, String)], extra: &str) -> Rig {
    let mut prepared = prepare(handle, files, extra).await;
    prepared.loader.pass().await;
    prepared.serve(handle)
}

/// The status, head and body of one answer.
pub struct Answer {
    pub status: u16,
    pub head: String,
    pub body: String,
}

impl Rig {
    pub async fn stop(self) {
        self.main.stop().await;
    }

    pub fn send(&self, method: &str, path: &str, headers: &str, body: &str) -> Answer {
        self.main.send(method, path, headers, body)
    }
}

impl Answer {
    /// Every value of the header `name`, joined as a list; none when the answer has no such header.
    pub fn header(&self, name: &str) -> Option<String> {
        let values: Vec<&str> = self
            .head
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .filter(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
            .collect();
        (!values.is_empty()).then(|| values.join(", "))
    }
}

/// The flag keys of the flag set of the base64 encoded API key.
pub fn flags_of(rig: &Rig, key: &str) -> Vec<String> {
    rig.registry
        .load()
        .resolve(&decode(key))
        .map_or_else(Vec::new, |set| set.flags.keys().cloned().collect())
}
