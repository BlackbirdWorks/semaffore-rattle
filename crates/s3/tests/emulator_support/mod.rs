//! What the emulator rows write their objects with, the rig of a loader over the bucket, and the proxies that fail.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_awscreds::{SystemClock, WallClock};
use sr_core::loader::{Loader, LoaderConfig, PassReport, SetSource};
use sr_core::source::Source;
use sr_core::state::{Registry, Status};
use sr_httpclient::HttpClient;
use sr_rt::{ThreadTimer, Timer};
use sr_s3::{client_config, S3Source, S3Stats};
use sr_sigv4::{sign, Credentials, Payload, Request, Scope};
use sr_tls::RustlsClient;

use crate::common::{connection, World};

/// The word that names the tenants of the flag sets.
pub const TENANT_KEY: &str = "tenant-key-word";
/// `emulator-secret-word-9f2c`.
const SECRET: &str = "ZW11bGF0b3Itc2VjcmV0LXdvcmQtOWYyYw==";
const VARIABLE: &str = "SEMAFFORE_S3_EMULATOR";

pub fn secret() -> String {
    String::from_utf8(
        sr_crypto::base64::Encoding::Standard
            .decode(SECRET)
            .expect("base64"),
    )
    .expect("utf-8")
}

/// The address of the emulator; without one the row is skipped, and says so past the capture of the harness.
pub fn emulator() -> Option<String> {
    let found = std::env::var(VARIABLE)
        .ok()
        .filter(|address| !address.is_empty());
    if found.is_none() {
        writeln!(
            std::io::stderr(),
            "skipped: set {VARIABLE}=127.0.0.1:<port> to run against gopherstack 1.10.4"
        )
        .expect("stderr");
    }
    found
}

pub fn flags(value: i64) -> Vec<u8> {
    format!("f:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
        .into_bytes()
}

pub fn set_file(index: usize, flag_file: &str) -> Vec<u8> {
    format!("name: s{index}\napiKeys: [{TENANT_KEY}-{index}]\nflags:\n  - key: {flag_file}\n")
        .into_bytes()
}

/// A bucket of its own on the emulator, written with requests signed here.
pub struct Admin {
    address: String,
    bucket: String,
    pub world: World,
    timer: Arc<ThreadTimer>,
}

impl Admin {
    pub fn new(address: &str, tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let at = std::time::UNIX_EPOCH.elapsed().expect("time").as_millis();
        let bucket = format!(
            "{tag}-{}-{at}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::AcqRel)
        );
        let world = World::new();
        let admin = Self {
            address: address.to_owned(),
            bucket,
            world,
            timer: Arc::new(ThreadTimer::new().expect("timer")),
        };
        admin.send("PUT", "", b"");
        admin
    }

    /// Written by hand on a connection of its own, so that nothing of the client under test is shared.
    fn send(&self, method: &str, key: &str, body: &[u8]) {
        let slash = if key.is_empty() { "" } else { "/" };
        let path = format!("/{}{slash}{key}", self.bucket);
        let secret = secret();
        let keys = Credentials::new("emulator", &secret, None).expect("keys");
        let signed = sign(
            &keys,
            &Scope {
                region: "us-east-1",
                service: "s3",
            },
            SystemClock.now(),
            &Request {
                method,
                path: &path,
                query: &[],
                headers: &[("host", &self.address)],
                payload: Payload::Bytes(body),
            },
        )
        .expect("sign");
        let mut head = format!(
            "{method} {} HTTP/1.1\r\nhost: {}\r\nconnection: close\r\ncontent-length: {}\r\n\
             authorization: {}\r\n",
            signed.path,
            self.address,
            body.len(),
            signed.authorization
        );
        for (name, value) in &signed.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        let mut stream = TcpStream::connect(&self.address).expect("emulator");
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .expect("timeout");
        stream.write_all(head.as_bytes()).expect("head");
        stream.write_all(body).expect("body");
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).expect("answer");
        let answer = String::from_utf8_lossy(&answer);
        assert!(
            answer.starts_with("HTTP/1.1 2"),
            "{method} {key:?}: {answer}"
        );
    }

    pub fn put(&self, key: &str, body: &[u8]) {
        self.send("PUT", key, body);
    }

    pub fn delete(&self, key: &str) {
        self.send("DELETE", key, b"");
    }

    /// `sets` flag set files with one flag file each.
    pub fn seed(&self, sets: usize) {
        for index in 0..sets {
            let file = format!("flags/f{index}.yaml");
            self.put(&format!("sets/s{index}.yaml"), &set_file(index, &file));
            self.put(&file, &flags(i64::try_from(index).expect("index")));
        }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    fn source_at(&self, endpoint: &str, extra: &str) -> S3Source {
        let settings = format!(
            "    credentials:\n      type: static\n      accessKeyId: {{fromEnv: ID}}\n      \
             secretAccessKey: {{fromEnv: SIGNING}}\n{extra}"
        );
        let mut block = connection(endpoint, &settings);
        block.bucket = Some(self.bucket.clone());
        let mut context = self.world.context(&block);
        // a real server: its deadlines need a clock that runs
        let timer: Arc<dyn Timer> = self.timer.clone();
        context.http = Arc::new(HttpClient::<RustlsClient>::new(
            self.world.rt.handle(),
            timer.clone(),
            None,
            client_config(&block),
        ));
        context.timer = timer;
        context.clock = Arc::new(SystemClock);
        let secret = secret();
        let var = move |name: &str| match name {
            "ID" => Some("emulator".to_owned()),
            _ => Some(secret.clone()),
        };
        self.world
            .rt
            .block_on(S3Source::connect(
                "store",
                &block,
                &var,
                &self.world.rt.handle(),
                context,
            ))
            .expect("source")
    }

    pub fn source(&self, extra: &str) -> S3Source {
        self.source_at(&self.endpoint(), extra)
    }

    /// No task is left, and no descriptor of a source that was dropped.
    pub fn settled(&self) {
        assert_eq!(self.world.rt.alive_tasks(), 0, "tasks left");
        assert_eq!(
            self.world.rt.handle().registered_fds(),
            0,
            "descriptors left"
        );
    }
}

/// A loader over the bucket, as the relay wires one.
pub struct Rig {
    pub loader: Loader,
    registry: Arc<Registry>,
    pub status: Arc<Status>,
    pub stats: Arc<S3Stats>,
    pub log: sr_log::Capture,
}

impl Rig {
    pub fn new(admin: &Admin, page: usize, extra: &str) -> Self {
        Self::at(admin, &admin.endpoint(), page, extra)
    }

    pub fn at(admin: &Admin, endpoint: &str, page: usize, extra: &str) -> Self {
        Self::sources(admin, endpoint, page, extra, "sets/")
    }

    pub fn sources(admin: &Admin, endpoint: &str, page: usize, extra: &str, prefix: &str) -> Self {
        let source = admin.source_at(endpoint, extra).with_page_size(page);
        let stats = source.stats();
        let log = sr_log::Capture::default();
        let registry = Arc::new(Registry::new().with_logger(sr_log::Logger::new(
            sr_log::Format::Text,
            sr_log::Level::Info,
            Arc::new(log.clone()),
        )));
        let status = Arc::new(Status::new());
        let source: Arc<dyn Source> = Arc::new(source);
        let config = LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources: vec![SetSource {
                connection: "store".to_owned(),
                prefix: Some(prefix.to_owned()),
                key: None,
            }],
            default_set: None,
        };
        let loader = Loader::new(
            &admin.world.rt.handle(),
            config,
            BTreeMap::from([("store".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::clone(&status),
        );
        Self {
            loader,
            registry,
            status,
            stats,
            log,
        }
    }

    pub fn pass(&mut self) -> PassReport {
        sr_rt::block_on(self.loader.pass())
    }

    fn set(&self, index: usize) -> Option<Arc<sr_core::state::FlagSetState>> {
        self.registry
            .load()
            .resolve(&format!("{TENANT_KEY}-{index}"))
    }

    /// The version of the content of a served set.
    pub fn served(&self, index: usize) -> Option<String> {
        self.set(index).map(|set| set.version.clone())
    }

    pub fn names(&self, index: usize) -> Vec<String> {
        self.set(index)
            .map_or_else(Vec::new, |set| set.flags.keys().cloned().collect())
    }

    /// The variation `a` of the flag `f`, the value that [`flags`] writes.
    pub fn variation(&self, index: usize) -> Option<i64> {
        self.set(index)?
            .flags
            .get("f")?
            .variations()?
            .get("a")?
            .as_i64()
    }
}

/// The request head of a connection, then what `answer` says, or the emulator's answer when it says nothing.
fn proxy(target: &str, answer: impl Fn() -> Option<String> + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = format!("http://{}", listener.local_addr().expect("address"));
    let target = target.to_owned();
    std::thread::spawn(move || {
        while let Ok((mut client, _)) = listener.accept() {
            let mut head = Vec::new();
            let mut chunk = [0; 4096];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                match client.read(&mut chunk) {
                    Ok(read) if read > 0 => head.extend_from_slice(&chunk[..read]),
                    _ => break,
                }
            }
            if head.is_empty() {
                continue;
            }
            if let Some(answer) = answer() {
                drop(client.write_all(answer.as_bytes()));
                drop(client.shutdown(Shutdown::Write));
                drop(client.read(&mut chunk));
                continue;
            }
            forward(client, &target, &head);
        }
    });
    address
}

fn forward(mut client: TcpStream, target: &str, head: &[u8]) {
    let mut upstream = TcpStream::connect(target).expect("emulator");
    upstream.write_all(head).expect("forward");
    let mut back = (
        upstream.try_clone().expect("clone"),
        client.try_clone().expect("clone"),
    );
    std::thread::spawn(move || {
        drop(std::io::copy(&mut back.0, &mut back.1));
        drop(back.1.shutdown(Shutdown::Write));
    });
    std::thread::spawn(move || {
        drop(std::io::copy(&mut client, &mut upstream));
        drop(upstream.shutdown(Shutdown::Write));
    });
}

/// Answers 500 to the first request it sees and forwards everything else.
pub fn flaky_proxy(target: &str, failed: Arc<AtomicBool>) -> String {
    proxy(target, move || {
        (!failed.swap(true, Ordering::AcqRel)).then(|| {
            "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                .to_owned()
        })
    })
}

/// Answers 403 `AccessDenied` while `deny` is set and forwards otherwise.
pub fn denying_proxy(target: &str, deny: Arc<AtomicBool>) -> String {
    proxy(target, move || {
        deny.load(Ordering::Acquire).then(|| {
            let body = "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>";
            format!(
                "HTTP/1.1 403 Forbidden\r\ncontent-type: application/xml\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            )
        })
    })
}
