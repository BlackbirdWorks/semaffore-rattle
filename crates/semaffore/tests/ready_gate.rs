//! A relay whose `/readyz` answers 200 refuses no valid key: the flag sets of every source are on the request path
//! before readiness tells of them.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use common::{free_port, NoAws, Relay, TempDir, BOUND, LISTENING};
use semaffore::app::run_with;
use semaffore::host::{Host, Signals};
use sr_config::Overrides;
use sr_log::Capture;
use sr_rt::{ManualTimer, Runtime};

const FLAGS: &str =
    "bool-flag:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n";

fn set_file(name: &str, key: &str) -> String {
    format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: flags.yaml\n")
}

fn open_descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// The status line and the body of one request on a connection of its own; none when nothing answers yet.
fn exchange(port: u16, request: &str) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BOUND)).ok()?;
    stream.write_all(request.as_bytes()).ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    (!answer.is_empty()).then_some(answer)
}

fn status(answer: &str) -> &str {
    answer.split(' ').nth(1).unwrap_or_default()
}

fn ready(port: u16) -> Option<String> {
    exchange(
        port,
        "GET /readyz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
}

fn keyed(port: u16, key: &str) -> String {
    let body = r#"{"context":{"targetingKey":"a"}}"#;
    exchange(
        port,
        &format!(
            "POST /ofrep/v1/evaluate/flags/bool-flag HTTP/1.1\r\nHost: x\r\nX-API-Key: {key}\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
    .unwrap()
}

/// Ask `probe` until it gives a value; no sleep, the thread yields between two looks.
fn wait_for<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let began = Instant::now();
    loop {
        if let Some(found) = probe() {
            return found;
        }
        assert!(began.elapsed() < BOUND, "{what}");
        std::thread::yield_now();
    }
}

/// A store that stands in for S3 and holds its listing until `release` is sent or dropped.
struct HeldStore {
    endpoint: String,
    address: std::net::SocketAddr,
    over: Arc<AtomicBool>,
    accept: std::thread::JoinHandle<()>,
    asked: Receiver<()>,
    release: Sender<()>,
}

impl HeldStore {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let over = Arc::new(AtomicBool::new(false));
        let (tell, asked) = channel();
        let (release, gate) = channel::<()>();
        let gate = Arc::new(Mutex::new(gate));
        let open = Arc::new(OnceLock::new());
        let stop = Arc::clone(&over);
        let accept = std::thread::spawn(move || {
            std::thread::scope(|scope| {
                for stream in listener.incoming() {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let (tell, gate, open) = (tell.clone(), Arc::clone(&gate), Arc::clone(&open));
                    scope.spawn(move || answer(stream.unwrap(), &tell, &gate, &open));
                }
            });
        });
        Self {
            endpoint: format!("http://{address}"),
            address,
            over,
            accept,
            asked,
            release,
        }
    }

    fn end(self) {
        self.over.store(true, Ordering::Release);
        drop(self.release);
        drop(TcpStream::connect(self.address));
        self.accept.join().unwrap();
    }
}

fn answer(
    mut stream: TcpStream,
    tell: &Sender<()>,
    gate: &Mutex<Receiver<()>>,
    open: &OnceLock<()>,
) {
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(read) => request.extend_from_slice(chunk.get(..read).unwrap()),
        }
    }
    let request = String::from_utf8_lossy(&request);
    let target = request.split(' ').nth(1).unwrap_or_default();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let body = if query.contains("list-type=2") {
        tell.send(()).ok();
        open.get_or_init(|| {
            // an error is the sender gone: the row is over
            gate.lock().unwrap().recv().ok();
        });
        let key = if query.ends_with("prefix=flags.yaml") {
            "flags.yaml"
        } else {
            "flagsets/t.yaml"
        };
        format!("<ListBucketResult><Contents><Key>{key}</Key><ETag>a</ETag></Contents></ListBucketResult>")
    } else if path.ends_with("flagsets/t.yaml") {
        set_file("t", "key-far")
    } else {
        FLAGS.to_owned()
    };
    let head = format!(
        "HTTP/1.1 200 OK\r\nETag: \"a\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    drop(stream.write_all(format!("{head}{body}").as_bytes()));
    drop(stream.shutdown(Shutdown::Write));
    drop(stream.read(&mut chunk));
}

fn local_files(dir: &TempDir) {
    std::fs::create_dir_all(dir.path().join("flagsets")).unwrap();
    std::fs::write(
        dir.path().join("flagsets/s.yaml"),
        set_file("s", "key-near"),
    )
    .unwrap();
    std::fs::write(dir.path().join("flags.yaml"), FLAGS).unwrap();
}

#[test]
fn readiness_is_not_told_before_the_keys_of_every_source_are_served() {
    let descriptors = open_descriptors();
    {
        let dir = TempDir::new();
        local_files(&dir);
        let store = HeldStore::start();
        let port = free_port();
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(
            &config,
            format!(
                "version: 2\nconnections:\n  near: {{type: file, path: {}}}\n  far:\n    type: s3\n    \
                 bucket: b\n    region: us-east-1\n    endpoint: {}\n    pathStyle: true\n    credentials:\n      \
                 type: static\n      accessKeyId: {{fromEnv: ANY}}\n      secretAccessKey: {{fromEnv: ANY}}\n\
                 flagSets:\n  sources:\n    - {{connection: near, prefix: flagsets/}}\n    \
                 - {{connection: far, prefix: flagsets/}}\nserver:\n  listeners:\n    \
                 - {{name: api, address: \"127.0.0.1:{port}\", protocols: [http1]}}\n",
                dir.path().display(),
                store.endpoint,
            ),
        )
        .unwrap();

        let mut runtime = Runtime::new(2).unwrap();
        let (signals, _hangup, stop) = Signals::channel();
        let lines = Capture::default();
        let host = Host {
            handle: runtime.handle(),
            timer: Arc::new(ManualTimer::new()),
            sink: Arc::new(lines.clone()),
            log: Arc::default(),
            aws: Arc::new(NoAws),
            signals: Some(signals),
        };
        let relay = runtime.spawn(async move {
            run_with(
                host,
                &config,
                &Overrides::default(),
                &sr_otel::Variables::default(),
                Arc::new(|name: &str| (name == "ANY").then(|| "x".to_owned())),
            )
            .await
            .map_err(|error| error.to_string())
        });

        // nothing is asked before this relay holds the port
        wait_for("its own port", || {
            (lines.lines_with(LISTENING) > 0).then_some(())
        });
        store.asked.recv_timeout(BOUND).unwrap();
        // the near source is read and served while the far one is held
        wait_for("the near key", || {
            (ready(port).is_some() && status(&keyed(port, "key-near")) == "200").then_some(())
        });
        let held = ready(port).unwrap();
        assert_eq!(status(&held), "503", "{held}");
        assert_eq!(status(&keyed(port, "key-far")), "401");

        store.release.send(()).unwrap();
        wait_for("readiness", || {
            (status(&ready(port)?) == "200").then_some(())
        });
        for key in ["key-near", "key-far"] {
            let answer = keyed(port, key);
            assert_eq!(status(&answer), "200", "{key}: {answer}");
        }

        stop.try_send(()).unwrap();
        assert_eq!(runtime.block_on(relay).unwrap(), Ok(()));
        wait_for("a task of the relay is left", || {
            (runtime.alive_tasks() == 0).then_some(())
        });
        runtime.shutdown(BOUND);
        store.end();
    }
    assert_eq!(open_descriptors(), descriptors);
}

/// `SEMAFFORE_HAMMER=<starts>`: that many cold starts of the binary, each sending a keyed request the instant
/// `/readyz` is 200. Without the variable the row does nothing.
#[test]
fn cold_starts_refuse_no_valid_key() {
    let Some(starts) = std::env::var("SEMAFFORE_HAMMER")
        .ok()
        .and_then(|text| text.parse::<u32>().ok())
    else {
        return;
    };
    let mut refused = Vec::new();
    let mut done = 0;
    while done < starts {
        let dir = TempDir::new();
        local_files(&dir);
        let port = free_port();
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(
            &config,
            format!(
                "version: 2\nconnections:\n  c: {{type: file, path: {}}}\nflagSets:\n  sources:\n    \
                 - {{connection: c, prefix: flagsets/}}\nserver:\n  listeners:\n    \
                 - {{name: api, address: \"127.0.0.1:{port}\", protocols: [http1]}}\n",
                dir.path().display()
            ),
        )
        .unwrap();
        let mut relay = Relay::start(
            dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        // nothing is asked before this relay holds the port (or has ended because another does)
        let _ = relay.has_logged(LISTENING);
        let answer = wait_for("readiness", || {
            if relay.child.try_wait().unwrap().is_some() {
                return Some(None);
            }
            (status(&ready(port)?) == "200").then(|| Some(keyed(port, "key-near")))
        });
        // another process took the port first: its answers say nothing of this one
        if relay.child.try_wait().unwrap().is_some() {
            assert!(
                relay.output().contains("Address already in use"),
                "{}",
                relay.output()
            );
            continue;
        }
        done += 1;
        match answer {
            Some(answer) if status(&answer) == "200" => {}
            answer => refused.push(format!("start {done}: {answer:?}\n{}", relay.output())),
        }
        relay.signal("TERM");
        assert_eq!(relay.code(), Some(0), "{}", relay.output());
    }
    assert!(
        refused.is_empty(),
        "{} of {starts}: {refused:#?}",
        refused.len()
    );
}
