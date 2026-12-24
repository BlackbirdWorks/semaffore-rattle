//! The bucket of an emulator row, written with requests signed here, and the proxies that fail.
// TODO(sr-testhelpers): move
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_awscreds::{SystemClock, WallClock};
use sr_sigv4::{sign, Credentials, Payload, Request, Scope};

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

/// A bucket of its own on the emulator.
pub struct Admin {
    address: String,
    pub bucket: String,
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
        let admin = Self {
            address: address.to_owned(),
            bucket,
        };
        admin.send("PUT", "", b"");
        admin
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    pub fn put(&self, key: &str, body: &[u8]) {
        self.send("PUT", key, body);
    }

    pub fn delete(&self, key: &str) {
        self.send("DELETE", key, b"");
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
}

/// A proxy in front of the emulator; its listener is closed when it is dropped.
pub struct Proxy {
    address: String,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Proxy {
    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        drop(TcpStream::connect(&self.address));
        if let Some(thread) = self.thread.take() {
            drop(thread.join());
        }
    }
}

/// The request head of a connection, then what `answer` says, or the emulator's answer when it says nothing.
fn proxy(target: &str, answer: impl Fn() -> Option<String> + Send + 'static) -> Proxy {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address").to_string();
    let target = target.to_owned();
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = Arc::clone(&stop);
    let thread = std::thread::spawn(move || {
        while let Ok((mut client, _)) = listener.accept() {
            if stopped.load(Ordering::Acquire) {
                break;
            }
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
    Proxy {
        address,
        stop,
        thread: Some(thread),
    }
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
pub fn flaky_proxy(target: &str, failed: Arc<AtomicBool>) -> Proxy {
    proxy(target, move || {
        (!failed.swap(true, Ordering::AcqRel)).then(|| {
            "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                .to_owned()
        })
    })
}

/// Answers 403 `AccessDenied` while `deny` is set and forwards otherwise.
pub fn denying_proxy(target: &str, deny: Arc<AtomicBool>) -> Proxy {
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
