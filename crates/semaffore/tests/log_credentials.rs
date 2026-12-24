//! No credential reaches a line of the relay's output. The rows run the binary at its most verbose level against local
//! listeners with run-time credentials, and scan everything it wrote.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic
)]

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use common::{free_port, until, Relay, TempDir, BOUND, LISTENING, PORT_LOST, PORT_TRIES};

// base64 of probe words: decoded at run time, so no credential-shaped text sits in the source
const KEY_ID: &str = "enFrZXlwcm9iZTA=";
const SECRET: &str = "enFzZWNwcm9iZTE=";
const PASSWORD: &str = "enFwYXNzcHJvYmUy";
const USER: &str = "enF1c3Jwcm9iZTQ=";
// the text a collector puts in `partial_success.error_message`
const COLLECTOR_TEXT: &str = "Y29sbGVjdG9ycHJvYmU1";
const HEADER_VALUE: &str = "enFoZHJwcm9iZTM=";
// an assumed-role setting, and what an STS refusal quotes of it
const ROLE_ARN: &str = "YXJuOmF3czppYW06OjEyMzQ1Njc4OTAxMjpyb2xlL3pxcm9sZXByb2JlNg==";
const EXTERNAL_ID: &str = "enFleHRpZHByb2JlNw==";

fn decode(text: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard.decode(text).unwrap();
    String::from_utf8(bytes).unwrap()
}

/// A listener that answers every connection with one reply, after reading what the client sent.
struct Replying {
    address: String,
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Replying {
    fn start(reply: Vec<u8>) -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (kept, stopped) = (Arc::clone(&seen), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            for stream in socket.incoming() {
                if stopped.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = stream else { break };
                let request = request_of(&mut stream);
                // a client or a start check may connect and send nothing
                if !request.is_empty() {
                    kept.lock().unwrap().push(request);
                }
                let _ = stream.write_all(&reply);
            }
        });
        Self {
            address,
            seen,
            stop,
            thread: Some(thread),
        }
    }

    /// Whether a request with `text` arrives within the bound.
    fn received(&self, text: &str) -> bool {
        until(|| {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .any(|request| request.windows(text.len()).any(|w| w == text.as_bytes()))
        })
    }
}

impl Drop for Replying {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(&self.address);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// What the client sent: one read, and for an HTTP request as many as it takes to reach the end of its body.
fn request_of(stream: &mut TcpStream) -> Vec<u8> {
    let _ = stream.set_read_timeout(Some(BOUND));
    let mut request = Vec::new();
    let mut buf = vec![0_u8; 16 * 1024];
    loop {
        let n = stream.read(&mut buf).unwrap_or(0);
        request.extend_from_slice(&buf[..n]);
        let http = request.starts_with(b"GET ") || request.starts_with(b"POST ");
        if n == 0 || !http || complete(&request) {
            return request;
        }
    }
}

fn complete(request: &[u8]) -> bool {
    request
        .windows(4)
        .position(|end| end == b"\r\n\r\n")
        .is_some_and(|head| {
            let length = String::from_utf8_lossy(&request[..head])
                .to_ascii_lowercase()
                .lines()
                .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0_usize);
            request.len() >= head + 4 + length
        })
}

fn http_reply(status: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
    let mut reply = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    reply.extend_from_slice(body);
    reply
}

/// The relay over the file that `yaml` makes of its api port, once it listens.
fn start(dir: &Path, yaml: impl Fn(u16) -> String, env: &[(&str, &str)]) -> Relay {
    let config = dir.join("bootstrap.yaml");
    let mut env = env.to_vec();
    env.push(("SEMAPHORE_CONFIG", config.to_str().unwrap()));
    for _ in 0..PORT_TRIES {
        std::fs::write(&config, yaml(free_port())).unwrap();
        let mut relay = Relay::start(dir, &[], &env);
        if relay.has_logged(LISTENING) {
            return relay;
        }
        assert!(relay.output().contains(PORT_LOST), "{}", relay.output());
    }
    panic!("no port")
}

/// Stop the relay, and scan everything it wrote for `words`.
fn assert_clean(mut relay: Relay, words: &[&str]) {
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(0), "{}", relay.output());
    let text = relay.output();
    for word in words {
        assert!(!text.contains(word), "a credential is in the log:\n{text}");
    }
}

fn listeners(port: u16) -> String {
    format!("observability:\n  logging: {{level: debug}}\nserver:\n  shutdown: {{drainDelay: 0s, timeout: 30s}}\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n")
}

fn secret_file(dir: &Path, name: &str, word: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, decode(word)).unwrap();
    path.display().to_string()
}

fn flag_set(dir: &Path) {
    std::fs::create_dir(dir.join("flagsets")).unwrap();
    std::fs::write(
        dir.join("flagsets/a.yaml"),
        "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n",
    )
    .unwrap();
}

/// The line of the pass that could not list the S3 connection, which comes after the client gave up.
const NOT_LISTED: &str = "could not be listed";

#[test]
fn an_s3_pass_logs_no_credential() {
    let store = Replying::start(http_reply("403 Forbidden", "text/xml", b""));
    let dir = TempDir::new();
    let key = secret_file(dir.path(), "key", KEY_ID);
    let secret = secret_file(dir.path(), "secret", SECRET);
    let address = &store.address;
    let mut relay = start(
        dir.path(),
        |port| {
            format!(
                "version: 2\nconnections:\n  s3: {{type: s3, region: us-east-1, endpoint: \"http://{address}\", pathStyle: true, bucket: b, retry: {{maxAttempts: 1}}, credentials: {{type: static, accessKeyId: {{fromFile: {key}}}, secretAccessKey: {{fromFile: {secret}}}}}}}\nflagSets:\n  sources: [{{connection: s3, prefix: flagsets/}}]\n{}",
                listeners(port)
            )
        },
        &[],
    );
    // the request carries the credential: the row proves the client did sign with it
    assert!(store.received(&decode(KEY_ID)), "{}", relay.output());
    assert!(relay.has_logged(NOT_LISTED), "{}", relay.output());
    assert_clean(relay, &[&decode(KEY_ID), &decode(SECRET)]);
}

#[test]
fn a_valkey_connect_logs_no_password() {
    let store = Replying::start(b"-ERR refused\r\n".to_vec());
    let dir = TempDir::new();
    let password = secret_file(dir.path(), "password", PASSWORD);
    std::fs::write(dir.path().join("a.json"), "{}").unwrap();
    let (address, user, root) = (&store.address, decode(USER), dir.path().display());
    let relay = start(
        dir.path(),
        |port| {
            format!(
                "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"{address}\"], username: {user}, password: {{fromFile: {password}}}, timeouts: {{connect: 2s, io: 2s}}}}\n  fs: {{type: file, path: {root}}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n{}",
                listeners(port)
            )
        },
        &[],
    );
    assert!(store.received(&decode(PASSWORD)), "{}", relay.output());
    assert_clean(relay, &[&decode(PASSWORD), &decode(USER)]);
}

/// The relay with an OTLP header from the environment: the export reaches the listener with the header, and no line of
/// the output holds its value.
#[test]
fn an_otlp_export_logs_no_header_value() {
    let collector = Replying::start(http_reply("200 OK", "application/x-protobuf", b""));
    let dir = TempDir::new();
    flag_set(dir.path());
    let (address, root) = (&collector.address, dir.path().display());
    let header = format!("x-probe={}", decode(HEADER_VALUE));
    let relay = start(
        dir.path(),
        |port| {
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: {root}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n{}",
                listeners(port).replace(
                    "  logging: {level: debug}\n",
                    &format!("  logging: {{level: debug}}\n  tracing: {{otlpEndpoint: \"http://{address}\"}}\n")
                )
            )
        },
        &[
            ("OTEL_EXPORTER_OTLP_HEADERS", &header),
            ("OTEL_BSP_SCHEDULE_DELAY", "50"),
        ],
    );
    assert!(
        collector.received(&decode(HEADER_VALUE)),
        "no export arrived: {}",
        relay.output()
    );
    assert_clean(relay, &[&decode(HEADER_VALUE)]);
}

/// The answer of STS to a caller that may not assume the role, quoting the role and the external id.
fn sts_refusal() -> Vec<u8> {
    let body = format!(
        "<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>not authorized to assume {} with external id {}</Message></Error><RequestId>r</RequestId></ErrorResponse>",
        decode(ROLE_ARN),
        decode(EXTERNAL_ID),
    );
    http_reply("403 Forbidden", "text/xml", body.as_bytes())
}

/// An STS refusal quotes the role and may quote the external id: at the most verbose level of the file neither reaches
/// the output, and the relay's own line names the connection.
#[test]
fn a_refused_assume_role_logs_no_role_and_no_external_id() {
    let store = Replying::start(sts_refusal());
    let dir = TempDir::new();
    let external_id = secret_file(dir.path(), "external", EXTERNAL_ID);
    let (address, role) = (&store.address, decode(ROLE_ARN));
    let (key_id, secret) = (decode(KEY_ID), decode(SECRET));
    let relay = start(
        dir.path(),
        |port| {
            format!(
                "version: 2\nconnections:\n  flagstore: {{type: s3, region: us-east-1, endpoint: \"http://{address}\", pathStyle: true, bucket: b, retry: {{maxAttempts: 1}}, credentials: {{type: assumeRole, roleArn: \"{role}\", externalId: {{fromFile: {external_id}}}, stsEndpoint: \"http://{address}\"}}}}\nflagSets:\n  jitter: 0\n  sources: [{{connection: flagstore, prefix: flagsets/}}]\n{}",
                listeners(port)
            )
        },
        &[
            ("AWS_ACCESS_KEY_ID", &key_id),
            ("AWS_SECRET_ACCESS_KEY", &secret),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ],
    );
    assert!(
        store.received("AssumeRole"),
        "no request to STS: {}",
        relay.output()
    );
    let named = until(|| {
        relay
            .output()
            .lines()
            .any(|line| line.contains(NOT_LISTED) && line.contains("\"connection\":\"flagstore\""))
    });
    assert!(
        named,
        "no line of the relay names the connection:\n{}",
        relay.output()
    );
    assert_clean(relay, &[&decode(ROLE_ARN), &decode(EXTERNAL_ID)]);
}

/// The `ExportTraceServiceResponse` of a partial success: field 1, whose field 1 is the rejected span count and field 2
/// the message.
fn partial_success(text: &str) -> Vec<u8> {
    let mut partial = vec![0x08, 0x01, 0x12, u8::try_from(text.len()).unwrap()];
    partial.extend_from_slice(text.as_bytes());
    let mut body = vec![0x0a, u8::try_from(partial.len()).unwrap()];
    body.extend_from_slice(&partial);
    http_reply("200 OK", "application/x-protobuf", &body)
}

/// A collector can put anything in the message of a partial success: no line holds it. The stop flushes the export and
/// waits for the answer.
#[test]
fn an_otlp_partial_success_text_of_the_collector_is_not_logged() {
    let collector = Replying::start(partial_success(&decode(COLLECTOR_TEXT)));
    let dir = TempDir::new();
    flag_set(dir.path());
    let (address, root) = (&collector.address, dir.path().display());
    let relay = start(
        dir.path(),
        |port| {
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: {root}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n{}",
                listeners(port).replace(
                    "  logging: {level: debug}\n",
                    &format!("  logging: {{level: debug}}\n  tracing: {{otlpEndpoint: \"http://{address}\"}}\n")
                )
            )
        },
        &[("OTEL_BSP_SCHEDULE_DELAY", "50")],
    );
    assert!(
        collector.received("POST /v1/traces"),
        "the collector got no export: {}",
        relay.output()
    );
    assert_clean(relay, &[&decode(COLLECTOR_TEXT)]);
}
