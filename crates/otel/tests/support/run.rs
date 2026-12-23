//! A runtime per test, a collector that takes one request, and a captured log.
#![allow(dead_code, clippy::unwrap_used, clippy::indexing_slicing)]

use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use sr_log::{Capture, Format, Level, Logger};
use sr_otel::{Env, Settings, Variables};
use sr_rt::{Runtime, ThreadTimer};

/// Run `body` on a runtime of its own and assert that no task and no descriptor is left.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Env, Capture) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let capture = Capture::default();
    let env = Env {
        handle: runtime.handle(),
        timer: Arc::new(ThreadTimer::new().unwrap()),
        log: Logger::new(Format::Text, Level::Info, Arc::new(capture.clone())),
    };
    let handle = runtime.handle();
    runtime.block_on(body(env, capture));
    let report = runtime.shutdown(Duration::from_secs(30));
    assert_eq!(
        handle.alive_tasks(),
        0,
        "a task of the test is left: {report:?}"
    );
    assert_eq!(
        handle.registered_fds(),
        0,
        "a descriptor of the test is left"
    );
}

pub fn settings(endpoint: Option<String>, variables: Variables) -> Settings {
    let mut settings = Settings::from_bootstrap(None, "test", variables);
    settings.endpoint = endpoint;
    settings
}

/// Accept one request, answer `status_line`, and hand the request head over.
pub fn collector(
    status_line: &'static str,
) -> (String, mpsc::Receiver<String>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (sender, receiver) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte) {
                Ok(1) => head.push(byte[0]),
                _ => break,
            }
        }
        let text = String::from_utf8_lossy(&head).into_owned();
        let length = text
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut body = vec![0_u8; length];
        stream.read_exact(&mut body).unwrap();
        let answer = format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: 12\r\nConnection: close\r\n\r\nsecret-body!"
        );
        stream.write_all(answer.as_bytes()).unwrap();
        sender.send(text).unwrap();
    });
    (address, receiver, handle)
}
