//! The probes while a `startup: wait` connection has not answered (Go: `TestStartup_GatedConnection`).

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;

use common::{run, BOUND};
use sr_core::state::{Registry, Status};
use sr_http::listen::{serve, Env, Limits, Server, Stats};
use sr_http::server::{router, AppState, Settings};
use sr_log::Logger;
use sr_rt::net::TcpListener;
use sr_rt::{oneshot, Handle, JoinHandle, ManualTimer};
use sr_time::Timestamp;

struct FixedClock(Timestamp);

impl sr_eval::Clock for FixedClock {
    fn now(&self) -> Timestamp {
        self.0
    }
}

/// The main port of a relay with `status`, its address, and what stops it.
fn start(
    handle: &Handle,
    status: Arc<Status>,
) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<()>) {
    let state = AppState {
        registry: Arc::new(Registry::new()),
        status,
        clock: Arc::new(FixedClock(Timestamp::UNIX_EPOCH)),
        settings: Arc::new(Settings::default()),
    };
    let listener = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 16).unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let env = Env {
        handle: handle.clone(),
        timer: Arc::new(ManualTimer::new()),
        log: Logger::disabled(),
        stats: Arc::new(Stats::default()),
    };
    let server = Server {
        socket: listener,
        service: Arc::new(router(state)),
        tls: None,
        limits: Limits::api(false, BOUND),
    };
    let task = handle.spawn(async move {
        serve(server, env, async move {
            let _ = stopped.await;
        })
        .await;
    });
    (address, stop, task)
}

/// The answer to `GET path`: the head in lower case and the body.
fn answer(address: SocketAddr, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (head.to_ascii_lowercase(), body.to_owned())
}

/// Go `writeProbe` (the encoder output without a newline, fields in struct order: state, reason, ready; reason, live)
/// and `TestReadiness_StartWaiting`: the liveness and the start follow the wait; `/readyz` follows the flag sources
/// until the first pull is complete. The states after the first pass are rows of the running poll loop.
#[test]
fn probes_answer_503_before_the_first_pass_while_a_connection_is_awaited() {
    run(|handle| async move {
        let status = Arc::new(Status::new());
        status.waiting_for_connections(true);
        let (address, stop, task) = start(&handle, status);
        for (path, want) in [
            (
                "/livez",
                r#"{"reason":"waiting-for-connections","live":false}"#,
            ),
            ("/readyz", r#"{"reason":"starting","ready":false}"#),
            (
                "/startupz",
                r#"{"reason":"waiting-for-connections","ready":false}"#,
            ),
        ] {
            let (head, body) = answer(address, path);
            assert!(head.starts_with("http/1.1 503 "), "{path}: {head}");
            assert!(
                head.contains("\r\ncontent-type: application/json\r\n"),
                "{path}: {head}"
            );
            assert!(
                head.contains("\r\ncache-control: no-store\r\n"),
                "{path}: {head}"
            );
            assert_eq!(body, want, "{path}");
        }
        let _ = stop.send(());
        task.await.unwrap();
    });
}
