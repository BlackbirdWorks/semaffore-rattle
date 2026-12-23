//! A failing `accept`: the listener says so, waits on the injected timer and goes on serving.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_core::source::BoxFuture;
use sr_http::listen::{serve, Accept, Env, Limits, Server, Stats, DEFAULT_DRAIN};
use sr_http::service::{Request, Response, Service};
use sr_log::Capture;
use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::{oneshot, ManualTimer, Runtime};
use support::server::Client;

const EMFILE: i32 = 24;
const ENFILE: i32 = 23;
const ECONNABORTED: i32 = 103;
const MS: Duration = Duration::from_millis(1);
const PAUSE: Duration = Duration::from_secs(1);
const GET: &[u8] = b"GET / HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n";

/// Fails with the errors of the script, then accepts from the socket.
struct Script {
    socket: TcpListener,
    errors: Mutex<VecDeque<i32>>,
    calls: Arc<AtomicUsize>,
}

impl Accept for Script {
    fn accept(&self) -> BoxFuture<'_, io::Result<(TcpStream, SocketAddr)>> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        let error = self.errors.lock().unwrap().pop_front();
        Box::pin(async move {
            match error {
                Some(code) => Err(io::Error::from_raw_os_error(code)),
                None => self.socket.accept().await,
            }
        })
    }
}

struct Ok200;

impl Service for Ok200 {
    fn call<'a>(&'a self, _request: Request<'a>) -> BoxFuture<'a, Response> {
        Box::pin(async {
            Response {
                status: 200,
                body: b"ok".to_vec(),
                ..Response::default()
            }
        })
    }
}

struct Listening {
    runtime: Runtime,
    timer: Arc<ManualTimer>,
    calls: Arc<AtomicUsize>,
    address: SocketAddr,
    log: Capture,
    stop: oneshot::Sender<()>,
    served: sr_rt::JoinHandle<()>,
}

fn listening(errors: &[i32]) -> Listening {
    let runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    let socket = TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 16).unwrap();
    let address = socket.local_addr().unwrap();
    let timer = Arc::new(ManualTimer::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let (log, capture) = support::logger();
    let env = Env {
        handle,
        timer: timer.clone(),
        log,
        stats: Arc::new(Stats::default()),
    };
    let server = Server {
        socket: Script {
            socket,
            errors: Mutex::new(errors.iter().copied().collect()),
            calls: Arc::clone(&calls),
        },
        service: Arc::new(Ok200),
        tls: None,
        limits: Limits::api(false, DEFAULT_DRAIN),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let served = runtime.spawn(serve(server, env, async move {
        let _ = stopped.await;
    }));
    Listening {
        runtime,
        timer,
        calls,
        address,
        log: capture,
        stop,
        served,
    }
}

fn joined(listener: Listening) {
    let _ = listener.stop.send(());
    listener.runtime.block_on(listener.served).unwrap();
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while listener.runtime.alive_tasks() != 0 && std::time::Instant::now() < until {
        std::thread::yield_now();
    }
    assert_eq!(listener.runtime.alive_tasks(), 0, "tasks");
    assert_eq!(listener.runtime.handle().registered_fds(), 0, "descriptors");
}

#[test]
fn a_burst_of_accept_errors_is_waited_out_one_second_each() {
    let cases: [(&str, &[i32], usize); 3] = [
        ("no descriptor left", &[EMFILE, EMFILE, EMFILE], 3),
        ("system table full", &[ENFILE], 1),
        (
            "a client that gave up is not waited for",
            &[ECONNABORTED, EMFILE, ECONNABORTED],
            1,
        ),
    ];
    for (name, errors, waits) in cases {
        let listener = listening(errors);
        // the calls before the first pause: the passing errors ahead of it are retried at once
        let first = 1 + usize::from(errors[0] == ECONNABORTED);
        let mut client = Client::connect(listener.address);
        client.send(GET);
        for (wait, calls) in (first..).take(waits).enumerate() {
            listener.timer.wait_for_sleepers(1);
            assert_eq!(
                listener.calls.load(Ordering::Acquire),
                calls,
                "{name} {wait}"
            );
            listener.timer.advance(PAUSE - MS);
            assert_eq!(
                listener.calls.load(Ordering::Acquire),
                calls,
                "{name} {wait}"
            );
            listener.timer.advance(MS);
        }
        assert!(client.rest().ends_with(b"ok"), "{name}");
        let lines = listener.log.lines_with("accepting a connection failed");
        assert_eq!(lines, waits, "{name}");
        // every script entry, the connection, the wait for the next one and the one after that connection ended
        assert!(
            listener.calls.load(Ordering::Acquire) <= errors.len() + 3,
            "{name}"
        );
        joined(listener);
    }
}

#[test]
fn a_stop_during_the_pause_leaves_no_task() {
    let listener = listening(&[EMFILE]);
    listener.timer.wait_for_sleepers(1);
    joined(listener);
}
