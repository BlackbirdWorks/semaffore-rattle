//! What a silent server and a deadline do to a connection and to its callers, as valkey-go does it.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::sync::Arc;
use std::time::Duration;

use sr_core::segments::{DialState, Store};
use sr_resp::Value;
use sr_rt::{Handle, ManualTimer, Timer};
use sr_valkey::client::{ClientError, Connection, Pipeline, Redial, Settings};
use sr_valkey::GlideOptions;
use store_support::store_with;
use support::{bulk, run, send, until, Act, Fake};

/// `GET mute` is never answered; `GET both` sends its own reply and that of a command before it; `PING` as `ping` says.
fn server(handle: &Handle, ping: Option<&'static str>) -> Fake {
    Fake::start(handle, move |_, words| match words.join(" ").as_str() {
        "HELLO 3" => send("%1\r\n+proto\r\n:3\r\n"),
        "GET mute" => Act::Mute,
        "GET both" => Act::Send([bulk("first"), bulk("second")].concat().into_bytes()),
        "PING" => ping.map_or(Act::Mute, send),
        _ => send("+OK\r\n"),
    })
}

/// Five seconds for a request, ten for the keepalive's `PING`.
fn settings(fake: &Fake) -> Settings {
    let mut settings = Settings::new(fake.address.ip().to_string(), fake.address.port());
    settings.io_timeout = Duration::from_secs(5);
    settings.write_timeout = Duration::from_secs(10);
    settings
}

fn get(key: &str) -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("GET").arg(key);
    pipeline
}

fn manual() -> (Arc<ManualTimer>, Arc<dyn Timer>) {
    let timer = Arc::new(ManualTimer::new());
    let shared: Arc<dyn Timer> = timer.clone();
    (timer, shared)
}

fn sent(fake: &Fake, word: &str) -> usize {
    fake.log.words().iter().filter(|c| *c == word).count()
}

fn text(value: &str) -> Value {
    Value::Bulk(value.as_bytes().to_vec())
}

type Answer = Result<Vec<Value>, ClientError>;

/// Sends on a task of its own and waits until the server has the command.
async fn start(
    handle: &Handle,
    fake: &Fake,
    connection: &Arc<Connection>,
    key: &'static str,
) -> sr_rt::JoinHandle<Answer> {
    let word = format!("GET {key}");
    let before = sent(fake, &word);
    let connection = Arc::clone(connection);
    let task = handle.spawn(async move { connection.send(&get(key)).await });
    until("the command arrived", || sent(fake, &word) > before).await;
    task
}

/// valkey-go on its synchronous path: the deadline is the socket's, so the connection ends with it and whoever queued
/// behind gets the same error (pipe.go 1532-1580, `failSync`).
#[test]
fn the_deadline_of_a_request_alone_on_the_connection_ends_the_connection() {
    run(|handle| async move {
        let fake = server(&handle, Some("+PONG\r\n"));
        let (timer, shared) = manual();
        let connection = Arc::new(
            Connection::connect(&handle, shared, &settings(&fake))
                .await
                .unwrap(),
        );
        let first = start(&handle, &fake, &connection, "mute").await;
        timer.advance(Duration::from_secs(2));
        let second = start(&handle, &fake, &connection, "mute").await;
        timer.advance(Duration::from_secs(3));
        assert_eq!(first.await.unwrap(), Err(ClientError::Timeout), "first");
        // its own bound has two seconds left
        assert_eq!(second.await.unwrap(), Err(ClientError::Timeout), "second");
        assert!(connection.is_broken());
        until("the server sees the end", || fake.log.closed() == 1).await;
        Arc::into_inner(connection).unwrap().close().await;
        fake.stop().await;
    });
}

/// Once two requests have been in flight together valkey-go reads in the background for good, and a deadline fails
/// only its caller (pipe.go 1320-1350).
#[test]
fn the_deadline_of_a_request_on_a_pipelined_connection_fails_only_its_caller() {
    run(|handle| async move {
        let fake = server(&handle, Some("+PONG\r\n"));
        let (timer, shared) = manual();
        let connection = Arc::new(
            Connection::connect(&handle, shared, &settings(&fake))
                .await
                .unwrap(),
        );
        let first = start(&handle, &fake, &connection, "mute").await;
        let second = start(&handle, &fake, &connection, "both").await;
        assert_eq!(first.await.unwrap(), Ok(vec![text("first")]));
        assert_eq!(second.await.unwrap(), Ok(vec![text("second")]));
        let alone = start(&handle, &fake, &connection, "mute").await;
        timer.advance(Duration::from_secs(5));
        assert_eq!(alone.await.unwrap(), Err(ClientError::Timeout));
        assert!(!connection.is_broken());
        // the reply owed to the request given up is read and discarded
        assert_eq!(
            connection.send(&get("both")).await,
            Ok(vec![text("second")])
        );
        assert_eq!(fake.log.closed(), 0);
        Arc::into_inner(connection).unwrap().close().await;
        fake.stop().await;
    });
}

/// Steps the clock a second at a time, waiting for the keepalive to wait again, until the server has `count` `PING`s.
async fn until_pinged(timer: &ManualTimer, fake: &Fake, count: usize) {
    until("the ping", || {
        if sent(fake, "PING") >= count {
            return true;
        }
        if timer.sleepers() == 1 {
            timer.advance(Duration::from_secs(1));
        }
        false
    })
    .await;
}

/// pipe.go 774-830: a connection that has received nothing for one keepalive interval is asked `PING`, and an error
/// reply is an answer as good as any.
#[test]
fn an_idle_connection_is_pinged_every_second() {
    for (name, reply) in [("answered", "+PONG\r\n"), ("refused", "-NOPERM no\r\n")] {
        run(|handle| async move {
            let fake = server(&handle, Some(reply));
            let (timer, shared) = manual();
            // the clock is stepped while a PING is under way, so its bound must not be near
            let mut settings = settings(&fake);
            settings.write_timeout = Duration::from_secs(1 << 30);
            let client = Redial::connect(&handle, shared, settings).await.unwrap();
            until("the keepalive waits", || timer.sleepers() == 1).await;
            timer.advance(Duration::from_millis(999));
            assert_eq!(sent(&fake, "PING"), 0, "{name}: early");
            until_pinged(&timer, &fake, 3).await;
            assert_eq!(client.redials(), 0, "{name}");
            client.close().await;
            fake.stop().await;
        });
    }
}

/// A silent server: the `PING` waits the write timeout, then the connection ends, every caller in flight gets the
/// error and the next connection is dialled.
#[test]
fn a_silent_server_loses_the_connection_after_the_unanswered_ping() {
    run(|handle| async move {
        let fake = server(&handle, None);
        let (timer, shared) = manual();
        let client = Redial::connect(&handle, shared, settings(&fake))
            .await
            .unwrap();
        until("the keepalive waits", || timer.sleepers() == 1).await;
        timer.advance(Duration::from_secs(1));
        until("the ping", || sent(&fake, "PING") == 1).await;
        timer.advance(Duration::from_millis(9999));
        assert_eq!(client.redials(), 0);
        until("given up", || {
            timer.advance(Duration::from_millis(1));
            client.redials() == 1
        })
        .await;
        until("the server sees the end", || fake.log.closed() == 1).await;
        client.close().await;
        fake.stop().await;
    });
}

/// Lets the tasks run until `done`, or long enough for what was woken to have happened.
async fn settle(done: impl Fn() -> bool) {
    for _ in 0..2000 {
        if done() {
            return;
        }
        sr_rt::yield_now().await;
    }
}

/// valkeydial.go 286-293: the `PING` waits `timeouts.io`, else ten lookup timeouts, at least one second and at most a
/// minute.
#[test]
fn the_ping_of_a_store_waits_the_write_timeout_of_its_settings() {
    for (name, extra, bound) in [
        ("ten lookup timeouts", ", lookupTimeout: 500ms", 5_000),
        ("at least a second", ", lookupTimeout: 10ms", 1_000),
        ("at most a minute", ", lookupTimeout: 30s", 60_000),
        ("the io timeout", ", timeouts: {io: 3s}", 3_000),
    ] {
        run(|handle| async move {
            let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
                "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
                "INFO" => send(&bulk("role:master\r\n")),
                "PING" => Act::Mute,
                _ => send("+OK\r\n"),
            });
            let (timer, shared) = manual();
            let ports = [fake.address.port()];
            let options = GlideOptions::default();
            let store = store_with(&handle, &shared, &ports, extra, &options).await;
            until("connected", || store.dial_state() == DialState::Connected).await;
            until("one connection", || {
                fake.log.closed() + 1 == fake.log.accepted()
            })
            .await;
            let closed = fake.log.closed();
            // small steps, each left to arrive: the PING is sent at about the time the clock then keeps
            while sent(&fake, "PING") == 0 {
                timer.advance(Duration::from_millis(100));
                settle(|| sent(&fake, "PING") > 0).await;
            }
            // half the bound tells the cases apart and leaves room for a PING that was seen late
            timer.advance(Duration::from_millis(bound / 2));
            settle(|| fake.log.closed() > closed).await;
            assert_eq!(fake.log.closed(), closed, "{name}: early");
            timer.advance(Duration::from_millis(bound - bound / 2));
            until("given up", || fake.log.closed() > closed).await;
            store.close().await;
            fake.stop().await;
        });
    }
}
