//! The connection that is dialled again, and TLS.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::Arc;
use std::time::Duration;

use sr_resp::Value;
use sr_rt::{Handle, ManualTimer, Timer};
use sr_tls::{Rustls, SelfSignedSpec, ServerSettings, ServerTls, TlsBackend, Version};
use sr_valkey::client::{trust, ClientError, Connection, Pipeline, Redial, Settings};
use support::{run, send, until, Act, Fake};

fn settings(fake: &Fake) -> Settings {
    Settings::new(fake.address.ip().to_string(), fake.address.port())
}

/// `PING` is answered; `GET drop` closes the connection.
fn usual(words: &[String]) -> Act {
    match words.join(" ").as_str() {
        "PING" => send("+PONG\r\n"),
        "GET drop" => Act::Close(Vec::new()),
        _ => send("+OK\r\n"),
    }
}

fn ping() -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("PING");
    pipeline
}

fn drop_me() -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("GET").arg("drop");
    pipeline
}

fn manual() -> (Arc<ManualTimer>, Arc<dyn Timer>) {
    let timer = Arc::new(ManualTimer::new());
    let shared: Arc<dyn Timer> = timer.clone();
    (timer, shared)
}

fn pong() -> Vec<Value> {
    vec![Value::Simple(b"PONG".to_vec())]
}

/// Advances the clock in small steps until the server has accepted `count` connections. No bound of the client may be
/// short of the steps.
async fn advance_until_accepted(timer: &ManualTimer, fake: &Fake, count: usize) {
    until("the dial", || {
        timer.advance(Duration::from_millis(50));
        fake.log.accepted() >= count
    })
    .await;
}

#[test]
fn a_lost_connection_is_dialled_again_and_the_lost_request_is_not_sent_again() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| usual(words));
        let (timer, shared) = manual();
        let client = Redial::connect(&handle, shared, settings(&fake))
            .await
            .unwrap();
        let result = client.send(&drop_me()).await;
        assert!(
            matches!(result, Err(ClientError::Connection(_))),
            "{result:?}"
        );
        until("the loss is counted", || client.redials() == 1).await;
        // the first dial waits 50 ms
        until("the dialler waits", || timer.sleepers() >= 1).await;
        assert_eq!(fake.log.accepted(), 1);
        timer.advance(Duration::from_millis(50));
        until("the second connection", || fake.log.accepted() == 2).await;
        assert_eq!(client.send(&ping()).await.unwrap(), pong());
        let drops = fake.log.words().iter().filter(|c| *c == "GET drop").count();
        assert_eq!(drops, 1);
        client.close().await;
        fake.stop().await;
    });
}

#[test]
fn a_lazy_client_dials_with_its_first_request() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| usual(words));
        let (_, shared) = manual();
        let client = Redial::lazy(&handle, shared, settings(&fake));
        assert_eq!(fake.log.accepted(), 0);
        assert_eq!(client.send(&ping()).await.unwrap(), pong());
        assert_eq!(fake.log.accepted(), 1);
        client.close().await;
        fake.stop().await;
    });
}

#[test]
fn a_request_with_no_connection_times_out() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, _| send("-WRONGPASS no\r\n"));
        let (timer, shared) = manual();
        let client = Redial::lazy(&handle, shared, settings(&fake));
        let pipeline = ping();
        let (result, ()) = sr_rt::join2(client.send(&pipeline), async {
            // the caller's bound and the wait of the dialler
            until("both waits", || timer.sleepers() >= 2).await;
            timer.advance(Duration::from_secs(1));
        })
        .await;
        assert_eq!(result, Err(ClientError::Timeout));
        client.close().await;
        fake.stop().await;
    });
}

#[test]
fn two_thousand_lost_connections_leave_nothing_behind() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| usual(words));
        let (timer, shared) = manual();
        // the clock is stepped far past what one dial takes, so no bound of a dial or a call may be near
        let mut settings = settings(&fake);
        settings.connect_timeout = Duration::from_secs(1 << 30);
        settings.io_timeout = Duration::from_secs(1 << 30);
        let client = Redial::connect(&handle, shared, settings).await.unwrap();
        for turn in 1..=2000 {
            assert!(client.send(&drop_me()).await.is_err(), "turn {turn}");
            advance_until_accepted(&timer, &fake, turn + 1).await;
            assert_eq!(client.send(&ping()).await.unwrap(), pong(), "turn {turn}");
        }
        assert_eq!(client.redials(), 2000);
        // accept loop, one server connection, dialler, writer, reader; listener, two sockets
        until("the tasks ended", || handle.alive_tasks() == 5).await;
        until("the descriptors closed", || handle.registered_fds() == 3).await;
        client.close().await;
        fake.stop().await;
    });
}

/// A certificate for `localhost` made now, and the server that serves it.
fn certificate() -> (Arc<sr_tls::RustlsServer>, String) {
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .unwrap();
    let spec = SelfSignedSpec::new("localhost", vec!["localhost".to_owned()], None);
    let server = Rustls
        .self_signed(&spec, now, &ServerSettings::new(&[], Version::Tls12))
        .unwrap();
    let pem = server.certificate().pem().to_owned();
    (Arc::new(server), pem)
}

async fn tls_ping(handle: &Handle, fake: &Fake, bundle: &[u8]) -> Result<Vec<Value>, ClientError> {
    let mut settings = Settings::new("localhost".to_owned(), fake.address.port());
    settings.tls = Some(trust(false, bundle).unwrap());
    let (_, shared) = manual();
    let connection = Connection::connect(handle, shared, &settings).await?;
    let result = connection.send(&ping()).await;
    connection.close().await;
    result
}

#[test]
fn a_tls_connection_trusts_the_readable_certificates_of_the_bundle() {
    const BROKEN: &str =
        "-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydA==\n-----END CERTIFICATE-----\n";
    let (server, pem) = certificate();
    let (_, other) = certificate();
    let cases = [
        ("the authority", pem.clone(), true),
        ("behind a broken block", format!("{BROKEN}{pem}"), true),
        ("another authority", other, false),
    ];
    for (name, bundle, trusted) in cases {
        let server = Arc::clone(&server);
        run(|handle| async move {
            let fake = Fake::start_tls(&handle, Some(server), |_, words| usual(words));
            let result = tls_ping(&handle, &fake, bundle.as_bytes()).await;
            if trusted {
                assert_eq!(result, Ok(pong()), "{name}");
                assert_eq!(fake.log.words().last().map(String::as_str), Some("PING"));
            } else {
                assert!(
                    matches!(result, Err(ClientError::Connection(_))),
                    "{name}: {result:?}"
                );
            }
            fake.stop().await;
        });
    }
}

#[test]
fn a_bundle_with_nothing_to_trust_is_refused() {
    assert!(trust(false, b"no certificate here").is_err());
}
