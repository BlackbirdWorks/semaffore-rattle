//! The relay's own dial: which roots it trusts and which address it tries. No server or container: the TLS servers
//! are made here, with certificates generated at run time.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::Class;
use sr_resp::ServerError;
use sr_rt::net::TcpListener;
use sr_rt::{Handle, ManualTimer, Timer};
use sr_tls::{Rustls, ServerSettings, TlsBackend, Version};
use sr_valkey::classify_check;
use sr_valkey::client::{ClientError, Connection, Pipeline, Settings};
use sr_valkey::dial::{Dial, Roots, SystemRoots};
use support::{send, until, Fake};

const BOUND: Duration = Duration::from_secs(5);

struct Authority {
    ca: Vec<u8>,
    cert: Vec<u8>,
    key: Vec<u8>,
}

fn text(fill: impl Fn(&mut [u8]) -> usize) -> Vec<u8> {
    let mut out = vec![0; 8192];
    let length = fill(&mut out);
    out.truncate(length);
    out
}

fn authority() -> Authority {
    let made = sr_tls_ffi::test_certs_new("localhost", 1_000_000_000, 4_000_000_000);
    Authority {
        ca: text(|out| sr_tls_ffi::test_certs_ca_pem(&made, out)),
        cert: text(|out| sr_tls_ffi::test_certs_cert_pem(&made, out)),
        key: text(|out| sr_tls_ffi::test_certs_key_pem(&made, out)),
    }
}

/// A TLS server on a free port whose certificate (for `localhost`) the authority signed.
fn tls_server(handle: &Handle, ca: &Authority) -> Fake {
    let server = Rustls
        .server(&ca.cert, &ca.key, &ServerSettings::new(&[], Version::Tls12))
        .unwrap();
    Fake::start_tls(handle, Some(Arc::new(server)), |_, _| send("+PONG\r\n"))
}

fn dial_of(address: SocketAddr, roots: Option<Roots>) -> Dial {
    Dial::of(&[("localhost".to_owned(), address.port())], roots, BOUND).unwrap()
}

async fn class_at(handle: &Handle, dial: &Dial, address: SocketAddr) -> Option<Class> {
    dial.class_with(
        handle,
        &ManualTimer::new(),
        async move { Ok(vec![address]) },
    )
    .await
}

fn system_of(ca: &Authority) -> SystemRoots {
    SystemRoots::Pem(ca.ca.clone().into())
}

#[test]
fn the_bundle_is_trusted_in_addition_to_the_system_roots() {
    support::run(|handle| async move {
        let public = authority();
        let private = authority();
        let system = system_of(&public);
        let bundle = private.ca.clone();
        let via_public = tls_server(&handle, &public);
        let via_private = tls_server(&handle, &private);
        let both = Roots::new(system.clone(), Some(bundle.clone()));
        for address in [via_public.address, via_private.address] {
            let dial = dial_of(address, Some(both.clone()));
            assert_eq!(class_at(&handle, &dial, address).await, None, "{address}");
        }
        // a system root alone does not trust the private server, and the bundle alone does not trust the public one
        let system_only = dial_of(via_private.address, Some(Roots::new(system, None)));
        assert_eq!(
            class_at(&handle, &system_only, via_private.address).await,
            Some(Class::Tls)
        );
        let none = SystemRoots::Pem(Vec::new().into());
        let bundle_only = dial_of(via_public.address, Some(Roots::new(none, Some(bundle))));
        assert_eq!(
            class_at(&handle, &bundle_only, via_public.address).await,
            Some(Class::Tls)
        );
        via_public.stop().await;
        via_private.stop().await;
    });
}

#[test]
fn the_client_gets_the_system_roots_and_the_bundle_as_one_set() {
    support::run(|handle| async move {
        let public = authority();
        let private = authority();
        let roots = Roots::new(system_of(&public), Some(private.ca.clone()));
        let trust = roots.trust().unwrap();
        for ca in [&public, &private] {
            let fake = tls_server(&handle, ca);
            let mut settings = Settings::new("localhost".to_owned(), fake.address.port());
            settings.tls = Some(Arc::clone(&trust));
            let timer: Arc<dyn Timer> = Arc::new(ManualTimer::new());
            let connection = Connection::connect(&handle, timer, &settings)
                .await
                .unwrap();
            let mut ping = Pipeline::new();
            ping.cmd("PING");
            assert_eq!(connection.send(&ping).await.unwrap().len(), 1);
            connection.close().await;
            fake.stop().await;
        }
    });
}

#[test]
fn a_name_with_a_dead_and_a_live_address_connects_to_the_live_one() {
    support::run(|handle| async move {
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let live = TcpListener::bind(&handle, any, 16).unwrap();
        let live_address = live.local_addr().unwrap();
        let dead_address = {
            let closed = TcpListener::bind(&handle, any, 16).unwrap();
            closed.local_addr().unwrap()
        };
        let dial = dial_of(live_address, None);
        let timer = ManualTimer::new();
        let both = dial
            .class_with(&handle, &timer, async move {
                Ok(vec![dead_address, live_address])
            })
            .await;
        assert_eq!(both, None, "the dead address first");
        assert_eq!(
            class_at(&handle, &dial, dead_address).await,
            Some(Class::Refused)
        );
        let none = dial
            .class_with(&handle, &timer, async { Ok(Vec::new()) })
            .await;
        assert_eq!(none, Some(Class::Dns));
    });
}

#[test]
fn a_server_that_never_answers_the_handshake_is_a_timeout() {
    support::run(|handle| async move {
        let listener = TcpListener::bind(&handle, "127.0.0.1:0".parse().unwrap(), 16).unwrap();
        let address = listener.local_addr().unwrap();
        let ca = authority();
        let dial = dial_of(address, Some(Roots::new(system_of(&ca), None)));
        let timer = Arc::new(ManualTimer::new());
        let (dialled, clock) = (handle.clone(), Arc::clone(&timer));
        let task = handle.spawn(async move {
            dial.class_with(&dialled, &*clock, async move { Ok(vec![address]) })
                .await
        });
        let (stream, _) = listener.accept().await.unwrap();
        let mut hello = [0_u8; 1];
        stream.read_exact(&mut hello).await.unwrap();
        timer.advance(BOUND);
        until("the dial ended", || task.is_finished()).await;
        assert_eq!(task.await.unwrap(), Some(Class::Timeout));
    });
}

#[test]
fn a_server_reply_text_cannot_steer_the_class() {
    for text in [
        "Connection refused (os error 111)",
        "failed to lookup address information",
        "invalid username-password pair",
    ] {
        let err = ClientError::Server(ServerError::parse(text.as_bytes()));
        assert_eq!(classify_check(&err), Class::Other, "{text}");
    }
}

#[test]
fn a_check_error_is_classed_by_its_kind() {
    let reply = |text: &str| ClientError::Server(ServerError::parse(text.as_bytes()));
    let cases = [
        ("no answer", ClientError::Timeout, Class::Timeout),
        (
            "refused",
            ClientError::Connection("refused"),
            Class::Refused,
        ),
        (
            "no such name",
            ClientError::Connection("the name does not resolve"),
            Class::Dns,
        ),
        (
            "lost",
            ClientError::Connection("closed by the server"),
            Class::Other,
        ),
        (
            "no permission",
            reply("NOPERM User x has no permissions to run the 'ping' command"),
            Class::Permission,
        ),
        (
            "wrong password",
            reply("WRONGPASS invalid pair"),
            Class::Auth,
        ),
        (
            "no login",
            reply("NOAUTH Authentication required."),
            Class::Auth,
        ),
        ("other reply", reply("ERR something"), Class::Other),
        ("no primary", ClientError::NoPrimary, Class::Other),
    ];
    for (name, err, want) in cases {
        assert_eq!(classify_check(&err), want, "{name}");
    }
}

/// The name a certificate is checked against is the address host, so a `tls.serverName` is refused instead of being
/// ignored.
#[test]
fn a_tls_server_name_is_refused_while_the_client_cannot_take_it() {
    support::run(|handle| async move {
        let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:6379\"], tls: {enable: true, serverName: cache.example.internal}}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
        let bootstrap = sr_config::Bootstrap::from_yaml(yaml).unwrap();
        let Some(sr_config::Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
            panic!("no valkey connection");
        };
        let timer: Arc<dyn sr_rt::Timer> = Arc::new(ManualTimer::new());
        let err = sr_valkey::ValkeyStore::connect_with(
            (&handle, &timer),
            "v",
            conn,
            &sr_valkey::GlideOptions::default(),
            &|_| None,
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(err, sr_valkey::ValkeyBuildError::NotSupported(_, what) if what.starts_with("tls.serverName")),
            "{err}"
        );
    });
}
