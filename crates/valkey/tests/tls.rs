//! Rows of semaffore `tests/valkey.rs` about TLS and the classes of the start check. The certificates are made at run
//! time, so no key is committed.
//!
//! The rows run on the scripted server. The row against a real one needs `SR_VALKEY_TLS=127.0.0.1:<port>`, a server
//! with the material of `SR_VALKEY_TLS_DIR`; with the directory set and empty, `write_the_material_of_the_tls_server`
//! writes it, to be run before the server is started.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::{Check, Class};
use sr_core::segments::{Command, DialState, ProbePlan, ProbeSegment, Reply, Store, StoreError};
use sr_rt::{Handle, ManualTimer, ThreadTimer, Timer};
use sr_tls::{Rustls, ServerSettings, TlsBackend, Version};
use sr_valkey::{GlideOptions, ValkeyStore};
use store_support::{free_port, members, store_with};
use support::{bulk, run, send, until, Act, Fake, Held};

struct Material {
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

fn material() -> Material {
    let made = sr_tls_ffi::test_certs_new("localhost\n127.0.0.1", 1_000_000_000, 4_000_000_000);
    Material {
        ca: text(|out| sr_tls_ffi::test_certs_ca_pem(&made, out)),
        cert: text(|out| sr_tls_ffi::test_certs_cert_pem(&made, out)),
        key: text(|out| sr_tls_ffi::test_certs_key_pem(&made, out)),
    }
}

/// A file of this test run, in the build's own scratch directory.
fn scratch(name: &str, content: &[u8]) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("valkey-{}-{name}", std::process::id()));
    std::fs::write(&path, content).unwrap();
    path
}

fn answers(words: &[String]) -> Act {
    match words[0].as_str() {
        "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
        "INFO" => send(&bulk("role:master\r\n")),
        "CLUSTER" => send("-ERR This instance has cluster support disabled\r\n"),
        "SMISMEMBER" => send("*1\r\n:1\r\n"),
        _ => send("+PONG\r\n"),
    }
}

fn tls_fake(handle: &Handle, material: &Material) -> Fake {
    let server = Rustls
        .server(
            &material.cert,
            &material.key,
            &ServerSettings::new(&[], Version::Tls12),
        )
        .unwrap();
    Fake::start_tls(handle, Some(Arc::new(server)), |_, words| answers(words))
}

fn with_bundle(ca: &Path) -> String {
    format!(
        ", tls: {{enable: true, caBundleFile: \"{}\"}}",
        ca.display()
    )
}

async fn open(handle: &Handle, timer: &Arc<dyn Timer>, port: u16, extra: &str) -> Arc<ValkeyStore> {
    let extra = format!(", atomic: false, lookupTimeout: 2s{extra}");
    let options = GlideOptions::default();
    Arc::new(store_with(handle, timer, &[port], &extra, &options).await)
}

/// The lookup of `alice` once the first dial has ended.
async fn lookup(store: &Arc<ValkeyStore>) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
    until("the first dial ended", || {
        store.dial_state() != DialState::Connecting
    })
    .await;
    store.round_trip(&members("seg:s")).await
}

fn member() -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
    Ok(vec![Ok(Reply::Flags(vec![true]))])
}

/// The CA of the connection is trusted and no other: without it, and with another one, the lookup fails and never
/// answers.
#[test]
fn tls_with_a_generated_ca_passed_in_the_connection() {
    let server = material();
    let ca = scratch("ca.crt", &server.ca);
    let other = scratch("other-ca.crt", &material().ca);
    for (name, extra, trusted) in [
        ("the CA of the server", with_bundle(&ca), true),
        ("no CA", ", tls: {enable: true}".to_owned(), false),
        ("another CA", with_bundle(&other), false),
    ] {
        run(|handle| async {
            let handle = handle;
            let timer: Arc<dyn Timer> = Arc::new(ThreadTimer::new().unwrap());
            let fake = tls_fake(&handle, &server);
            let extra = format!("{extra}, timeouts: {{connect: 30s, io: 30s}}");
            let store = open(&handle, &timer, fake.address.port(), &extra).await;
            let got = lookup(&store).await;
            if trusted {
                assert_eq!(got, member(), "{name}");
            } else {
                assert!(got.is_err(), "{name}: {got:?}");
                assert!(
                    !fake.log.words().iter().any(|w| w.starts_with("SMISMEMBER")),
                    "{name}: a lookup reached an untrusted server"
                );
            }
            store.close().await;
            fake.stop().await;
        });
    }
}

fn probed() -> ProbePlan {
    ProbePlan::of(&[ProbeSegment {
        name: "lookup".to_owned(),
        layout: sr_config::Layout::Set,
        key: "k:lookup".to_owned(),
        missing: sr_config::MissingKey::NotMember,
        snapshot: false,
        version_key: None,
        meta_key: None,
    }])
}

/// The class of each way a store cannot be reached or refuses, as the start check gives it.
#[test]
fn the_start_check_classes_of_real_errors() {
    let server = material();
    let ca = scratch("classes-ca.crt", &server.ca);
    let password = scratch("password", b"d3Jvbmc=");
    let wrong = format!(", password: {{fromFile: \"{}\"}}", password.display());
    let tls_on = ", tls: {enable: true}".to_owned();
    #[derive(Clone, Copy)]
    enum Server {
        Closed,
        NoName,
        Silent,
        Tls,
        Plain,
        Locked,
    }
    let rows = [
        (
            "refused (closed port)",
            Server::Closed,
            String::new(),
            Class::Refused,
        ),
        ("dns (.invalid)", Server::NoName, String::new(), Class::Dns),
        (
            "timeout (accepts, never answers)",
            Server::Silent,
            String::new(),
            Class::Timeout,
        ),
        (
            "tls, untrusted certificate",
            Server::Tls,
            tls_on.clone(),
            Class::Tls,
        ),
        (
            "tls, another CA",
            Server::Tls,
            with_bundle(&scratch("classes-other.crt", &material().ca)),
            Class::Tls,
        ),
        (
            "tls on against a plaintext server",
            Server::Plain,
            tls_on.clone(),
            Class::Timeout,
        ),
        (
            "tls on against a server that never answers",
            Server::Silent,
            tls_on,
            Class::Timeout,
        ),
        ("auth, wrong password", Server::Locked, wrong, Class::Auth),
        (
            "auth, no password",
            Server::Locked,
            String::new(),
            Class::Auth,
        ),
        ("trusted", Server::Tls, with_bundle(&ca), Class::NotUsed),
    ];
    for (name, kind, extra, want) in rows {
        run(|handle| async {
            let handle = handle;
            let timer: Arc<dyn Timer> = Arc::new(ThreadTimer::new().unwrap());
            let fake = match kind {
                Server::Closed | Server::NoName => None,
                Server::Silent => Some(Fake::start(&handle, |_, _| Act::Mute)),
                // a plaintext server waits for the end of a line the handshake does not have
                Server::Plain => Some(Fake::start(&handle, |_, _| Act::Mute)),
                Server::Tls => Some(tls_fake(&handle, &server)),
                Server::Locked => Some(Fake::start(&handle, |_, words| match words[0].as_str() {
                    "HELLO" if words.len() > 2 => {
                        send("-WRONGPASS invalid username-password pair or user is disabled.\r\n")
                    }
                    _ => send("-NOAUTH Authentication required.\r\n"),
                })),
            };
            let port = fake.as_ref().map_or_else(free_port, |f| f.address.port());
            let bound = format!(", timeouts: {{connect: 2s, io: 2s}}{extra}");
            let store = if matches!(kind, Server::NoName) {
                Arc::new(named(&handle, &timer, "nohost.invalid:6379", &bound).await)
            } else {
                open(&handle, &timer, port, &bound).await
            };
            if want != Class::NotUsed {
                store.declare(&probed());
            }
            assert_eq!(store.probe().await, Check::Failed(want, ""), "{name}");
            store.close().await;
            if let Some(fake) = fake {
                fake.stop().await;
            }
        });
    }
}

async fn named(handle: &Handle, timer: &Arc<dyn Timer>, address: &str, extra: &str) -> ValkeyStore {
    let mut conn = store_support::connection(&[1], extra);
    conn.addresses = vec![address.to_owned()];
    let options = GlideOptions::default();
    ValkeyStore::connect_with((handle, timer), "v", &conn, &options, &|_| None)
        .await
        .unwrap()
}

/// The look at the address has a connect timeout of its own: handshakes that each take more than half of it leave the
/// client its whole bound.
#[test]
fn a_slow_tls_handshake_does_not_take_the_budget_of_the_client() {
    let server = material();
    let ca = scratch("slow-ca.crt", &server.ca);
    run(|handle| async {
        let handle = handle;
        let clock = Arc::new(ManualTimer::new());
        let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
        let fake = tls_fake(&handle, &server);
        let held = Held::start(&handle, fake.address);
        let extra = format!("{}, timeouts: {{connect: 5s}}", with_bundle(&ca));
        let store = open(&handle, &timer, held.address.port(), &extra).await;
        // three connections, three seconds each: longer than one connect timeout
        for connection in 1..=3 {
            until("the connection is held", || held.taken() >= connection).await;
            assert_eq!(store.dial_state(), DialState::Connecting, "{connection}");
            clock.advance(Duration::from_secs(3));
            held.release();
        }
        until("connected", || {
            held.release();
            store.dial_state() == DialState::Connected
        })
        .await;
        assert_eq!(lookup(&store).await, member());
        store.close().await;
        held.stop().await;
        fake.stop().await;
    });
}

/// The directory of the material of a real TLS server, when the variable names one.
fn material_directory() -> Option<PathBuf> {
    let directory = std::env::var_os("SR_VALKEY_TLS_DIR").map(PathBuf::from);
    if directory.is_none() {
        eprintln!("skipped: set SR_VALKEY_TLS_DIR=<directory> (and SR_VALKEY_TLS) to use a real TLS server");
    }
    directory
}

#[test]
fn write_the_material_of_the_tls_server() {
    let Some(directory) = material_directory() else {
        return;
    };
    if directory.join("ca.crt").exists() {
        return;
    }
    let made = material();
    for (name, content) in [
        ("server.crt", &made.cert),
        ("server.key", &made.key),
        ("ca.crt", &made.ca),
    ] {
        std::fs::write(directory.join(name), content).unwrap();
    }
}

#[test]
fn tls_against_a_real_server() {
    let Some(directory) = material_directory() else {
        return;
    };
    let Some(port) = std::env::var("SR_VALKEY_TLS")
        .ok()
        .and_then(|a| a.strip_prefix("127.0.0.1:")?.parse::<u16>().ok())
    else {
        eprintln!("skipped: set SR_VALKEY_TLS=127.0.0.1:<port> to run against a real TLS server");
        return;
    };
    let other = scratch("real-other.crt", &material().ca);
    for (name, extra, want) in [
        ("the CA", with_bundle(&directory.join("ca.crt")), None),
        (
            "no CA",
            ", tls: {enable: true}".to_owned(),
            Some(Class::Tls),
        ),
        ("another CA", with_bundle(&other), Some(Class::Tls)),
    ] {
        run(|handle| async {
            let handle = handle;
            let timer: Arc<dyn Timer> = Arc::new(ThreadTimer::new().unwrap());
            let extra = format!("{extra}, timeouts: {{connect: 30s, io: 30s}}");
            let store = open(&handle, &timer, port, &extra).await;
            store.declare(&probed());
            let got = lookup(&store).await;
            match want {
                None => {
                    let write = [Command::Members {
                        key: "sr:tls".to_owned(),
                        ids: vec!["alice".to_owned()],
                    }];
                    let added = vec!["SADD".to_owned(), "sr:tls".to_owned(), "alice".to_owned()];
                    assert_eq!(store.transaction(&[added]).await, Ok(vec![None]), "{name}");
                    assert_eq!(store.round_trip(&write).await, member(), "{name}");
                    assert_eq!(store.probe().await, Check::Passed, "{name}");
                }
                Some(class) => {
                    assert!(got.is_err(), "{name}: {got:?}");
                    assert_eq!(store.probe().await, Check::Failed(class, ""), "{name}");
                }
            }
            store.close().await;
        });
    }
}
