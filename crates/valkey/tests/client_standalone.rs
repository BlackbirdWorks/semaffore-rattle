//! The standalone client over several addresses: which node is the primary, and where reads go.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::Arc;

use sr_resp::Value;
use sr_rt::{Handle, ManualTimer, Timer};
use sr_valkey::client::{ClientError, Discovery, Pipeline, Settings, Standalone};
use support::{bulk, run, send, Act, Fake};

const DENIED: &str = "-NOPERM User relay has no permissions to run the 'info' command\r\n";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Primary,
    Replica,
    Denied,
}

fn node(handle: &Handle, role: Role, name: &'static str) -> Fake {
    Fake::start(handle, move |_, words| match words[0].as_str() {
        "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
        "INFO" => match role {
            Role::Primary => {
                Act::Send(bulk("# Replication\r\nrole:master\r\nconnected_slaves:1").into_bytes())
            }
            Role::Replica => {
                Act::Send(bulk("# Replication\r\nrole:slave\r\nmaster_host:x").into_bytes())
            }
            Role::Denied => send(DENIED),
        },
        "GET" => Act::Send(bulk(name).into_bytes()),
        _ => send("+OK\r\n"),
    })
}

fn settings(fake: &Fake) -> Settings {
    Settings::new(fake.address.ip().to_string(), fake.address.port())
}

fn timer() -> Arc<dyn Timer> {
    Arc::new(ManualTimer::new())
}

fn get() -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("GET").arg("k");
    pipeline
}

fn answered(name: &str) -> Result<Vec<Value>, ClientError> {
    Ok(vec![Value::Bulk(name.as_bytes().to_vec())])
}

fn asked(fake: &Fake) -> bool {
    fake.log.words().iter().any(|c| c == "INFO REPLICATION")
}

/// An address nothing listens on.
fn dead() -> Settings {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    Settings::new("127.0.0.1".to_owned(), port)
}

#[test]
fn the_primary_takes_the_requests_wherever_it_is_listed() {
    run(|handle| async move {
        for (name, at) in [("first", 0), ("middle", 1), ("last", 2)] {
            let mut nodes = vec![
                node(&handle, Role::Replica, "replica-a"),
                node(&handle, Role::Replica, "replica-b"),
            ];
            nodes.insert(at, node(&handle, Role::Primary, "primary"));
            let all = nodes.iter().map(settings).collect();
            let client = Standalone::connect(&handle, timer(), all, Discovery::Ask)
                .await
                .unwrap();
            assert_eq!(client.send(&get()).await, answered("primary"), "{name}");
            let mut replicas = Vec::new();
            for _ in 0..2 {
                replicas.push(client.read_replica(&get()).await.unwrap());
            }
            assert_ne!(replicas[0], replicas[1], "{name}: the replicas take turns");
            assert!(
                !replicas.contains(&answered("primary").unwrap()),
                "{name}: {replicas:?}"
            );
            assert!(nodes.iter().all(asked), "{name}");
            client.close().await;
            for fake in nodes {
                fake.stop().await;
            }
        }
    });
}

#[test]
fn a_primary_alone_answers_the_replica_reads_too() {
    run(|handle| async move {
        let fake = node(&handle, Role::Primary, "primary");
        let client = Standalone::connect(&handle, timer(), vec![settings(&fake)], Discovery::Ask)
            .await
            .unwrap();
        assert_eq!(client.read_replica(&get()).await, answered("primary"));
        client.close().await;
        fake.stop().await;
    });
}

#[test]
fn an_endpoint_with_no_usable_primary_fails_the_connect() {
    run(|handle| async move {
        for (name, roles, down) in [
            ("replicas only", vec![Role::Replica, Role::Replica], false),
            ("a replica and a dead address", vec![Role::Replica], true),
            ("nothing listens", vec![], true),
            ("INFO refused", vec![Role::Denied], false),
        ] {
            let nodes: Vec<Fake> = roles.iter().map(|r| node(&handle, *r, "n")).collect();
            let mut all: Vec<Settings> = nodes.iter().map(settings).collect();
            if down {
                all.push(dead());
            }
            let error = Standalone::connect(&handle, timer(), all, Discovery::Ask)
                .await
                .err()
                .unwrap();
            match name {
                "replicas only" | "a replica and a dead address" => {
                    assert_eq!(error, ClientError::NoPrimary, "{name}");
                    assert_eq!(error.to_string(), "No primary node found", "{name}");
                }
                "nothing listens" => {
                    assert_eq!(error, ClientError::Connection("refused"), "{name}");
                }
                _ => {
                    let server = error.server_error().unwrap();
                    assert_eq!(server.code(), Some("NOPERM"), "{name}");
                    assert_eq!(server.named_command(), Some("info".to_owned()), "{name}");
                }
            }
            for fake in nodes {
                fake.stop().await;
            }
        }
    });
}

#[test]
fn a_dead_address_does_not_keep_the_primary_out() {
    run(|handle| async move {
        let fake = node(&handle, Role::Primary, "primary");
        let all = vec![dead(), settings(&fake)];
        let client = Standalone::connect(&handle, timer(), all, Discovery::Ask)
            .await
            .unwrap();
        assert_eq!(client.send(&get()).await, answered("primary"));
        client.close().await;
        fake.stop().await;
    });
}

#[test]
fn a_static_endpoint_is_trusted_as_given() {
    run(|handle| async move {
        for (name, lazy) in [("connected at once", false), ("lazy", true)] {
            let fake = node(&handle, Role::Replica, "replica");
            let client = if lazy {
                let client = Standalone::lazy(&handle, timer(), settings(&fake));
                assert_eq!(fake.log.accepted(), 0, "{name}");
                client
            } else {
                let all = vec![settings(&fake)];
                Standalone::connect(&handle, timer(), all, Discovery::Static)
                    .await
                    .unwrap()
            };
            assert_eq!(client.send(&get()).await, answered("replica"), "{name}");
            assert_eq!(client.read_replica(&get()).await, answered("replica"));
            assert!(!asked(&fake), "{name}");
            client.close().await;
            fake.stop().await;
        }
    });
}
