//! Which client a connection gets, against the scripted server.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::Arc;
use std::time::Duration;

use sr_config::{Bootstrap, Connection, ValkeyConnection};
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{Handle, ManualTimer};
use sr_valkey::client::ClientError;
use sr_valkey::topology::{connect, Topology};
use sr_valkey::{Client, GlideOptions, Link, ReadFrom};
use support::{bulk, send, Fake};

const NO_CLUSTER: &str = "-ERR This instance has cluster support disabled\r\n";

fn connection(extra: &str) -> ValkeyConnection {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:6379\"]{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

#[test]
fn the_settings_say_which_client_is_made() {
    let plain = GlideOptions::default();
    let cases = [
        ("nothing set", "", plain.clone(), Topology::Detect),
        (
            "cluster in the code",
            ", forceSingleClient: true",
            GlideOptions {
                cluster: true,
                ..plain.clone()
            },
            Topology::Cluster,
        ),
        (
            "one client forced",
            ", forceSingleClient: true",
            plain.clone(),
            Topology::Single,
        ),
        (
            "a read-only endpoint",
            "",
            GlideOptions {
                read_only_endpoint: true,
                ..plain.clone()
            },
            Topology::Single,
        ),
        (
            "a read strategy",
            "",
            GlideOptions {
                read_from: Some(ReadFrom::PreferReplica),
                ..plain
            },
            Topology::Single,
        ),
    ];
    for (name, extra, options, want) in cases {
        assert_eq!(Topology::of(&connection(extra), &options), want, "{name}");
    }
}

/// A primary that answers `CLUSTER SLOTS` with `slots`, or with its own slots when `slots` is empty.
fn node(handle: &Handle, slots: &'static str) -> Fake {
    let own = Arc::new(std::sync::OnceLock::<u16>::new());
    let port = Arc::clone(&own);
    let fake = Fake::start(handle, move |_, words| match words[0].as_str() {
        "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
        "INFO" => send(&bulk("role:master\r\n")),
        "CLUSTER" if slots.is_empty() => {
            let port = port.get().copied().unwrap_or_default();
            send(&format!(
                "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n{}:{port}\r\n",
                bulk("127.0.0.1")
            ))
        }
        "CLUSTER" => send(slots),
        _ => send("+OK\r\n"),
    });
    own.set(fake.address.port()).unwrap();
    fake
}

fn link(handle: &Handle, fakes: &[&Fake], db: i64) -> Link {
    Link {
        handle: handle.clone(),
        timer: Arc::new(ManualTimer::new()),
        addresses: fakes
            .iter()
            .map(|fake| ("127.0.0.1".to_owned(), fake.address.port()))
            .collect(),
        read_from: ReadFrom::Primary,
        io_timeout: Duration::from_secs(1),
        connect_timeout: Duration::from_secs(5),
        write_timeout: std::time::Duration::from_secs(10),
        tls: None,
        credentials: None,
        db,
        read_only_endpoint: false,
    }
}

#[derive(Debug, PartialEq)]
enum Made {
    Standalone,
    Cluster,
    Refused(Option<String>),
}

async fn made(link: &Link, topology: Topology, log: &Logger) -> Made {
    match connect(link, topology, "v", log).await {
        Ok(client) => {
            let made = match &client {
                Client::Standalone(_) => Made::Standalone,
                Client::Cluster(_) => Made::Cluster,
            };
            client.close().await;
            made
        }
        Err(err) => Made::Refused(err.server_error().and_then(|e| e.code()).map(str::to_owned)),
    }
}

#[test]
fn the_server_is_asked_whether_it_is_a_cluster() {
    support::run(|handle| async move {
        let log = Logger::disabled();
        let cases: [(&str, &'static str, usize, Made); 5] = [
            ("its slots", "", 1, Made::Cluster),
            ("support disabled", NO_CLUSTER, 1, Made::Standalone),
            (
                "the command not allowed",
                "-ERR command is not allowed\r\n",
                1,
                Made::Standalone,
            ),
            (
                "two addresses that are no cluster",
                NO_CLUSTER,
                2,
                Made::Refused(Some("ERR".to_owned())),
            ),
            (
                "another reply",
                "-LOADING the dataset is loading\r\n",
                1,
                Made::Refused(Some("LOADING".to_owned())),
            ),
        ];
        for (name, slots, addresses, want) in cases {
            let fakes: Vec<Fake> = (0..addresses).map(|_| node(&handle, slots)).collect();
            let link = link(&handle, &fakes.iter().collect::<Vec<_>>(), 0);
            assert_eq!(made(&link, Topology::Detect, &log).await, want, "{name}");
            for fake in fakes {
                fake.stop().await;
            }
        }
    });
}

#[test]
fn a_forced_client_asks_nothing() {
    support::run(|handle| async move {
        let fake = node(&handle, "");
        let link = link(&handle, &[&fake], 0);
        let log = Logger::disabled();
        assert_eq!(made(&link, Topology::Single, &log).await, Made::Standalone);
        assert!(!fake.log.words().iter().any(|w| w == "CLUSTER SLOTS"));
        fake.stop().await;
    });
}

#[test]
fn a_database_number_on_a_cluster_is_refused_with_a_line() {
    support::run(|handle| async move {
        let fake = node(&handle, "");
        let link = link(&handle, &[&fake], 2);
        let lines = Arc::new(Capture::default());
        let log = Logger::new(Format::Text, Level::Info, lines.clone());
        assert_eq!(
            made(&link, Topology::Detect, &log).await,
            Made::Refused(Some("ERR".to_owned()))
        );
        assert_eq!(
            lines.lines_with("a database number (db) is not supported, the connection is not made"),
            1
        );
        fake.stop().await;
    });
}

#[test]
fn a_user_who_may_not_ask_the_role_gets_the_address_as_given() {
    support::run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
            "INFO" => send("-NOPERM User x has no permissions to run the 'info' command\r\n"),
            _ => send("+OK\r\n"),
        });
        let link = link(&handle, &[&fake], 0);
        let log = Logger::disabled();
        assert_eq!(made(&link, Topology::Single, &log).await, Made::Standalone);
        let none = Link {
            addresses: Vec::new(),
            ..link
        };
        assert!(matches!(
            connect(&none, Topology::Single, "v", &log).await,
            Err(ClientError::Connection("no address"))
        ));
        fake.stop().await;
    });
}
