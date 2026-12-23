//! The cluster client against fake nodes: routing by slot, redirects, the reads of the slots.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_resp::Value;
use sr_rt::{Handle, ManualTimer, Timer};
use sr_valkey::client::{ClientError, Cluster, ClusterSettings, Pipeline, Settings};
use support::{bulk, run, send, until, Act, Fake};

/// A slot of the first node and one of the second.
const LOW: u16 = 10;
const HIGH: u16 = 9000;

/// What a node answers to a `GET` it is not asked to serve.
#[derive(Clone, Copy)]
enum Says {
    /// Its own name.
    Value,
    /// `MOVED` or `ASK` to the other node.
    Redirect(&'static str),
    /// `ASK` to the other node; the other node serves it after `ASKING` only.
    Ask,
}

#[derive(Default)]
struct Plan {
    slots: String,
    ports: Vec<u16>,
}

struct Nodes {
    fakes: Vec<Fake>,
}

fn range(start: u16, end: u16, host: &str, ports: &[u16]) -> String {
    let mut text = format!("*{}\r\n:{start}\r\n:{end}\r\n", 2 + ports.len());
    for port in ports {
        text += &format!("*2\r\n{}:{port}\r\n", bulk(host));
    }
    text
}

/// Two primaries, the first with a replica: the third fake. The script of a node is given by its index.
fn nodes(handle: &Handle, says: [Says; 3], host: &'static str) -> Nodes {
    let plan = Arc::new(Mutex::new(Plan::default()));
    let fakes: Vec<Fake> = (0..3)
        .map(|at| {
            let plan = Arc::clone(&plan);
            let queued = Mutex::new((false, Vec::<String>::new()));
            Fake::start(handle, move |_, words| {
                let plan = plan.lock().unwrap();
                let other = plan.ports[usize::from(at == 0)];
                let mut queued = queued.lock().unwrap();
                let get = |word: &str| match says[at] {
                    Says::Value => bulk(&format!("{word}@{at}")),
                    Says::Redirect(kind) => format!("-{kind} {LOW} 127.0.0.1:{other}\r\n"),
                    Says::Ask => format!("-ASK {LOW} :{other}\r\n"),
                };
                match words[0].as_str() {
                    "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
                    "CLUSTER" => send(&plan.slots),
                    "MULTI" => {
                        *queued = (true, Vec::new());
                        send("+OK\r\n")
                    }
                    "EXEC" => {
                        queued.0 = false;
                        let results = std::mem::take(&mut queued.1);
                        if results.iter().any(|r| r.starts_with('-')) {
                            send("-EXECABORT Transaction discarded\r\n")
                        } else {
                            send(&format!("*{}\r\n{}", results.len(), results.concat()))
                        }
                    }
                    "GET" if queued.0 => {
                        let reply = get(&words[1]);
                        let refused = reply.starts_with('-');
                        queued.1.push(reply.clone());
                        send(if refused { &reply } else { "+QUEUED\r\n" })
                    }
                    "GET" => send(&get(&words[1])),
                    _ => send("+OK\r\n"),
                }
            })
        })
        .collect();
    let ports: Vec<u16> = fakes.iter().map(|f| f.address.port()).collect();
    let slots = format!(
        "*2\r\n{}{}",
        range(0, 8191, host, &[ports[0], ports[2]]),
        range(8192, 16383, host, &[ports[1]])
    );
    *plan.lock().unwrap() = Plan { slots, ports };
    Nodes { fakes }
}

impl Nodes {
    fn settings(&self, lazy: bool) -> ClusterSettings {
        ClusterSettings {
            seeds: vec![("127.0.0.1".to_owned(), self.fakes[0].address.port())],
            node: Settings::new(String::new(), 0),
            lazy,
        }
    }

    fn words(&self, at: usize) -> Vec<String> {
        let words = self.fakes[at].log.words();
        words
            .into_iter()
            .filter(|w| {
                ["GET", "ASKING", "MULTI", "EXEC"]
                    .iter()
                    .any(|c| w.starts_with(c))
            })
            .collect()
    }

    fn slot_reads(&self) -> usize {
        self.fakes
            .iter()
            .flat_map(|f| f.log.words())
            .filter(|w| w == "CLUSTER SLOTS")
            .count()
    }

    async fn stop(self) {
        for fake in self.fakes {
            fake.stop().await;
        }
    }
}

fn manual() -> (Arc<ManualTimer>, Arc<dyn Timer>) {
    let timer = Arc::new(ManualTimer::new());
    let shared: Arc<dyn Timer> = timer.clone();
    (timer, shared)
}

fn get(atomic: bool) -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("GET").arg("k");
    if atomic {
        pipeline.atomic();
    }
    pipeline
}

fn value(text: &str) -> Value {
    Value::Bulk(text.as_bytes().to_vec())
}

async fn open(handle: &Handle, nodes: &Nodes) -> Cluster {
    let (_, timer) = manual();
    Cluster::connect(handle, timer, nodes.settings(false))
        .await
        .unwrap()
}

#[test]
fn a_request_goes_to_the_primary_of_its_slot() {
    run(|handle| async move {
        for (name, host) in [
            ("named hosts", "127.0.0.1"),
            ("the host that was asked", ""),
        ] {
            let nodes = nodes(&handle, [Says::Value; 3], host);
            let client = open(&handle, &nodes).await;
            for (slot, want) in [(LOW, "k@0"), (HIGH, "k@1")] {
                let got = client.send(slot, &get(false)).await;
                assert_eq!(got, Ok(vec![value(want)]), "{name}: {slot}");
            }
            let want: Vec<(String, u16)> = nodes.fakes[..2]
                .iter()
                .map(|f| ("127.0.0.1".to_owned(), f.address.port()))
                .collect();
            let mut primaries = client.primaries();
            primaries.sort_by_key(|(_, port)| want.iter().position(|(_, p)| p == port));
            assert_eq!(primaries, want, "{name}");
            client.close().await;
            nodes.stop().await;
        }
    });
}

#[test]
fn a_replica_read_goes_to_a_replica_that_was_told_readonly() {
    run(|handle| async move {
        let nodes = nodes(&handle, [Says::Value; 3], "127.0.0.1");
        let client = open(&handle, &nodes).await;
        assert_eq!(
            client.read_replica(LOW, &get(false)).await,
            Ok(vec![value("k@2")])
        );
        // a range with no replica reads its primary
        assert_eq!(
            client.read_replica(HIGH, &get(false)).await,
            Ok(vec![value("k@1")])
        );
        assert!(nodes.fakes[2].log.words().iter().any(|w| w == "READONLY"));
        for at in [0, 1] {
            assert!(!nodes.fakes[at].log.words().iter().any(|w| w == "READONLY"));
        }
        client.close().await;
        nodes.stop().await;
    });
}

#[test]
fn a_redirect_is_followed_once() {
    run(|handle| async move {
        let cases: [(&str, Says, bool, &[&str]); 4] = [
            ("moved", Says::Redirect("MOVED"), false, &["GET k"]),
            ("ask", Says::Ask, false, &["ASKING", "GET k"]),
            (
                "moved in a transaction",
                Says::Redirect("MOVED"),
                true,
                &["MULTI", "GET k", "EXEC"],
            ),
            (
                "ask in a transaction",
                Says::Ask,
                true,
                &["ASKING", "MULTI", "GET k", "EXEC"],
            ),
        ];
        for (name, says, atomic, at_target) in cases {
            let nodes = nodes(&handle, [says, Says::Value, Says::Value], "127.0.0.1");
            let client = open(&handle, &nodes).await;
            let got = client.send(LOW, &get(atomic)).await;
            assert_eq!(got, Ok(vec![value("k@1")]), "{name}");
            assert_eq!(nodes.words(1), at_target, "{name}");
            client.close().await;
            nodes.stop().await;
        }
    });
}

#[test]
fn a_second_redirect_is_the_answer() {
    run(|handle| async move {
        let says = [
            Says::Redirect("MOVED"),
            Says::Redirect("MOVED"),
            Says::Value,
        ];
        let nodes = nodes(&handle, says, "127.0.0.1");
        let client = open(&handle, &nodes).await;
        let got = client.send(LOW, &get(false)).await.unwrap();
        assert!(
            matches!(got.first(), Some(Value::Error(text)) if text.starts_with(b"MOVED")),
            "{got:?}"
        );
        assert_eq!((nodes.words(0).len(), nodes.words(1).len()), (1, 1));
        client.close().await;
        nodes.stop().await;
    });
}

#[test]
fn a_moved_slot_has_the_slots_read_again_and_so_does_the_period() {
    run(|handle| async move {
        let says = [Says::Redirect("MOVED"), Says::Value, Says::Value];
        let nodes = nodes(&handle, says, "127.0.0.1");
        let (timer, shared) = manual();
        let client = Cluster::connect(&handle, shared, nodes.settings(false))
            .await
            .unwrap();
        assert_eq!(nodes.slot_reads(), 1);
        client.send(LOW, &get(false)).await.unwrap();
        until("the read after MOVED", || client.refreshes() == 1).await;
        assert_eq!(nodes.slot_reads(), 2);
        // the pause between two reads, then the period
        until("the refresh waits", || {
            timer.advance(Duration::from_secs(1));
            client.refreshes() >= 2 || timer.sleepers() >= 1
        })
        .await;
        until("the periodic read", || {
            timer.advance(Duration::from_secs(60));
            client.refreshes() >= 3
        })
        .await;
        client.close().await;
        nodes.stop().await;
    });
}

#[test]
fn the_connect_needs_a_seed_that_answers_and_every_primary() {
    run(|handle| async move {
        let dead = || {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            (
                "127.0.0.1".to_owned(),
                listener.local_addr().unwrap().port(),
            )
        };
        let (_, timer) = manual();

        let good = nodes(&handle, [Says::Value; 3], "127.0.0.1");
        let mut settings = good.settings(false);
        settings.seeds.insert(0, dead());
        let client = Cluster::connect(&handle, Arc::clone(&timer), settings)
            .await
            .unwrap();
        client.close().await;

        let mut settings = good.settings(false);
        settings.seeds = vec![dead()];
        let error = Cluster::connect(&handle, Arc::clone(&timer), settings).await;
        assert_eq!(error.err(), Some(ClientError::Connection("refused")));

        let Nodes { mut fakes } = good;
        fakes.remove(1).stop().await;
        let nodes = Nodes { fakes };
        let eager = Cluster::connect(&handle, Arc::clone(&timer), nodes.settings(false)).await;
        assert_eq!(eager.err(), Some(ClientError::Connection("refused")));
        let lazy = Cluster::connect(&handle, timer, nodes.settings(true))
            .await
            .unwrap();
        assert_eq!(
            lazy.send(LOW, &get(false)).await,
            Ok(vec![value("k@0")]),
            "a primary that is down costs its own slots only"
        );
        lazy.close().await;
        nodes.stop().await;
    });
}

#[test]
fn a_server_that_is_no_cluster_refuses_the_connect_with_its_reply() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
            "CLUSTER" => send("-ERR This instance has cluster support disabled\r\n"),
            _ => send("+OK\r\n"),
        });
        let (_, timer) = manual();
        let settings = ClusterSettings {
            seeds: vec![("127.0.0.1".to_owned(), fake.address.port())],
            node: Settings::new(String::new(), 0),
            lazy: false,
        };
        let error = Cluster::connect(&handle, timer, settings).await.err();
        let server = error.as_ref().and_then(ClientError::server_error).unwrap();
        assert_eq!(server.code(), Some("ERR"));
        fake.stop().await;
    });
}

#[test]
fn a_slot_that_no_node_serves_is_a_connection_failure() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
            "CLUSTER" => Act::Send(b"*0\r\n".to_vec()),
            _ => send("+OK\r\n"),
        });
        let (_, timer) = manual();
        let settings = ClusterSettings {
            seeds: vec![("127.0.0.1".to_owned(), fake.address.port())],
            node: Settings::new(String::new(), 0),
            lazy: false,
        };
        let client = Cluster::connect(&handle, timer, settings).await.unwrap();
        assert_eq!(
            client.send(LOW, &get(false)).await,
            Err(ClientError::Connection("no node serves the slot"))
        );
        client.close().await;
        fake.stop().await;
    });
}
