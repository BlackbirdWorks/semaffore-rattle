//! The whole relay (bootstrap, wiring, loader, routes, flusher) on a real Valkey cluster of three primaries: lookup
//! segments whose keys lie on nodes other than the seed, and the usage export. The expected answers are those of the Go
//! relay on the same data. Needs `SR_VALKEY_CLUSTER`, `SR_VALKEY_ADDR` for the rows on a standalone server and
//! `SR_VALKEY_CLUSTER_LAST_ID` for the rows on a node that is down (see `common/valkey.rs`).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

#[path = "common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/valkey.rs"]
mod valkey;

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use sr_json::Value;
use sr_rt::Handle;
use sr_valkey::slot_of;

use common::{run, TempDir};
use valkey::{
    cluster, cluster_is_whole, eventually, named, port, ports, Away, Relay, Server, Setup, ADDRESS,
    CLUSTER, CLUSTER_LAST_ID,
};

/// The last slot of the first of the three nodes, the seed of the rows with one address.
const SEED_SLOTS_END: u16 = 5460;
/// The first slot of the last node.
const LAST_SLOTS_START: u16 = 10_923;
/// Segments of the `set` layout; `delta` and `echo` check their key (`missingKey: unknown`), so they are read in a
/// transaction.
const SETS: [&str; 5] = ["alpha", "bravo", "charlie", "delta", "echo"];
/// Segments of the `keys` layout.
const KEYS: [&str; 3] = ["kalpha", "kbravo", "kcharlie"];
const MIXED: [&str; 5] = ["alpha", "bravo", "kalpha", "charlie", "kbravo"];
/// 2099-12-31T23:59:59Z, far in the future so that no expiry removes a usage key under the test.
const AT: i64 = 4_102_444_799;
/// The API key of the flag set, base64 so that no secret-looking literal is in the file.
const TENANT: &str = "dGVuYW50LWtleQ==";
/// The password of the ACL users, base64 for the same reason.
const PASSWORD: &str = "cGFzc3dvcmQ=";

/// `alice` in every segment; `flags` go to `valkey-cli` before the command (`-c` follows a cluster's redirects).
async fn seed(server: &Server, flags: &[&str]) {
    for name in SETS {
        let key = set_key(name);
        let args: Vec<&str> = flags
            .iter()
            .copied()
            .chain(["SADD", &key, "alice"])
            .collect();
        server.cli(&args).await;
    }
    for name in KEYS {
        let key = member_key(name);
        let args: Vec<&str> = flags.iter().copied().chain(["SET", &key, "1"]).collect();
        server.cli(&args).await;
    }
}

fn flag(name: &str, query: &str) -> String {
    format!(
        "{name}:\n  variations: {{a: A, b: B}}\n  targeting:\n    - {{name: in, query: '{query}', variation: a}}\n  defaultRule: {{name: default, variation: b}}"
    )
}

/// One flag for each segment, of the same name.
fn flags_of(names: &[&str]) -> String {
    let mut flags = String::new();
    for name in names {
        writeln!(
            flags,
            "{}",
            flag(name, &format!("userId in segment(\"{name}\")"))
        )
        .unwrap();
    }
    flags
}

/// One flag for each segment and `mixed`, which needs five of them in one evaluation.
fn flags() -> String {
    let names: Vec<&str> = SETS.iter().chain(&KEYS).copied().collect();
    let mut flags = flags_of(&names);
    let all = MIXED.map(|name| format!("(userId in segment(\"{name}\"))"));
    writeln!(flags, "{}", flag("mixed", &all.join(" and "))).unwrap();
    flags
}

fn segments() -> String {
    let mut text = String::from("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n");
    for name in SETS {
        let missing = if ["delta", "echo"].contains(&name) {
            ", missingKey: unknown"
        } else {
            ""
        };
        writeln!(
            text,
            "  - {{name: {name}, connection: v, mode: lookup{missing}}}"
        )
        .unwrap();
    }
    for name in KEYS {
        writeln!(
            text,
            "  - {{name: {name}, connection: v, mode: lookup, layout: keys}}"
        )
        .unwrap();
    }
    text
}

/// The relay on the connection `v` (`connection` is its YAML), with the flag set `set` over these documents.
async fn relay_of(
    handle: &Handle,
    connection: &str,
    set: &str,
    more: &str,
    [flags, segments]: [String; 2],
) -> Relay {
    let set_file = format!(
        "name: {set}\napiKeys: [{}]\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        rig::decode(TENANT)
    );
    let path = format!("flagsets/{set}.yaml");
    Relay::start(
        handle,
        Setup {
            files: vec![
                (path.as_str(), set_file),
                ("flags.yaml", flags),
                ("segs.yaml", segments),
            ],
            connections: format!("v: {connection}"),
            more: more.to_owned(),
            at: AT,
        },
    )
    .await
}

async fn standard(handle: &Handle, connection: &str, set: &str, more: &str) -> Relay {
    relay_of(handle, connection, set, more, [flags(), segments()]).await
}

/// The body of an evaluation for `alice`: the bulk route (`path` empty) or one flag (`/name`).
fn evaluate(relay: &Relay, path: &str) -> Value {
    let key = format!("X-API-Key: {}\r\n", rig::decode(TENANT));
    let answer = relay.post(
        &format!("/ofrep/v1/evaluate/flags{path}"),
        &key,
        r#"{"context":{"targetingKey":"alice","userId":"alice"}}"#,
    );
    assert_eq!(answer.status, 200, "{path}");
    sr_json::parse(answer.body.as_bytes()).unwrap()
}

/// The values of that evaluation as `name=value` words.
fn values(relay: &Relay, path: &str) -> String {
    let body = evaluate(relay, path);
    let one = |flag: &Value| {
        format!(
            "{}={}",
            flag.at("key").as_str().unwrap(),
            flag.at("value").as_str().unwrap()
        )
    };
    body.at("flags").as_array().map_or_else(
        || one(&body),
        |flags| flags.iter().map(one).collect::<Vec<_>>().join(" "),
    )
}

/// The text of a bulk answer: every flag `value`.
fn every(value: &str) -> String {
    let mut names: Vec<&str> = SETS.iter().chain(&KEYS).copied().collect();
    names.push("mixed");
    names.sort_unstable();
    names
        .iter()
        .map(|n| format!("{n}={value}"))
        .collect::<Vec<_>>()
        .join(" ")
}

struct Case {
    name: &'static str,
    addresses: Vec<String>,
    extra: &'static str,
    /// The bulk answer: every flag has this value.
    bulk: &'static str,
    /// Then one flag alone, on a key of the seed node.
    seed_flag: &'static str,
    /// The `MULTI` calls the nodes of the cluster count for the bulk answer.
    transactions: u64,
}

#[test]
fn lookups_on_a_cluster_answer_as_semaphore_does() {
    let (Some(ports), Some(alone)) = (ports(CLUSTER), port(ADDRESS)) else {
        return;
    };
    run(|handle| async move {
        let nodes = cluster(&handle, &ports).await;
        let alone = Server::fresh(&handle, alone).await;
        seed(&nodes[0], &["-c"]).await;
        seed(&alone, &[]).await;
        for name in ["bravo", "delta", "echo"] {
            assert!(slot_of(&set_key(name)) > SEED_SLOTS_END);
        }
        for name in ["kalpha", "kbravo"] {
            assert!(slot_of(&member_key(name)) > SEED_SLOTS_END);
        }
        assert!(slot_of(&member_key("kcharlie")) <= SEED_SLOTS_END);
        let seed_node = vec![nodes[0].address()];
        let all: Vec<String> = nodes.iter().map(Server::address).collect();
        let standalone = vec![alone.address()];
        let twice = vec![alone.address(), format!("localhost:{}", alone.port)];
        let case = |name, addresses: &Vec<String>, extra, bulk, seed_flag, transactions| Case {
            name,
            addresses: addresses.clone(),
            extra,
            bulk,
            seed_flag,
            transactions,
        };
        let cases = [
            case("cluster, one seed", &seed_node, "", "A", "A", 2),
            case("cluster, every node", &all, "", "A", "A", 2),
            case(
                "cluster, no transaction",
                &seed_node,
                ", atomic: false",
                "A",
                "A",
                0,
            ),
            // one client on a cluster: a key of another node answers MOVED, and the one batch of the bulk route fails
            case(
                "cluster, forced single client",
                &seed_node,
                ", forceSingleClient: true",
                "B",
                "A",
                0,
            ),
            case(
                "cluster, database number",
                &seed_node,
                ", db: 1",
                "B",
                "B",
                0,
            ),
            case("standalone", &standalone, "", "A", "A", 0),
            case(
                "standalone, forced single client",
                &standalone,
                ", forceSingleClient: true",
                "A",
                "A",
                0,
            ),
            // several addresses of a server that is no cluster are no connection
            case("standalone, two addresses", &twice, "", "B", "B", 0),
        ];
        for c in cases {
            let listed: Vec<String> = c.addresses.iter().map(|a| format!("\"{a}\"")).collect();
            let connection = format!(
                "{{type: valkey, addresses: [{}], lookupTimeout: 10s, timeouts: {{connect: 10s, io: 10s}}{}}}",
                listed.join(", "),
                c.extra
            );
            for node in &nodes {
                node.cli(&["CONFIG", "RESETSTAT"]).await;
            }
            let relay = standard(&handle, &connection, "tenant", "").await;
            assert_eq!(values(&relay, ""), every(c.bulk), "{}", c.name);
            let mut transactions = 0_u64;
            for node in &nodes {
                transactions += node.calls("multi").await;
            }
            // a transaction that a redirect broke is not counted the same way, so only the answered rows are
            if c.bulk == "A" {
                assert_eq!(transactions, c.transactions, "{}", c.name);
            }
            assert_eq!(
                values(&relay, "/kcharlie"),
                format!("kcharlie={}", c.seed_flag),
                "{}",
                c.name
            );
            relay.stop().await;
        }
    });
}

#[test]
fn usage_of_a_cluster_is_written_and_read() {
    let Some(ports) = ports(CLUSTER) else {
        return;
    };
    run(|handle| async move {
        let nodes = cluster(&handle, &ports).await;
        let seed_node = &nodes[0];
        seed(seed_node, &["-c"]).await;
        // the keys of one flag set share a slot through its hash tag; the set is chosen off the seed node
        let set = ["tenant", "team", "shop", "mobile", "web"]
            .into_iter()
            .find(|name| slot_of(&format!("{{{name}}}")) > SEED_SLOTS_END)
            .unwrap();
        let connection = format!(
            "{{type: valkey, addresses: [\"{}\"], lookupTimeout: 10s, timeouts: {{io: 10s}}}}",
            seed_node.address()
        );
        let relay = standard(
            &handle,
            &connection,
            set,
            "exporters:\n  usage: {kind: valkey, connection: v, eventType: usage}\n",
        )
        .await;
        for _ in 0..2 {
            assert_eq!(values(&relay, "/bravo"), "bravo=A");
        }
        let flusher = relay.flusher.clone().unwrap();
        flusher.flush(&valkey::NoWait).await;
        for bucket in ["h:2099-12-31T23", "d:2099-12-31"] {
            let key = format!("semaphore:usage:v1:{{{set}}}:{bucket}");
            let fields = seed_node.cli(&["-c", "HGETALL", &key]).await;
            assert!(
                fields.contains("bravo") && fields.ends_with('2'),
                "{bucket}: {fields:?}"
            );
        }
        let last = format!("semaphore:usage:v1:{{{set}}}:last");
        assert_eq!(
            seed_node.cli(&["-c", "ZSCORE", &last, "bravo"]).await,
            AT.to_string()
        );
        relay.stop().await;
    });
}

type Key = fn(&str) -> String;
/// Each segment layout with the key that holds `alice`.
const LAYOUTS: [(&str, Key); 2] = [("set", set_key), ("keys", member_key)];

/// The first name `<prefix><n>` whose key lies in `slots`.
fn name_in(slots: std::ops::RangeInclusive<u16>, prefix: &str, key: Key) -> String {
    (0..1000)
        .map(|n| format!("{prefix}{n}"))
        .find(|name| slots.contains(&slot_of(&key(name))))
        .unwrap()
}

fn set_key(name: &str) -> String {
    format!("semaphore:segment:{{{name}}}")
}

fn member_key(name: &str) -> String {
    format!("semaphore:segment:{name}:alice")
}

/// A stopped node leaves slots uncovered and every node answers `CLUSTERDOWN`. semaphore answers each segment's
/// `onError` at once, and so does this relay: a node client does not send a transaction again. Nothing is held or
/// cached, so each request reads the store.
#[test]
fn a_cluster_that_is_down_answers_as_semaphore_does() {
    const BOUND: Duration = Duration::from_secs(1);
    let (Some(ports), Some(last)) = (ports(CLUSTER), named(CLUSTER_LAST_ID)) else {
        return;
    };
    run(|handle| async move {
        let nodes = cluster(&handle, &ports).await;
        let mut names = Vec::new();
        let mut segments = String::from("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n");
        for (node, slots) in [
            ("seed", 0..=SEED_SLOTS_END),
            ("dead", LAST_SLOTS_START..=16383),
        ] {
            for (layout, key) in LAYOUTS {
                for (checked, missing) in [("plain", ""), ("checked", ", missingKey: unknown")] {
                    let name = name_in(slots.clone(), &format!("{node}-{layout}-{checked}-"), key);
                    writeln!(
                        segments,
                        "  - {{name: {name}, connection: v, mode: lookup, layout: {layout}{missing}, lru: {{enabled: false}}}}"
                    )
                    .unwrap();
                    let (write, value) = if layout == "set" {
                        ("SADD", "alice")
                    } else {
                        ("SET", "1")
                    };
                    nodes[0].cli(&["-c", write, &key(&name), value]).await;
                    names.push(name);
                }
            }
        }
        let connection = format!(
            "{{type: valkey, addresses: [\"{}\"], lookupTimeout: 30s, timeouts: {{connect: 10s, io: 30s}}}}",
            nodes[0].address()
        );
        let flags = flags_of(&names.iter().map(String::as_str).collect::<Vec<_>>());
        let relay = relay_of(&handle, &connection, "tenant", "", [flags, segments]).await;
        for name in &names {
            let value = values(&relay, &format!("/{name}"));
            assert_eq!(value, format!("{name}=A"), "up");
        }
        let away = Away::stop(&last);
        for node in &nodes[..2] {
            let down = eventually(|| async {
                node.cli(&["CLUSTER", "INFO"])
                    .await
                    .contains("cluster_state:fail")
            })
            .await;
            assert!(down, "cluster not down");
        }
        for name in &names {
            let asked = Instant::now();
            let body = evaluate(&relay, &format!("/{name}"));
            assert!(asked.elapsed() < BOUND, "{name}: {:?}", asked.elapsed());
            assert_eq!(
                (body.at("value").as_str(), body.at("reason").as_str()),
                (Some("B"), Some("TARGETING_MATCH")),
                "{name}"
            );
        }
        relay.stop().await;
        drop(away);
        cluster_is_whole(&nodes).await;
    });
}

/// The client library asks for the primary with `INFO` at the connect; semaphore does not, so a user without it is
/// still served. The wanted answers are semaphore's on the same users.
#[test]
fn a_user_without_info_is_connected_as_semaphore_does() {
    let (Some(ports), Some(alone)) = (ports(CLUSTER), port(ADDRESS)) else {
        return;
    };
    run(|handle| async move {
        let nodes = cluster(&handle, &ports).await;
        let alone = Server::fresh(&handle, alone).await;
        seed(&nodes[0], &["-c"]).await;
        seed(&alone, &[]).await;
        let password = rig::decode(PASSWORD);
        let dir = TempDir::new();
        let secret = dir.path().join("password");
        std::fs::write(&secret, &password).unwrap();
        let users = [
            ("noinfo", vec!["-info"]),
            ("noboth", vec!["-info", "-cluster"]),
        ];
        for server in nodes.iter().chain([&alone]) {
            for (user, denied) in &users {
                let grant = format!(">{password}");
                let mut args = vec!["ACL", "SETUSER", user, "on", &grant, "~*", "&*", "+@all"];
                args.extend(denied);
                assert_eq!(server.cli(&args).await, "OK");
            }
        }
        let cases = [
            ("standalone", &alone, "noinfo", false),
            ("standalone, forced single client", &alone, "noinfo", true),
            ("standalone, nor CLUSTER", &alone, "noboth", false),
            ("standalone, nor CLUSTER, forced", &alone, "noboth", true),
            ("cluster", &nodes[0], "noinfo", false),
        ];
        for (name, server, user, force) in cases {
            let connection = format!(
                "{{type: valkey, addresses: [\"{}\"], username: {user}, password: {{fromFile: {}}}, forceSingleClient: {force}, lookupTimeout: 10s, timeouts: {{connect: 10s, io: 10s}}}}",
                server.address(),
                secret.display()
            );
            let relay = standard(&handle, &connection, "tenant", "").await;
            assert_eq!(values(&relay, "/kcharlie"), "kcharlie=A", "{name}");
            relay.stop().await;
        }
        for server in nodes.iter().chain([&alone]) {
            server.reset().await;
        }
    });
}

/// A node that hangs costs only its own segments, whichever of `lookupTimeout` and `callTimeout` is the smaller:
/// the store ends each node group itself at the smaller one and keeps the replies of the other groups.
#[test]
fn a_hung_node_leaves_the_segments_of_the_other_nodes_answered_at_either_bound() {
    let (Some(ports), Some(last)) = (ports(CLUSTER), named(CLUSTER_LAST_ID)) else {
        return;
    };
    run(|handle| async move {
        let nodes = cluster(&handle, &ports).await;
        let healthy = name_in(0..=SEED_SLOTS_END, "healthy-", set_key);
        let hung = name_in(LAST_SLOTS_START..=16383, "hung-", set_key);
        let mut segments = String::from("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n");
        for name in [&healthy, &hung] {
            writeln!(
                segments,
                "  - {{name: {name}, connection: v, mode: lookup, lru: {{enabled: false}}}}"
            )
            .unwrap();
            nodes[0].cli(&["-c", "SADD", &set_key(name), "alice"]).await;
        }
        let flags = flags_of(&[&healthy, &hung]);
        let mut relays = Vec::new();
        for (name, lookup, call) in [
            ("callTimeout below lookupTimeout", "30s", "1s"),
            ("callTimeout above lookupTimeout", "1s", "30s"),
        ] {
            let connection = format!(
                "{{type: valkey, addresses: [\"{}\"], lookupTimeout: {lookup}, timeouts: {{connect: 10s, io: 30s}}}}",
                nodes[0].address()
            );
            let more = format!("segments:\n  resolver: {{callTimeout: {call}}}\n");
            let relay = relay_of(
                &handle,
                &connection,
                "tenant",
                &more,
                [flags.clone(), segments.clone()],
            )
            .await;
            let up = values(&relay, "");
            assert_eq!(up, format!("{healthy}=A {hung}=A"), "{name}: up");
            relays.push((name, relay));
        }
        let away = Away::pause(&last);
        for (name, relay) in relays {
            let got = values(&relay, "");
            assert_eq!(got, format!("{healthy}=A {hung}=B"), "{name}");
            relay.stop().await;
        }
        drop(away);
        cluster_is_whole(&nodes).await;
    });
}
