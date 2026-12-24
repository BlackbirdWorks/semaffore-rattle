//! What a flag set names and the relay cannot use, segments defined in the bootstrap file, and admin keys. Every
//! expected answer is the one the Go relay gave for the same files, except where a row names a connection type that
//! only the Go relay can use. Each row starts the real binary.
//! Cargo-harness-only until a Rattle process helper exists.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

mod common;

use std::path::Path;

use common::{exchange, free_port, until, Relay, TempDir, LISTENING, PORT_LOST, PORT_TRIES};
use sr_json::Value;

const FLAGS: &str = r#"plain:
  variations: {on: in, off: out}
  targeting: [{query: 'targetingKey in segment("vip")', variation: on}]
  defaultRule: {variation: off}
deny:
  variations: {on: in, off: out}
  targeting: [{query: 'not (targetingKey in segment("vip"))', variation: on}]
  defaultRule: {variation: off}
"#;
const ONE: &str = "one:\n  variations: {on: in, off: out}\n  defaultRule: {variation: on}\n";
const HEAD: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - ";
const DEFAULT: &str = "flags:\n  sources: [{connection: fs, key: flags.yaml}]\n  segments: [{connection: fs, key: segs.yaml}]\n  apiKeys: [KEY_S]\n";
const SETS: &str = "flagSets: {jitter: 0, sources: [{connection: fs, prefix: sets/}]}\n";
const REDIS: &str = "  r: {type: redis, addr: \"127.0.0.1:1\"}\n";

// admin-one, set-one, set-two
const KEYS: [(&str, &str); 3] = [
    ("KEY_A", "YWRtaW4tb25l"),
    ("KEY_S", "c2V0LW9uZQ=="),
    ("KEY_T", "c2V0LXR3bw=="),
];

fn keyed(text: &str) -> String {
    KEYS.iter().fold(text.to_owned(), |text, (name, value)| {
        let value = sr_crypto::base64::Encoding::Standard.decode(value).unwrap();
        text.replace(name, &String::from_utf8(value).unwrap())
    })
}

struct Case {
    name: &'static str,
    /// Connections besides `fs`, then the rest of the file.
    boot: (&'static str, String),
    files: Vec<(&'static str, String)>,
    /// The state word of `/readyz`.
    state: &'static str,
    /// Key, targeting key, status and `flag=value:segmentStatus` of each flag.
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
    logs: &'static [&'static str],
}

/// The status and the body of one request, none when the answer is no JSON.
fn answer(port: u16, request: &str) -> Option<(u16, Value)> {
    let text = exchange(&format!("127.0.0.1:{port}"), request);
    let status = text.split(' ').nth(1)?.parse().ok()?;
    let (_, body) = text.split_once("\r\n\r\n")?;
    Some((status, sr_json::parse(body.as_bytes()).ok()?))
}

fn ask(port: u16, key: &str, user: &str) -> Option<(u16, String)> {
    let body = format!("{{\"context\":{{\"targetingKey\":\"{user}\"}}}}");
    let request = format!(
        "POST /ofrep/v1/evaluate/flags HTTP/1.1\r\nHost: x\r\nConnection: close\r\ncontent-type: application/json\r\nx-api-key: {}\r\ncontent-length: {}\r\n\r\n{body}",
        keyed(key),
        body.len()
    );
    let (status, body) = answer(port, &request)?;
    let flags: Vec<String> = body
        .at("flags")
        .as_array()
        .into_iter()
        .flatten()
        .map(|flag| {
            let segment = flag.at("metadata").at("semaphore_segmentStatus").as_str();
            format!(
                "{}={}:{}",
                flag.at("key").as_str().unwrap_or("?"),
                flag.at("value").as_str().unwrap_or("?"),
                segment.unwrap_or("-")
            )
        })
        .collect();
    Some((status, flags.join(" ")))
}

/// The state word of `/readyz`.
fn state(port: u16) -> Option<String> {
    let request = "GET /readyz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let (_, body) = answer(port, request)?;
    body.at("state").as_str().map(str::to_owned)
}

fn write(dir: &Path, case: &Case, port: u16) {
    for (name, text) in &case.files {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, keyed(text)).unwrap();
    }
    let (connections, rest) = &case.boot;
    let boot = format!(
        "version: 2\nserver: {{listeners: [{{name: api, address: \"127.0.0.1:{port}\"}}]}}\nconnections:\n  fs: {{type: file, path: {}}}\n{connections}{rest}",
        dir.display()
    );
    std::fs::write(dir.join("bootstrap.yaml"), keyed(&boot)).unwrap();
}

/// A relay over the files of `case`, holding the port it was given.
fn start(dir: &Path, case: &Case) -> (Relay, u16) {
    // the port was free a moment ago: a relay that lost it to another socket ends, and the next gets another
    for _ in 0..PORT_TRIES {
        let port = free_port();
        write(dir, case, port);
        let config = dir.join("bootstrap.yaml");
        let mut relay = Relay::start(dir, &[], &[("SEMAPHORE_CONFIG", config.to_str().unwrap())]);
        // one port has one listener: nothing is asked before this relay holds it
        if relay.has_logged(LISTENING) {
            return (relay, port);
        }
        assert!(
            relay.output().contains(PORT_LOST),
            "{}: {}",
            case.name,
            relay.output()
        );
    }
    panic!("{}: no port", case.name)
}

fn check(case: Case) {
    let dir = TempDir::new();
    let (mut relay, port) = start(dir.path(), &case);
    let mut got = None;
    until(|| {
        got = state(port);
        got.as_deref() == Some(case.state)
    });
    assert_eq!(
        got.as_deref(),
        Some(case.state),
        "{}: {}",
        case.name,
        relay.output()
    );
    for (key, user, status, flags) in &case.asks {
        let got = ask(port, key, user);
        assert_eq!(
            got,
            Some((*status, (*flags).to_owned())),
            "{}: {key} {user}",
            case.name
        );
    }
    for want in case.logs {
        logged(&mut relay, case.name, want);
    }
}

/// Wait for `want` in the log: a problem of content is told after a second pass.
fn logged(relay: &mut Relay, name: &str, want: &str) {
    assert!(
        relay.has_logged(want),
        "{name}: no {want:?} in {}",
        relay.output()
    );
}

fn segments(name: &'static str, connections: &'static str, definition: &str) -> Case {
    let rejected = "deny=in:NOT_CONFIGURED plain=out:NOT_CONFIGURED";
    Case {
        name,
        boot: (connections, DEFAULT.to_owned()),
        files: vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", format!("{HEAD}{definition}\n")),
        ],
        state: "serving",
        asks: vec![
            ("KEY_S", "alice", 200, rejected),
            ("KEY_S", "bob", 200, rejected),
        ],
        logs: &["dynamic segment definitions rejected"],
    }
}

fn unusable(name: &'static str, rest: &str, files: Vec<(&'static str, String)>) -> Case {
    Case {
        name,
        boot: (REDIS, rest.to_owned()),
        files,
        state: "",
        asks: vec![("KEY_S", "alice", 401, ""), ("KEY_S", "bob", 401, "")],
        logs: &[
            "\"level\":\"ERROR\"",
            "\"connection\":\"r\"",
            "\"kind\":\"redis\"",
        ],
    }
}

fn set_file(name: &str, keys: &str) -> String {
    format!("name: {name}\napiKeys: [{keys}]\nflags: [{{key: flags.yaml}}]\n")
}

fn admins(
    name: &'static str,
    sets: &[(&'static str, &'static str, &str)],
    state: &'static str,
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
) -> Case {
    let mut files = vec![("flags.yaml", ONE.to_owned())];
    files.extend(
        sets.iter()
            .map(|(path, set, keys)| (*path, set_file(set, keys))),
    );
    Case {
        name,
        boot: ("", format!("auth: {{adminKeys: [KEY_A]}}\n{SETS}")),
        files,
        state,
        asks,
        logs: if state == "degraded" {
            &["an admin key is disabled"]
        } else {
            &[]
        },
    }
}

#[test]
fn segments_defined_for_the_default_set_answer_as_semaphore() {
    let mut inline = segments("a static segment", "", "{name: vip, members: [alice]}");
    inline.asks = vec![
        ("KEY_S", "alice", 200, "deny=out:- plain=in:-"),
        ("KEY_S", "bob", 200, "deny=in:- plain=out:-"),
    ];
    inline.logs = &[];
    for case in [
        inline,
        segments(
            "a connection that is not defined, onError member",
            "",
            "{name: vip, connection: nowhere, mode: lookup, onError: member}",
        ),
        segments(
            "a connection that is not defined, snapshot",
            "",
            "{name: vip, connection: nowhere, onError: member}",
        ),
        segments(
            "a connection that serves no segments",
            "",
            "{name: vip, connection: fs, mode: lookup, onError: member}",
        ),
    ] {
        check(case);
    }
}

#[test]
fn a_set_that_needs_a_connection_of_an_unusable_type_is_not_served() {
    let definition = format!("{HEAD}{{name: vip, connection: r, mode: lookup, onError: member}}\n");
    let set =
        "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\nsegments: [{key: segs.yaml}]\n";
    let by_entry = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\nsegments: [{connection: r, key: segs.yaml}]\n";
    for case in [
        unusable(
            "a segment of the default set",
            DEFAULT,
            vec![
                ("flags.yaml", FLAGS.to_owned()),
                ("segs.yaml", definition.clone()),
            ],
        ),
        unusable(
            "a segment of a flag set file",
            SETS,
            vec![
                ("flags.yaml", FLAGS.to_owned()),
                ("segs.yaml", definition),
                ("sets/s.yaml", set.to_owned()),
            ],
        ),
        unusable(
            "a segments entry of a flag set file",
            SETS,
            vec![
                ("flags.yaml", FLAGS.to_owned()),
                ("sets/s.yaml", by_entry.to_owned()),
            ],
        ),
    ] {
        check(Case {
            state: "empty",
            ..case
        });
    }
}

#[test]
fn a_key_that_is_also_an_admin_key_grants_nothing() {
    let served = "one=in:-";
    for case in [
        admins(
            "an admin key only",
            &[("sets/x.yaml", "x", "KEY_S")],
            "serving",
            vec![("KEY_A", "u", 401, ""), ("KEY_S", "u", 200, served)],
        ),
        admins(
            "the only key of a set",
            &[("sets/x.yaml", "x", "KEY_A")],
            "degraded",
            vec![("KEY_A", "u", 401, "")],
        ),
        admins(
            "one of the keys of a set, another set beside it",
            &[
                ("sets/x.yaml", "x", "KEY_A, KEY_S"),
                ("sets/y.yaml", "y", "KEY_T"),
            ],
            "degraded",
            vec![
                ("KEY_A", "u", 401, ""),
                ("KEY_S", "u", 200, served),
                ("KEY_T", "u", 200, served),
            ],
        ),
    ] {
        check(case);
    }
}

#[test]
fn a_definition_on_a_kind_that_serves_no_segments_is_rejected_alone() {
    let lookup = "{name: vip, connection: r, mode: lookup, onError: member}";
    for case in [
        segments("postgresql", "  r: {type: postgresql}\n", lookup),
        segments("http", "  r: {type: http}\n", lookup),
        segments("kinesis", "  r: {type: kinesis}\n", lookup),
        segments("sqs", "  r: {type: sqs}\n", lookup),
        segments("mongodb, lookup", "  r: {type: mongodb}\n", lookup),
    ] {
        check(case);
    }
}

/// A case of the default set with two segments files.
fn two_files(
    name: &'static str,
    first: &str,
    second: &str,
    flags: &'static str,
    state: &'static str,
) -> Case {
    Case {
        name,
        boot: (
            "",
            DEFAULT.replace(
                "key: segs.yaml}",
                "key: a.yaml}, {connection: fs, key: b.yaml}",
            ),
        ),
        files: vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("a.yaml", format!("{HEAD}{first}\n")),
            ("b.yaml", format!("{HEAD}{second}\n")),
        ],
        state,
        asks: vec![("KEY_S", "alice", 200, flags)],
        logs: &[],
    }
}

#[test]
fn the_later_definition_of_a_name_stands() {
    let fixed = "{name: vip, members: [alice]}";
    let dynamic = "{name: vip, connection: nowhere, mode: lookup, onError: member}";
    for case in [
        two_files(
            "static then dynamic",
            fixed,
            dynamic,
            "deny=in:NOT_CONFIGURED plain=out:NOT_CONFIGURED",
            "serving",
        ),
        two_files(
            "dynamic then static",
            dynamic,
            fixed,
            "deny=out:- plain=in:-",
            "serving",
        ),
    ] {
        check(case);
    }
}

#[test]
fn an_entry_of_a_connection_with_no_files_refuses_the_flag_set_file() {
    let flags = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\n";
    for (name, set) in [
        (
            "a segments key",
            format!("{flags}segments: [{{connection: nowhere, key: a.yaml}}]\n"),
        ),
        (
            "a segments prefix",
            format!("{flags}segments: [{{connection: nowhere, prefix: a/}}]\n"),
        ),
        (
            "a flag file",
            "name: s\napiKeys: [KEY_S]\nflags: [{connection: nowhere, key: flags.yaml}]\n"
                .to_owned(),
        ),
    ] {
        check(Case {
            name,
            boot: ("", SETS.replace("jitter: 0", "jitter: 0, pollInterval: 1s")),
            files: vec![("flags.yaml", FLAGS.to_owned()), ("sets/s.yaml", set)],
            state: "empty",
            asks: vec![("KEY_S", "alice", 401, "")],
            logs: &[
                "\"level\":\"WARN\"",
                "flag data: a flag set file is not usable",
            ],
        });
    }
}

fn files_of(
    name: &'static str,
    sets: &[(&'static str, &'static str, &str)],
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
) -> Case {
    Case {
        boot: ("", SETS.to_owned()),
        logs: &[],
        ..admins(name, sets, "serving", asks)
    }
}

#[test]
fn a_set_file_that_names_a_key_of_an_earlier_one_is_not_served_at_all() {
    let served = "one=in:-";
    for case in [
        files_of(
            "the other key of the later file grants nothing",
            &[
                ("sets/a.yaml", "a", "KEY_S"),
                ("sets/b.yaml", "b", "KEY_S, KEY_T"),
            ],
            vec![("KEY_S", "u", 200, served), ("KEY_T", "u", 401, "")],
        ),
        files_of(
            "the later file claims nothing, so a third one has its key",
            &[
                ("sets/a.yaml", "a", "KEY_S"),
                ("sets/b.yaml", "b", "KEY_S, KEY_T"),
                ("sets/c.yaml", "c", "KEY_T, KEY_A"),
            ],
            vec![
                ("KEY_S", "u", 200, served),
                ("KEY_T", "u", 200, served),
                ("KEY_A", "u", 200, served),
            ],
        ),
    ] {
        check(case);
    }
}

#[test]
fn a_set_with_no_segments_document_reads_not_configured() {
    let matching = "m:\n  variations: {on: in, off: out}\n  targeting: [{query: 'targetingKey in segment(\"vip\")', onError: match, variation: on}]\n  defaultRule: {variation: off}\n";
    let set = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\n";
    for (name, segments, flags) in [
        (
            "no segments",
            "",
            "deny=in:NOT_CONFIGURED m=out:NOT_CONFIGURED plain=out:NOT_CONFIGURED",
        ),
        (
            "a prefix with no file",
            "segments: [{prefix: none/}]\n",
            "deny=in:NOT_CONFIGURED m=out:NOT_CONFIGURED plain=out:NOT_CONFIGURED",
        ),
        (
            "a document that defines other names",
            "segments: [{key: a.yaml}]\n",
            "deny=in:- m=out:- plain=out:-",
        ),
    ] {
        check(Case {
            name,
            boot: ("", SETS.to_owned()),
            files: vec![
                ("flags.yaml", format!("{FLAGS}{matching}")),
                (
                    "a.yaml",
                    format!("{HEAD}{{name: other, members: [alice]}}\n"),
                ),
                ("sets/s.yaml", format!("{set}{segments}")),
            ],
            state: "serving",
            asks: vec![("KEY_S", "alice", 200, flags)],
            logs: &["the rule uses a segment that is not defined"],
        });
    }
}

#[test]
fn a_public_set_file_that_names_a_flag_of_an_earlier_one_is_not_served_at_all() {
    let public = |name: &str, file: &str| format!("name: {name}\nflags: [{{key: {file}}}]\n");
    let other = ONE.replace("one:", "two:");
    check(Case {
        name: "the later public file loses its other flags too",
        boot: ("", SETS.to_owned()),
        files: vec![
            ("one.yaml", ONE.to_owned()),
            ("both.yaml", format!("{ONE}{other}")),
            ("sets/a.yaml", public("a", "one.yaml")),
            ("sets/b.yaml", public("b", "both.yaml")),
        ],
        state: "serving",
        asks: vec![("", "u", 200, "one=in:-")],
        logs: &[
            "\"level\":\"ERROR\"",
            "flag data: a flag set file lost a name, API key or public flag key to another file",
        ],
    });
}

/// Wait until `key` answers `want`.
fn answers(port: u16, name: &str, want: (u16, &str)) {
    let mut got = None;
    let held = until(|| {
        got = ask(port, "KEY_S", "u");
        got.as_ref()
            .is_some_and(|(status, flags)| (*status, flags.as_str()) == want)
    });
    assert!(held, "{name}: {got:?}");
}

#[test]
fn a_broken_set_file_gives_its_key_to_a_readable_one_as_semaphore() {
    let good = set_file("s", "KEY_S");
    let other = "name: t\napiKeys: [KEY_S]\nflags: [{key: other.yaml}]\n";
    // `lost`: the second file takes a claim of the first, which the relay says at `error`
    for (name, broken, alone, claimed, lost) in [
        (
            "not yaml",
            "name: [\n".to_owned(),
            (200, "one=in:-"),
            (200, "two=in:-"),
            true,
        ),
        (
            "an unknown field",
            format!("{good}zzz: 1\n"),
            (200, "one=in:-"),
            (200, "two=in:-"),
            true,
        ),
        (
            "a repeated key",
            set_file("s", "KEY_T, KEY_T"),
            (401, ""),
            (200, "two=in:-"),
            // the first file holds only the key it repeats, so nothing is lost to the second
            false,
        ),
        (
            "an entry of no connection",
            format!("{good}segments: [{{connection: nowhere, key: a.yaml}}]\n"),
            (200, "one=in:-"),
            (200, "one=in:-"),
            true,
        ),
    ] {
        let dir = TempDir::new();
        let case = Case {
            name,
            boot: ("", SETS.replace("jitter: 0", "jitter: 0, pollInterval: 1s")),
            files: vec![
                ("flags.yaml", ONE.to_owned()),
                ("other.yaml", ONE.replace("one:", "two:")),
                ("sets/s.yaml", good.clone()),
            ],
            state: "serving",
            asks: vec![],
            logs: &[],
        };
        let (mut relay, port) = start(dir.path(), &case);
        answers(port, name, (200, "one=in:-"));
        std::fs::write(dir.path().join("sets/s.yaml"), keyed(&broken)).unwrap();
        logged(&mut relay, name, "flag data: a flag set file is not usable");
        answers(port, name, alone);
        std::fs::write(dir.path().join("sets/t.yaml"), keyed(other)).unwrap();
        if lost {
            logged(&mut relay, name, "flag data: a flag set file lost a name");
        }
        answers(port, name, claimed);
        let text = relay.output();
        assert_eq!(
            text.contains("flag data: a flag set file lost a name"),
            lost,
            "{name}: {text}"
        );
    }
}
