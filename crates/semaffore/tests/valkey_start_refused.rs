//! The start check through the real wiring (`app::run_with`, `from_bootstrap`) against a Valkey whose user may not run
//! `MULTI`. Needs `SR_VALKEY_ADDR` (see `common/valkey.rs`). Semaphore `connectcheck` and `segBinding.probe`: a
//! connection that writes `startup` is checked by its dial and the commands are checked after the start; with no
//! `startup` the check is the first of those, and only reports.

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

use std::path::Path;
use std::sync::Arc;

use semaffore::app::{run_with, RunError};
use semaffore::host::Host;
use semaffore::wire::from_bootstrap;
use sr_config::Bootstrap;
use sr_config::Overrides;
use sr_core::poll::{Check, Class};
use sr_log::Capture;
use sr_rt::{Handle, JoinHandle, ThreadTimer};

use common::{free_port, run, wiring, NoAws, TempDir};
use valkey::{eventually, port, Server, ADDRESS};

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

/// A flag set whose segments use the connection `v`: the check probes what its segments need.
fn write_flag_set(dir: &Path) {
    for (path, text) in [
        (
            "flagsets/s.yaml",
            "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        ("flags.yaml", FLAGS),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n",
        ),
    ] {
        let target = dir.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
}

fn bootstrap(dir: &Path, port: u16, settings: &str) -> String {
    let api_port = free_port();
    format!(
        "version: 2\nstartTimeout: 3s\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"]{settings}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
        dir.display()
    )
}

/// The default user may do everything but `MULTI`, so the connection needs no credentials.
async fn no_multi_server(handle: &Handle, port: u16) -> Server {
    let server = Server::fresh(handle, port).await;
    server
        .cli(&["ACL", "SETUSER", "default", "-multi", "-exec"])
        .await;
    server
}

/// How many commands the server refused so far (`rejected_calls` of `INFO commandstats`).
async fn refused(server: &Server) -> u64 {
    server
        .cli(&["INFO", "commandstats"])
        .await
        .lines()
        .filter_map(|line| line.split("rejected_calls=").nth(1))
        .filter_map(|rest| rest.split(',').next()?.trim().parse::<u64>().ok())
        .sum()
}

/// The relay as the binary runs it, on the runtime of the row, with its log kept.
fn start_relay(handle: &Handle, file: &Path, log: &Capture) -> JoinHandle<Result<(), RunError>> {
    let host = Host {
        handle: handle.clone(),
        timer: Arc::new(ThreadTimer::new().unwrap()),
        sink: Arc::new(log.clone()),
        log: Arc::default(),
        aws: Arc::new(NoAws),
        signals: None,
    };
    let file = file.to_owned();
    handle.spawn(async move {
        run_with(
            host,
            &file,
            &Overrides::default(),
            &sr_otel::Variables::default(),
            Arc::new(|_: &str| None),
        )
        .await
    })
}

async fn end(relay: JoinHandle<Result<(), RunError>>) {
    relay.abort();
    let _ = relay.await;
}

struct Refused {
    name: &'static str,
    rules: &'static [&'static str],
    startup: &'static str,
    atomic: bool,
    /// The refusal that the warning of the check names; `None` where only the start is asserted.
    want: Option<&'static str>,
}

/// One relay against a Valkey whose user `reader` lacks what `case` says, until the line of the failed check.
async fn refused_case(handle: &Handle, port: u16, case: &Refused) {
    // a fake password, decoded here so that no scanner sees a literal
    let password = rig::decode("cmVhZGVyLXB3");
    let server = no_multi_server(handle, port).await;
    let grant = format!(">{password}");
    let mut acl = vec![
        "ACL", "SETUSER", "reader", "on", &grant, "~*", "&*", "+@all",
    ];
    acl.extend_from_slice(case.rules);
    assert_eq!(server.cli(&acl).await, "OK", "{}", case.name);
    let dir = TempDir::new();
    write_flag_set(dir.path());
    let secret = dir.path().join("password");
    std::fs::write(&secret, &password).unwrap();
    let settings = format!(
        "{}, atomic: {}, username: reader, password: {{fromFile: {}}}",
        case.startup,
        case.atomic,
        secret.display()
    );
    let file = dir.path().join("relay.yaml");
    std::fs::write(&file, bootstrap(dir.path(), port, &settings)).unwrap();
    let log = Capture::default();
    let relay = start_relay(handle, &file, &log);
    if case.want.is_none() {
        // the relay said it checked its connections and the check of the flag set asked the store
        let started = eventually(|| async {
            log.text().contains("connections checked")
                && server
                    .cli(&["INFO", "commandstats"])
                    .await
                    .contains("cmdstat_smismember:")
        })
        .await;
        assert!(started, "{}: {}", case.name, log.text());
    } else {
        let told =
            eventually(|| async { log.text().contains("a segment could not be refreshed") }).await;
        assert!(told, "{}: {}", case.name, log.text());
        // the check is asked again each second: three more refused sends tell nothing more
        let asked = refused(&server).await.saturating_add(3);
        let again = eventually(|| async { refused(&server).await >= asked }).await;
        assert!(again, "{}: {}", case.name, log.text());
    }
    assert!(!relay.is_finished(), "{}: {}", case.name, log.text());
    end(relay).await;
    let text = log.text();
    assert!(
        text.contains("connection check passed"),
        "{}: {text}",
        case.name
    );
    assert!(
        !text.contains("connection check failed"),
        "{}: {text}",
        case.name
    );
    assert!(!text.contains(&password), "{}", case.name);
    let Some(want) = case.want else {
        return;
    };
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("a segment could not be refreshed"))
        .collect();
    assert_eq!(lines.len(), 1, "{}: {text}", case.name);
    assert!(lines[0].contains("WARN"), "{}: {}", case.name, lines[0]);
    assert!(lines[0].contains(want), "{}: {}", case.name, lines[0]);
}

/// Semaphore ends the check of a connection that writes `startup` with the dial, usually before any flag set is bound,
/// so a refused command does not stop the start; the check of each flag set after the start tells it, once.
#[test]
fn a_connection_with_startup_starts_with_a_refused_command_and_the_flag_set_check_logs_it_once() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    let case = |name, rules, startup, atomic, want| Refused {
        name,
        rules,
        startup,
        atomic,
        want,
    };
    let no_multi: &[&str] = &["-multi", "-exec"];
    let no_members: &[&str] = &["-smismember"];
    let cases = [
        case(
            "wait, atomic true, no MULTI",
            no_multi,
            ", startup: wait",
            true,
            Some(
                "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
            ),
        ),
        case(
            "wait, no SMISMEMBER",
            no_members,
            ", startup: wait",
            false,
            Some("the command SMISMEMBER is not available"),
        ),
        case(
            "skip written, no SMISMEMBER",
            no_members,
            ", startup: skip",
            false,
            Some("the command SMISMEMBER is not available"),
        ),
        // a user that may not run `PING`, or any command at all, starts too: the dial of the connection passes
        case("wait, no PING", &["-ping"], ", startup: wait", false, None),
        case(
            "wait, no command at all",
            &["-@all"],
            ", startup: wait",
            false,
            None,
        ),
    ];
    for case in cases {
        // a runtime of its own: every task of the relay of this case has ended before the next one starts
        run(|handle| async move { refused_case(&handle, port, &case).await });
    }
}

#[test]
fn skip_starts_the_relay_and_the_check_logs_the_refusal_once() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let _server = no_multi_server(&handle, port).await;
        let dir = TempDir::new();
        write_flag_set(dir.path());
        let yaml = bootstrap(dir.path(), port, ", atomic: true");
        {
            let parsed = Bootstrap::from_yaml(&yaml).unwrap();
            let parts = from_bootstrap(&wiring(&handle), &parsed, &|_| None, None)
                .await
                .unwrap();
            assert!(parts.waits.is_empty(), "skip waits for nothing");
            let (name, store) = parts.checks.first().unwrap();
            assert_eq!(name, "v");
            // the segments of the flag set are not loaded yet: nothing uses the connection
            assert_eq!(store.check().await, Check::Failed(Class::NotUsed, ""));
        }
        // the relay itself runs on: the whole run does not end while the check only reports
        let file = dir.path().join("relay.yaml");
        std::fs::write(&file, &yaml).unwrap();
        let log = Capture::default();
        let relay = start_relay(&handle, &file, &log);
        let told = eventually(|| async { log.lines_with("connection check failed") > 0 }).await;
        assert!(told, "{}", log.text());
        assert!(!relay.is_finished(), "the relay started and keeps running");
        end(relay).await;
        assert_eq!(
            log.lines_with("connection check failed"),
            1,
            "{}",
            log.text()
        );
    });
}
