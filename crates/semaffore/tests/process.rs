//! The relay as a process: its variables and its one argument, and the signals it handles. Each row starts the real
//! binary on a free port and waits for what it asserts by polling, with a bound.
//! Cargo-harness-only until a Rattle process helper exists.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Command;

use common::{free_port, relay_bin, until, Relay, TempDir, BOUND, LISTENING};

const SET: &str = "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n";

/// A directory with one flag set and a bootstrap file that serves it on `port`.
struct Site {
    dir: TempDir,
}

impl Site {
    fn new(port: u16, extra: &str) -> Self {
        let dir = TempDir::new();
        std::fs::create_dir(dir.path().join("flagsets")).unwrap();
        std::fs::write(dir.path().join("flagsets").join("s.yaml"), SET).unwrap();
        let site = Self { dir };
        site.write(&site.bootstrap(port, extra));
        site
    }

    fn bootstrap(&self, port: u16, extra: &str) -> String {
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n{extra}",
            self.dir.path().display()
        )
    }

    fn write(&self, text: &str) {
        std::fs::write(self.config(), text).unwrap();
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("bootstrap.yaml")
    }

    fn start(&self) -> Relay {
        let config = self.config();
        Relay::start(
            self.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        )
    }
}

fn status(port: u16, path: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BOUND)).ok()?;
    write!(stream, "GET {path} HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

/// Whether this relay answers on `port`: nothing is asked before its own log says that it holds the port.
fn ready(relay: &mut Relay, port: u16) -> bool {
    if !relay.has_logged(LISTENING) {
        return false;
    }
    let mut ready = false;
    until(|| {
        ready = status(port, "/readyz") == Some(200);
        ready || relay.child.try_wait().unwrap().is_some()
    });
    ready
}

#[test]
fn a_second_signal_ends_the_drain_at_once_with_code_1() {
    struct Case {
        name: &'static str,
        signals: [&'static str; 2],
    }
    let cases = [
        Case {
            name: "term then term",
            signals: ["TERM", "TERM"],
        },
        Case {
            name: "term then int",
            signals: ["TERM", "INT"],
        },
        Case {
            name: "int then term",
            signals: ["INT", "TERM"],
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "  shutdown: {drainDelay: 60s, timeout: 5s}\n");
        let mut relay = site.start();
        assert!(ready(&mut relay, port), "{}: {}", case.name, relay.output());
        relay.signal(case.signals[0]);
        assert!(
            until(|| status(port, "/readyz") == Some(503)),
            "{}: readiness did not turn off",
            case.name
        );
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: ended during the drain delay on one signal",
            case.name
        );
        relay.signal(case.signals[1]);
        assert_eq!(relay.code(), Some(1), "{}", case.name);
        assert!(
            relay.output().contains("the drain delay was cut short"),
            "{}: {}",
            case.name,
            relay.output()
        );
    }
}

#[test]
fn one_signal_ends_a_clean_run_with_code_0() {
    for signal in ["TERM", "INT"] {
        let port = free_port();
        let site = Site::new(port, "");
        let mut relay = site.start();
        assert!(ready(&mut relay, port), "{signal}: {}", relay.output());
        relay.signal(signal);
        assert_eq!(relay.code(), Some(0), "{signal}: {}", relay.output());
        assert!(
            relay
                .output()
                .contains("shutdown: core stopped, events flushed and state written"),
            "{signal}: {}",
            relay.output()
        );
    }
}

#[test]
fn a_second_relay_on_a_taken_port_exits_1_and_names_the_listener() {
    let port = free_port();
    let first_site = Site::new(port, "");
    let mut first = first_site.start();
    assert!(ready(&mut first, port), "{}", first.output());
    let second_site = Site::new(port, "");
    let mut second = second_site.start();
    assert_eq!(second.code(), Some(1), "{}", second.output());
    let output = second.output();
    assert!(
        output.contains(&format!(
            "semaffore: main listener 127.0.0.1:{port}: Address already in use (os error 98)"
        )),
        "{output}"
    );
    assert!(!output.contains(LISTENING), "{output}");
    assert_eq!(status(port, "/readyz"), Some(200), "{}", first.output());
}

#[test]
fn the_version_argument_prints_the_version_and_any_other_is_refused() {
    let version = sr_http::server::Settings::default().version;
    let number = version.strip_prefix('v').unwrap();
    let out = Command::new(relay_bin()).arg("--version").output().unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        format!("semaffore {number}\n")
    );
    let out = Command::new(relay_bin()).arg("--help").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        "semaffore: no arguments are taken, the relay is configured by the bootstrap file and SEMAPHORE_* variables\n"
    );
}

#[test]
fn sighup_reads_the_bootstrap_file_again_and_the_relay_keeps_serving() {
    struct Case {
        name: &'static str,
        text: fn(&Site, u16) -> String,
        logged: &'static str,
    }
    let cases = [
        Case {
            name: "the same file",
            text: |site, port| site.bootstrap(port, ""),
            logged: "nothing that needs a restart changed",
        },
        Case {
            name: "another poll interval",
            text: |site, port| {
                site.bootstrap(port, "")
                    .replace("jitter: 0", "jitter: 0\n  pollInterval: 30s")
            },
            logged: "bootstrap settings changed that need a restart",
        },
        Case {
            name: "a file that does not load",
            text: |_, _| "version: 2\nbogus: true\n".to_owned(),
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
        Case {
            name: "a file without flag sources",
            text: |_, _| "version: 2\n".to_owned(),
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
        Case {
            name: "a source on a connection that does not run",
            text: |site, port| {
                site.bootstrap(port, "")
                    .replace("connection: control", "connection: nope")
            },
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let mut relay = site.start();
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        site.write(&(case.text)(&site, port));
        relay.signal("HUP");
        assert!(
            relay.has_logged(case.logged),
            "{}: {}",
            case.name,
            relay.output()
        );
        assert_eq!(status(port, "/readyz"), Some(200), "{}", case.name);
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: ended",
            case.name
        );
        // a second reload works as well: the signal is not used up. A change that needs a restart is logged once for
        // each change of the list, so the file changes again.
        let again = (case.text)(&site, port);
        site.write(&if case.logged.contains("need a restart") {
            again.replace("jitter: 0", "jitter: 0.1")
        } else {
            again
        });
        relay.signal("HUP");
        assert!(relay.has_logged_times(case.logged, 2), "{}", case.name);
    }
}

/// The status of the evaluation of the flag `f` with `key`, none when nothing answers.
fn evaluate(port: u16, key: &str) -> Option<u16> {
    let body = r#"{"context":{"targetingKey":"u"}}"#;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BOUND)).ok()?;
    write!(
        stream,
        "POST /ofrep/v1/evaluate/flags/f HTTP/1.0\r\nHost: x\r\nX-API-Key: {key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

#[test]
fn sighup_applies_a_changed_source_list_while_the_relay_keeps_serving() {
    struct Case {
        name: &'static str,
        sources: &'static [&'static str],
        /// The answer to the key of the flag set `a` and of the flag set `b`.
        want: (u16, u16),
        ready: &'static str,
    }
    let cases = [
        Case {
            name: "another source",
            sources: &["b/"],
            want: (401, 200),
            ready: "serving",
        },
        Case {
            name: "a source added",
            sources: &["b/", "a/"],
            want: (200, 200),
            ready: "serving",
        },
        Case {
            name: "the same sources in another order",
            sources: &["a/", "b/"],
            want: (200, 200),
            ready: "serving",
        },
        Case {
            name: "a source removed",
            sources: &["a/"],
            want: (200, 401),
            ready: "serving",
        },
        Case {
            name: "a source that cannot be listed",
            sources: &["loop/"],
            want: (401, 401),
            ready: "degraded",
        },
        Case {
            name: "the first source again",
            sources: &["a/"],
            want: (200, 401),
            ready: "serving",
        },
    ];
    let port = free_port();
    let site = Site::new(port, "");
    // a looping link where a directory is asked for: the listing fails
    std::os::unix::fs::symlink("loop", site.dir.path().join("loop")).unwrap();
    for set in ["a", "b"] {
        let dir = site.dir.path().join(set);
        std::fs::create_dir(&dir).unwrap();
        // a fake key that is only the name of the set
        let text = format!("name: {set}\napiKeys: [{set}]\nflags:\n  - key: f.yaml\n");
        std::fs::write(dir.join("set.yaml"), text).unwrap();
    }
    let flags = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    std::fs::write(site.dir.path().join("f.yaml"), flags).unwrap();
    let listed = |sources: &[&str]| {
        let lines: Vec<String> = sources
            .iter()
            .map(|prefix| format!("    - {{connection: control, prefix: {prefix}}}\n"))
            .collect();
        site.bootstrap(port, "").replace(
            "    - {connection: control, prefix: flagsets/}\n",
            &lines.concat(),
        )
    };
    site.write(&listed(&["a/"]));
    let mut relay = site.start();
    assert!(ready(&mut relay, port), "start: not ready");
    assert_eq!(evaluate(port, "a"), Some(200), "start");
    for case in cases {
        site.write(&listed(case.sources));
        relay.signal("HUP");
        let state = format!("\"state\":\"{}\"", case.ready);
        let mut got = (None, None, String::new());
        let matched = until(|| {
            got = (
                evaluate(port, "a"),
                evaluate(port, "b"),
                body(port, "/readyz"),
            );
            got.0 == Some(case.want.0) && got.1 == Some(case.want.1) && got.2.contains(&state)
        });
        assert!(matched, "{}: {got:?}\n{}", case.name, relay.output());
        assert_eq!(status(port, "/readyz"), Some(200), "{}", case.name);
    }
    assert!(
        !relay.output().contains("need a restart"),
        "{}",
        relay.output()
    );
}

/// The answer to `GET path`, empty when nothing answers.
fn body(port: u16, path: &str) -> String {
    let answer = || {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
        stream.set_read_timeout(Some(BOUND)).ok()?;
        write!(stream, "GET {path} HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
        let mut text = String::new();
        stream.read_to_string(&mut text).ok()?;
        Some(text)
    };
    answer().unwrap_or_default()
}

#[test]
fn a_reload_names_the_settings_that_need_a_restart_and_nothing_else() {
    struct Case {
        name: &'static str,
        text: fn(&Site, u16) -> String,
        settings: &'static str,
    }
    let cases = [
        Case {
            name: "a moved listener",
            text: |site, port| {
                let moved = port.wrapping_add(1).to_string();
                site.bootstrap(port, "").replace(&port.to_string(), &moved)
            },
            settings: "\"settings\":\"server.listeners\"",
        },
        Case {
            name: "a poll interval and a listener",
            text: |site, port| {
                let moved = port.wrapping_add(1).to_string();
                site.bootstrap(port, "")
                    .replace(&port.to_string(), &moved)
                    .replace("jitter: 0", "jitter: 0\n  pollInterval: 30s")
            },
            settings: "\"settings\":\"flagSets.pollInterval,server.listeners\"",
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let mut relay = site.start();
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        site.write(&(case.text)(&site, port));
        relay.signal("HUP");
        assert!(
            relay.has_logged(case.settings),
            "{}: {}",
            case.name,
            relay.output()
        );
        let output = relay.output();
        let line = output.lines().find(|l| l.contains(case.settings)).unwrap();
        assert!(
            line.contains("WARN") || line.contains("\"warn\""),
            "{}: {line}",
            case.name
        );
        assert!(
            !line.contains("other/") && !line.contains("127.0.0.1"),
            "{}: {line}",
            case.name
        );
    }
}

#[test]
fn a_reload_names_the_ignored_keys_again_only_when_they_changed() {
    const MESSAGE: &str = "bootstrap keys not supported by this relay are ignored";
    let port = free_port();
    let site = Site::new(port, "");
    let first = format!(
        "{}observability: {{metrics: {{}}}}\n",
        site.bootstrap(port, "")
    );
    site.write(&first);
    let mut relay = site.start();
    assert!(ready(&mut relay, port), "not ready");
    let lines = |relay: &Relay| relay.output().matches(MESSAGE).count();
    relay.signal("HUP");
    assert!(relay.has_logged("nothing that needs a restart"));
    assert_eq!(lines(&relay), 1, "{}", relay.output());
    site.write(&format!("{first}notifiers: {{}}\n"));
    relay.signal("HUP");
    assert!(
        relay.has_logged("notifiers,observability.metrics"),
        "{}",
        relay.output()
    );
    assert_eq!(lines(&relay), 2, "{}", relay.output());
    // the same keys once more: the list that was told is the new one, so no third line
    relay.signal("HUP");
    assert!(relay.has_logged_times("nothing that needs a restart", 3));
    assert_eq!(lines(&relay), 2, "{}", relay.output());
}

#[test]
fn a_sighup_after_the_stop_signal_is_not_read() {
    let port = free_port();
    let site = Site::new(port, "  shutdown: {drainDelay: 60s, timeout: 5s}\n");
    let mut relay = site.start();
    assert!(ready(&mut relay, port));
    relay.signal("TERM");
    assert!(until(|| status(port, "/readyz") == Some(503)));
    site.write("version: 2\nbogus: true\n");
    relay.signal("HUP");
    // whole requests served after the signal: the time a relay that did read the file needs to say so
    for _ in 0..50 {
        assert_eq!(status(port, "/readyz"), Some(503));
    }
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(1));
    assert!(!relay.output().contains("reload"), "{}", relay.output());
}
