//! The `config` object of `GET /info` against the objects the Go relay served in the same states
//! (`fixtures/info_config`), and the counters behind it. The relay runs in this process: its lanes and both listeners.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic
)]

mod common;
#[path = "common/seg_store.rs"]
mod seg_store;
#[path = "common/waiter.rs"]
mod waiter;

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::{exchange, run, TempDir, BOUND};
use seg_store::MemoryStore;
use sr_config::ApiKey;
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::{PollSettings, Spread, TimerWaiter, Waiter};
use sr_core::ratelimit::{Elapsed, Limit, Limited};
use sr_core::report::RequestLimit;
use sr_core::segments::{CallBound, ConnStates, SegmentSetup, Store, SystemTicker};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError};
use sr_core::state::{Registry, Status};
use sr_core::supervisor::{run_lanes, Schedule};
use sr_eval::Clock;
use sr_file::FileSource;
use sr_http::listen::{serve, Env, Limits, Server, DEFAULT_DRAIN};
use sr_http::server::{ops_router, router, AppState, Settings};
use sr_json::Value;
use sr_log::Logger;
use sr_rt::net::TcpListener;
use sr_rt::{watch, Handle, JoinHandle, ManualTimer, ThreadTimer};
use sr_time::Timestamp;
use waiter::{within_bound, ManualWaiter};

const FLAG_A: &str = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n";
const FLAG_B: &str = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n";
const OTHER: &str = "other:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: b}\n";

/// The clock of the request limit, which stands still: no request is ever given back.
struct Frozen;

impl Elapsed for Frozen {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// A clock that moves one second at every read.
#[derive(Default)]
struct Stepping(AtomicI64);

impl Clock for Stepping {
    fn now(&self) -> Timestamp {
        let second = self
            .0
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1_700_000_000);
        Timestamp::from_second(second).unwrap()
    }
}

/// A directory source whose listing the test can make fail.
struct Steered {
    files: FileSource,
    deny: Arc<AtomicBool>,
}

impl Source for Steered {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        if self.deny.load(Ordering::SeqCst) {
            return Box::pin(async { Err(SourceError::failed("denied")) });
        }
        self.files.list(prefix)
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.files.read(key)
    }
}

fn decoded(key: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard.decode(key).unwrap();
    String::from_utf8(bytes).unwrap()
}

fn encoded(text: &str) -> String {
    sr_crypto::base64::Encoding::Standard.encode(text.as_bytes())
}

fn json(text: &str) -> Value {
    sr_json::parse(text.as_bytes()).unwrap_or_else(|e| panic!("{e}: {text:?}"))
}

/// Wait for `future`, at most [`BOUND`].
async fn within<F: Future>(future: F) -> Option<F::Output> {
    within_bound(BOUND, future).await
}

fn set_file(name: &str, key: &str, flags: &str) -> String {
    let secret = decoded(key);
    format!("name: {name}\napiKeys: [{secret}]\nflags:\n  - {flags}\n")
}

fn write(root: &Path, key: &str, text: &str) {
    let path = root.join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

struct Relay {
    dir: TempDir,
    status: Arc<Status>,
    deny: Arc<AtomicBool>,
    schedule: Arc<ManualWaiter>,
    ops: String,
    api: String,
    registry: Arc<Registry>,
    lanes: u64,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    /// Ends both listeners.
    closing: watch::Sender<bool>,
    listeners: [JoinHandle<()>; 2],
}

/// Serve `service` on a port of its own until `closed` changes; its address.
fn listen<S: sr_http::service::Service>(
    handle: &Handle,
    service: S,
    closed: &watch::Sender<bool>,
) -> (String, JoinHandle<()>) {
    let socket = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 128).unwrap();
    let address = socket.local_addr().unwrap().to_string();
    let env = Env {
        handle: handle.clone(),
        timer: Arc::new(ThreadTimer::new().unwrap()),
        log: Logger::disabled(),
        stats: Arc::default(),
    };
    let server = Server {
        socket,
        service: Arc::new(service),
        tls: None,
        limits: Limits::ops(false, DEFAULT_DRAIN),
    };
    let mut closed = closed.subscribe();
    let task = handle.spawn(serve(server, env, async move {
        let _ = closed.changed().await;
    }));
    (address, task)
}

fn request(address: &str, head: &str, header: &str, body: &str) -> (u16, Value) {
    let text = exchange(
        address,
        &format!(
            "{head} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{header}content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    let status = text
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status: {text:?}"));
    let body = text.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    (
        status,
        sr_json::parse(body.as_bytes()).unwrap_or(Value::Null),
    )
}

fn schedule(schedule: &Arc<ManualWaiter>) -> Schedule {
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(schedule),
        Arc::new(ManualWaiter::new()),
    );
    Schedule {
        settings: PollSettings::default(),
        waits,
        spread: Spread::new(7),
        timer: Arc::new(ManualTimer::new()),
    }
}

struct Setup {
    two: bool,
    limit: Option<u32>,
    admin: Vec<ApiKey>,
}

impl Relay {
    async fn start(handle: &Handle, setup: Setup) -> Self {
        Self::start_logged(handle, &sr_log::Capture::default(), setup).await
    }

    /// As [`Relay::start`], with what the registry and the loader log in `logged`.
    async fn start_logged(handle: &Handle, logged: &sr_log::Capture, setup: Setup) -> Self {
        let dir = TempDir::new();
        write(dir.path(), "f.yaml", FLAG_A);
        let key = encoded("key-one");
        write(
            dir.path(),
            "flagsets/s.yaml",
            &set_file("s", &key, "{key: f.yaml}"),
        );
        let mut set_sources = vec![source("control", "flagsets/")];
        if setup.two {
            write(dir.path(), "g.yaml", OTHER);
            let key = encoded("key-two");
            let text = set_file("t", &key, "{connection: second, key: g.yaml}");
            write(dir.path(), "more/t.yaml", &text);
            set_sources.push(source("second", "more/"));
        }
        let deny = Arc::new(AtomicBool::new(false));
        let status = Arc::new(Status::new());
        let mut sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::new();
        for name in ["control", "second"] {
            let files = Steered {
                files: FileSource::new(handle, dir.path().to_path_buf()),
                deny: Arc::clone(&deny),
            };
            match setup.limit.filter(|_| name == "control") {
                Some(limit) => {
                    let counted = Arc::new(Limit::new(limit, Arc::new(Frozen)));
                    let limited = Limited::behind(files, Arc::clone(&counted));
                    status.set_request_limits(vec![RequestLimit {
                        connection: name.to_owned(),
                        max_per_second: limit,
                        limit: counted,
                    }]);
                    sources.insert(name.to_owned(), Arc::new(limited));
                }
                None => {
                    sources.insert(name.to_owned(), Arc::new(files));
                }
            }
        }
        let log = Logger::new(
            sr_log::Format::Text,
            sr_log::Level::Debug,
            Arc::new(logged.clone()),
        );
        let registry =
            Arc::new(Registry::guarded(setup.admin, Arc::clone(&status)).with_logger(log));
        let clock = Arc::new(Stepping::default());
        let lanes = u64::try_from(set_sources.len()).unwrap();
        let config = LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources,
            default_set: None,
        };
        let loader = Loader::new(
            handle,
            config,
            sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_clock(Arc::<Stepping>::clone(&clock))
        .with_refused_span_headers(&["x-team".to_owned()]);
        let waiter = Arc::new(ManualWaiter::new());
        let (stop, stopped) = watch::channel(false);
        let task = handle.spawn(run_lanes(loader, schedule(&waiter), stopped, None, None));
        let state = AppState {
            registry: Arc::clone(&registry),
            status: Arc::clone(&status),
            clock,
            settings: Arc::new(Settings::default()),
        };
        let (closing, _) = watch::channel(false);
        let (api, main) = listen(handle, router(state.clone()), &closing);
        let (ops, probes) = listen(handle, ops_router(state), &closing);
        let relay = Self {
            dir,
            status,
            deny,
            schedule: waiter,
            ops,
            api,
            registry,
            lanes,
            stop,
            task,
            closing,
            listeners: [main, probes],
        };
        relay.passed(lanes).await;
        relay
    }

    async fn passed(&self, count: u64) {
        let mut seen = self.status.subscribe();
        let reached = matches!(within(seen.wait_for(|n| *n >= count)).await, Some(Ok(_)));
        assert!(reached, "the pass did not end");
    }

    /// One pass of every lane after a change.
    async fn pass(&self) {
        // two rounds: a tick may release a lane that already passed in this round
        for _ in 0..2 {
            for _ in 0..self.lanes {
                let next = self.status.passes().saturating_add(1);
                self.schedule.tick();
                self.passed(next).await;
            }
        }
    }

    fn config(&self) -> Value {
        let (_, info) = request(&self.ops, "GET /info", "", "");
        info.at("config").clone()
    }

    /// The status of an evaluation of the flag `on` asked with `key`.
    fn status_of(&self, key: &str) -> u16 {
        let header = format!("authorization: Bearer {key}\r\n");
        let body = r#"{"context":{"targetingKey":"u"}}"#;
        request(&self.api, "POST /ofrep/v1/evaluate/flags/on", &header, body).0
    }

    async fn stop(self) {
        self.stop.send_replace(true);
        assert!(matches!(within(self.task).await, Some(Ok(()))));
        self.closing.send_replace(true);
        for listener in self.listeners {
            assert!(matches!(within(listener).await, Some(Ok(()))));
        }
    }
}

fn source(connection: &str, prefix: &str) -> SetSource {
    SetSource {
        connection: connection.to_owned(),
        prefix: Some(prefix.to_owned()),
        key: None,
    }
}

/// Replace what differs by run (times, pass counts) and by relay (the checksum of the content, the checksum and size
/// of the document semaphore makes of a flag set file, the wording of a reason) with its type, when it has that type.
fn comparable(value: &mut Value) {
    match value {
        Value::Object(map) => {
            let set_document = map.get("kind").and_then(Value::as_str) == Some("flagSets");
            for (key, child) in map.iter_mut() {
                let varies = match key.as_str() {
                    "lastPass"
                    | "lastConfirmed"
                    | "lastSuccessfulReload"
                    | "at"
                    | "lastErrorAt" => {
                        let text = child.as_str().unwrap();
                        assert!(
                            text.ends_with('Z') && text.parse::<Timestamp>().is_ok(),
                            "{text}"
                        );
                        true
                    }
                    "ageSeconds" | "passes" | "passesSeen" => matches!(child, Value::Number(_)),
                    "contentChecksum" | "reason" => child.is_string(),
                    "checksum" | "checksumHeld" | "checksumListed" | "size" => set_document,
                    _ => false,
                };
                if varies {
                    let kind = if child.is_string() { "text" } else { "number" };
                    *child = Value::String(kind.to_owned());
                } else {
                    comparable(child);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(comparable),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[track_caller]
fn assert_as_semaphore(state: &str, got: &Value, fixture: &str) {
    let mut got = got.clone();
    let mut want = json(fixture);
    comparable(&mut got);
    comparable(&mut want);
    assert_eq!(got, want, "{state}");
}

fn time(config: &Value, group: &str, field: &str) -> Timestamp {
    config
        .at(group)
        .at(field)
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("fixtures/info_config/", $name, ".json"))
    };
}

/// A state: its name, the file that leads to it with its new text (none: removed), and the Go object.
type Step<'a> = (&'a str, Option<(&'a str, Option<&'a str>)>, &'a str);

#[test]
fn info_config_is_semaphores_through_the_life_of_a_flag_file() {
    run(|handle| async move {
        let handle = &handle;
        let relay = Relay::start(
            handle,
            Setup {
                two: false,
                limit: None,
                admin: Vec::new(),
            },
        )
        .await;
        let flags = "f.yaml";
        let set = "flagsets/s.yaml";
        let secret = encoded("key-one");
        let good_set = set_file("s", &secret, "{key: f.yaml}");
        let steps: [Step<'_>; 7] = [
            ("fresh", None, fixture!("fresh")),
            ("changed", Some((flags, Some(FLAG_B))), fixture!("changed")),
            (
                "invalid",
                Some((flags, Some("on: [unclosed\n"))),
                fixture!("invalid"),
            ),
            (
                "repaired",
                Some((flags, Some(FLAG_A))),
                fixture!("repaired"),
            ),
            ("sighup", Some((set, Some(&good_set))), fixture!("sighup")),
            (
                "invalid_set",
                Some((set, Some("name: [\n"))),
                fixture!("invalid_set"),
            ),
            ("removed_set", Some((set, None)), fixture!("removed_set")),
        ];
        let mut confirmed = Timestamp::UNIX_EPOCH;
        let mut reloaded = Timestamp::UNIX_EPOCH;
        for (state, change, want) in steps {
            match change {
                Some((key, Some(text))) => write(relay.dir.path(), key, text),
                Some((key, None)) => std::fs::remove_file(relay.dir.path().join(key)).unwrap(),
                None => {}
            }
            if state != "fresh" {
                relay.pass().await;
            }
            let got = relay.config();
            assert_as_semaphore(state, &got, want);
            let last = time(&got, "staleness", "lastConfirmed");
            assert!(last >= confirmed, "{state}: lastConfirmed went back");
            confirmed = last;
            let last = time(&got, "staleness", "lastSuccessfulReload");
            assert!(last >= reloaded, "{state}: lastSuccessfulReload went back");
            reloaded = last;
        }
        relay.stop().await;
    });
}

#[test]
fn info_config_shows_a_request_limit_and_two_sources_as_semaphore_does() {
    run(|handle| async move {
        let handle = &handle;
        let cases = [
            ("limit", false, Some(50), fixture!("limit")),
            ("two", true, None, fixture!("two")),
        ];
        for (state, two, limit, want) in cases {
            let relay = Relay::start(
                handle,
                Setup {
                    two,
                    limit,
                    admin: Vec::new(),
                },
            )
            .await;
            assert_as_semaphore(state, &relay.config(), want);
            relay.stop().await;
        }
    });
}

#[test]
fn a_listing_that_fails_is_counted_and_told_until_one_works() {
    run(|handle| async move {
        let handle = &handle;
        let relay = Relay::start(
            handle,
            Setup {
                two: false,
                limit: None,
                admin: Vec::new(),
            },
        )
        .await;
        let before = relay.config();
        relay.deny.store(true, Ordering::SeqCst);
        relay.pass().await;
        let failed = relay.config();
        let sources = failed.at("flagSources");
        assert_eq!(sources.at("failures"), &json("2"));
        assert_eq!(sources.at("passes"), &json("1"));
        assert_eq!(
            sources.at("lastPass"),
            before.at("flagSources").at("lastPass")
        );
        assert_eq!(
            sources.at("lastError").as_str(),
            Some("polling: pass failed: cannot list control/flagsets/: unavailable")
        );
        assert!(sources.at("lastErrorAt").is_string());
        let first = sources
            .at("incompleteSources")
            .as_array()
            .and_then(|list| list.first())
            .unwrap();
        assert_eq!(first.at("source").as_str(), Some("control/flagsets/"));
        assert_eq!(first.at("reason").as_str(), Some("unavailable"));
        assert_eq!(failed.at("generation"), before.at("generation"));
        relay.deny.store(false, Ordering::SeqCst);
        relay.pass().await;
        let again = relay.config();
        for field in ["lastError", "lastErrorAt", "incompleteSources"] {
            assert_eq!(again.at("flagSources").get(field), None, "{field}");
        }
        assert_eq!(again.at("flagSources").at("passes"), &json("3"));
        relay.stop().await;
    });
}

#[test]
fn refused_requests_and_cache_saves_are_counted() {
    run(|handle| async move {
        let handle = &handle;
        let relay = Relay::start(
            handle,
            Setup {
                two: false,
                limit: Some(4),
                admin: Vec::new(),
            },
        )
        .await;
        relay.pass().await;
        let limited = relay.config();
        let first = limited
            .at("requestLimits")
            .as_array()
            .and_then(|list| list.first())
            .unwrap();
        assert_eq!(first.at("maxPerSecond"), &json("4"));
        assert!(first.at("refused").as_u64().unwrap() > 0);
        assert!(limited.at("flagSources").at("failures").as_u64().unwrap() > 0);
        assert_eq!(limited.at("generation"), &json("1"));

        relay.status.cache_in_use();
        relay.status.saved(true);
        relay.status.saved(false);
        let want = json(
            r#"{"lastSaveError": "save failed", "saves": 1, "saveErrors": 1, "keptFlags": 0, "enabled": true}"#,
        );
        assert_eq!(relay.config().at("state"), &want);
        relay.stop().await;
    });
}

#[test]
fn an_admin_key_collision_is_told_on_the_flag_set_as_semaphore_tells_it() {
    run(|handle| async move {
        let handle = &handle;
        let admin = ApiKey::from(decoded(&encoded("key-one")));
        let relay = Relay::start(
            handle,
            Setup {
                two: true,
                limit: None,
                admin: vec![admin],
            },
        )
        .await;
        let other = r#"{"name": "t", "state": "ready", "problems": [], "flags": 1, "apiKeys": 1, "rejected": 0}"#;
        let collided = json(&format!(
            r#"[{{"name": "s", "state": "degraded", "problems": [{{"code": "admin-key-collision"}}],
            "flags": 1, "apiKeys": 0, "rejected": 0}}, {other}]"#
        ));
        let got = relay.config();
        assert_eq!(got.at("disabledAdminKeys"), &json("1"), "collision");
        assert_eq!(got.at("flagSets"), &collided, "collision");

        // the admin key is rotated away
        relay.registry.set_admin_keys(Vec::new());
        let clear = json(&format!(
            r#"[{{"name": "s", "state": "ready", "problems": [], "flags": 1, "apiKeys": 1, "rejected": 0}}, {other}]"#
        ));
        let got = relay.config();
        assert_eq!(got.at("disabledAdminKeys"), &json("0"), "rotated");
        assert_eq!(got.at("flagSets"), &clear, "rotated");
        relay.stop().await;
    });
}

/// The checksums and sizes `/info` shows: the content checksum, then each object by its kind.
fn sums(config: &Value) -> (Value, BTreeMap<String, [Value; 4]>) {
    let held = config.at("objects").as_array().unwrap();
    let objects = config
        .at("flagSources")
        .at("objects")
        .as_array()
        .unwrap()
        .iter()
        .map(|object| {
            let state = held
                .iter()
                .find(|o| o.at("name") == object.at("name"))
                .unwrap();
            let shown = [
                object.at("checksum").clone(),
                object.at("size").clone(),
                state.at("checksumHeld").clone(),
                state.at("checksumListed").clone(),
            ];
            (object.at("kind").as_str().unwrap().to_owned(), shown)
        })
        .collect();
    (
        config.at("flagSources").at("contentChecksum").clone(),
        objects,
    )
}

// "key-one"
const FIRST: &str = "a2V5LW9uZQ==";
// "key-rotated-longer"
const ROTATED: &str = "a2V5LXJvdGF0ZWQtbG9uZ2Vy";

struct Rotation {
    name: &'static str,
    /// The API key of the flag set file after the change, in base64.
    key: &'static str,
    flags: &'static str,
    /// The kinds of the objects whose checksums change.
    changed: &'static [&'static str],
    /// The answer to the first key after the change.
    first_key: u16,
}
async fn change_and_compare(relay: &Relay, case: &Rotation) {
    let before = relay.config();
    assert_eq!(relay.status_of(&decoded(FIRST)), 200, "{}", case.name);
    write(relay.dir.path(), "f.yaml", case.flags);
    write(
        relay.dir.path(),
        "flagsets/s.yaml",
        &set_file("s", case.key, "{key: f.yaml}"),
    );
    relay.pass().await;
    let after = relay.config();
    let ((content, objects), (new_content, new_objects)) = (sums(&before), sums(&after));
    assert_eq!(
        content != new_content,
        !case.changed.is_empty(),
        "{}: contentChecksum",
        case.name
    );
    let changed: Vec<&str> = objects
        .iter()
        .filter(|(kind, shown)| new_objects.get(*kind) != Some(*shown))
        .map(|(kind, _)| kind.as_str())
        .collect();
    assert_eq!(changed, case.changed, "{}: objects", case.name);
    assert_eq!(
        after.at("generation").as_u64(),
        before
            .at("generation")
            .as_u64()
            .map(|n| n.saturating_add(1)),
        "{}: generation",
        case.name
    );
    assert_eq!(
        relay.status_of(&decoded(case.key)),
        200,
        "{}: the key of the file",
        case.name
    );
    assert_eq!(
        relay.status_of(&decoded(FIRST)),
        case.first_key,
        "{}: the first key",
        case.name
    );
}

/// Nothing `/info` shows comes from an API key; a change of a key still takes effect and is a new generation.
#[test]
fn info_checksums_take_nothing_from_the_api_keys() {
    run(|handle| async move {
        let handle = &handle;
        let cases = [
            Rotation {
                name: "only the key changes, to one of another length",
                key: ROTATED,
                flags: FLAG_A,
                changed: &[],
                first_key: 401,
            },
            Rotation {
                name: "only a flag value changes",
                key: FIRST,
                flags: FLAG_B,
                changed: &["flags"],
                first_key: 200,
            },
        ];
        for case in cases {
            let relay = Relay::start(
                handle,
                Setup {
                    two: false,
                    limit: None,
                    admin: Vec::new(),
                },
            )
            .await;
            change_and_compare(&relay, &case).await;
            relay.stop().await;
        }
    });
}

#[test]
fn the_reason_of_a_repeated_api_key_holds_no_hash_of_it() {
    run(|handle| async move {
        let handle = &handle;
        // not a subscriber of this thread only: another test can then leave the line of the problem disabled
        let logged = sr_log::Capture::default();
        let relay = Relay::start_logged(
            handle,
            &logged,
            Setup {
                two: false,
                limit: None,
                admin: Vec::new(),
            },
        )
        .await;
        // "key-one"
        let key = decoded("a2V5LW9uZQ==");
        write(
            relay.dir.path(),
            "flagsets/s.yaml",
            &format!("name: s\napiKeys: [{key}, {key}]\nflags:\n  - {{key: f.yaml}}\n"),
        );
        // a problem is told when a second complete pass finds it
        relay.pass().await;
        relay.pass().await;
        let config = relay.config();
        relay.stop().await;
        let info = sr_json::to_string(&config);
        let log = logged.text();
        let first = config
            .at("flagSources")
            .at("invalid")
            .as_array()
            .and_then(|list| list.first())
            .unwrap();
        assert_eq!(
        first.at("reason").as_str(),
        Some(
            "flag set: flagspec: invalid document: documents[0].flagSets[0].apiKeys[1]: duplicate of \
             documents[0].flagSets[0].apiKeys[0]"
        )
    );
        assert!(log.contains("duplicate of"), "{log}");
        let digest = sr_crypto::sha256::sha256(key.as_bytes());
        let start = digest.first_chunk().copied().map(u32::from_be_bytes);
        let hash = format!("{:08x}", start.unwrap());
        for (place, text) in [("/info", info), ("the log", log)] {
            assert!(!text.contains(&hash), "{place}: a hash of the key");
            assert!(!text.contains(&key), "{place}: the key");
        }
    });
}

// semaphore run with `refusedHeaders: [x-team]`: a flag that asks for one is not served, its flag set and `/readyz` say
// `degraded`, the flag is counted as rejected and no load is
#[test]
fn a_flag_that_asks_for_a_refused_header_is_rejected_as_semaphore_says_it() {
    run(|handle| async move {
        let handle = &handle;
        const ASKS: &str =
            "asks:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n  \
                        spanAttributes: {requestHeaders: [x-team]}\n";
        let relay = Relay::start(
            handle,
            Setup {
                two: false,
                limit: None,
                admin: Vec::new(),
            },
        )
        .await;
        let states = [
            (format!("{FLAG_A}{ASKS}"), "degraded", "degraded", 1),
            (FLAG_A.to_owned(), "serving", "ready", 0),
        ];
        for (file, readiness, set_state, rejected) in states {
            write(relay.dir.path(), "f.yaml", &file);
            relay.pass().await;
            let (_, ready) = request(&relay.ops, "GET /readyz", "", "");
            assert_eq!(ready.at("state").as_str(), Some(readiness));
            let config = relay.config();
            let set = config
                .at("flagSets")
                .as_array()
                .and_then(|list| list.first())
                .unwrap();
            assert_eq!(
                (
                    set.at("state").as_str(),
                    set.at("flags").as_u64(),
                    set.at("rejected").as_u64()
                ),
                (Some(set_state), Some(1), Some(rejected)),
            );
            let object = config
                .at("objects")
                .as_array()
                .unwrap()
                .iter()
                .find(|object| object.at("kind").as_str() == Some("flags"))
                .unwrap();
            assert_eq!(
                (
                    object.at("flags").as_u64(),
                    object.at("rejected").as_u64(),
                    config.at("flagSources").at("flags").as_u64()
                ),
                (Some(1), Some(rejected), Some(1 + rejected)),
            );
            assert_eq!(config.at("reloads").at("rejected"), &json("0"));
            assert_eq!(config.get("lastRejected"), None);
        }
        relay.stop().await;
    });
}

/// `lastReload` is the latest event, not the latest stamp: a clock that moved back between a reload that changed
/// nothing and a change that was applied does not bring the older one back.
#[test]
fn last_reload_is_the_latest_event_when_the_clock_moves_back() {
    run(|handle| async move {
        let handle = &handle;
        let relay = Relay::start(
            handle,
            Setup {
                two: false,
                limit: None,
                admin: Vec::new(),
            },
        )
        .await;
        // later than every stamp of the clock of the loader
        let late = Timestamp::from_second(4_000_000_000).unwrap();
        relay.status.count_ignored_reload(late);
        write(relay.dir.path(), "f.yaml", FLAG_B);
        relay.pass().await;
        assert_eq!(
            relay.config().at("lastReload").at("outcome").as_str(),
            Some("applied")
        );
    });
}

#[test]
fn a_rejected_reload_is_told_by_the_order_of_events_when_the_clock_moves_back() {
    run(|handle| async move {
        let handle = &handle;
        #[derive(Clone, Copy)]
        enum Event {
            Ignored(i64),
            Rejected(i64),
            Applied,
        }
        struct Case {
            name: &'static str,
            events: &'static [Event],
            /// The outcome of `lastReload`, and of `lastRejected` (empty when there is none).
            want: (&'static str, &'static str),
        }
        // the stamps are later than every one of the clock of the loader, so those given after them step back
        let cases = [
            Case {
                name: "a rejection after an ignored round with a later stamp",
                events: &[
                    Event::Ignored(4_000_000_001),
                    Event::Rejected(4_000_000_000),
                ],
                want: ("rejected", "rejected"),
            },
            Case {
                name: "a rejection stamped before the round that applied",
                events: &[Event::Rejected(1)],
                want: ("rejected", "rejected"),
            },
            Case {
                name: "a round applied after a rejection with a later stamp",
                events: &[Event::Rejected(4_000_000_000), Event::Applied],
                want: ("applied", ""),
            },
            Case {
                name: "an ignored round after a rejection with a later stamp",
                events: &[Event::Rejected(4_000_000_000), Event::Ignored(1)],
                want: ("ignored", "rejected"),
            },
        ];
        for case in cases {
            let relay = Relay::start(
                handle,
                Setup {
                    two: false,
                    limit: None,
                    admin: Vec::new(),
                },
            )
            .await;
            for event in case.events {
                match *event {
                    Event::Ignored(at) => relay
                        .status
                        .count_ignored_reload(Timestamp::from_second(at).unwrap()),
                    Event::Rejected(at) => relay
                        .status
                        .count_rejected_reload(Timestamp::from_second(at).unwrap()),
                    Event::Applied => {
                        write(relay.dir.path(), "f.yaml", FLAG_B);
                        relay.pass().await;
                    }
                }
            }
            let config = relay.config();
            let outcome = |field: &str| config.at(field).at("outcome").as_str().unwrap_or_default();
            let got = (outcome("lastReload"), outcome("lastRejected"));
            assert_eq!(got, case.want, "{}", case.name);
            relay.stop().await;
        }
    });
}

/// `segmentBindings` of a relay with one snapshot segment in each segments file: `x.yaml` (3 members), `y.yaml` (2).
/// `sets` gives each flag set file and the segments files it names; the files of `flagsets/` and `more/` are two
/// places.
async fn bindings_of(handle: &Handle, sets: &[(&str, &[&str])]) -> Value {
    let dir = TempDir::new();
    write(dir.path(), "f.yaml", FLAG_A);
    for (file, segment) in [("x.yaml", "a"), ("y.yaml", "b")] {
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: {segment}, connection: v, mode: snapshot, key: {segment}}}\n"
        );
        write(dir.path(), file, &text);
    }
    let mut set_sources = Vec::new();
    for (file, segments) in sets {
        let (place, name) = file.split_once('/').unwrap();
        let key = encoded(&format!("key-{name}"));
        let named: Vec<String> = segments
            .iter()
            .map(|key| format!("{{connection: control, key: {key}}}"))
            .collect();
        let text = format!(
            "{}segments: [{}]\n",
            set_file(name, &key, "{connection: control, key: f.yaml}"),
            named.join(", ")
        );
        write(dir.path(), &format!("{file}.yaml"), &text);
        if !set_sources
            .iter()
            .any(|(found, _): &(&str, SetSource)| *found == place)
        {
            set_sources.push((place, source(place, &format!("{place}/"))));
        }
    }
    let store = Arc::new(MemoryStore::new());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    store.put_set("a", &["1", "2", "3"]);
    store.put_set("b", &["1", "2"]);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        states: ConnStates::default(),
        call: CallBound::new(
            None,
            Arc::new(TimerWaiter::new(Arc::new(ManualTimer::new()))),
        ),
    };
    let sources: BTreeMap<String, Arc<dyn Source>> = ["control", "flagsets", "more"]
        .into_iter()
        .map(|name| {
            let files: Arc<dyn Source> =
                Arc::new(FileSource::new(handle, dir.path().to_path_buf()));
            (name.to_owned(), files)
        })
        .collect();
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: set_sources.into_iter().map(|(_, source)| source).collect(),
        default_set: None,
    };
    let lanes = u64::try_from(config.set_sources.len()).unwrap();
    let loader = Loader::new(
        handle,
        config,
        sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(setup);
    let (stop, stopped) = watch::channel(false);
    // each place has a loader of its own under the lanes, so each parses its own document of one file
    let waiter = Arc::new(ManualWaiter::new());
    let task = handle.spawn(run_lanes(loader, schedule(&waiter), stopped, None, None));
    let mut seen = status.subscribe();
    let passed = matches!(within(seen.wait_for(|n| *n >= lanes)).await, Some(Ok(_)));
    assert!(passed, "the pass did not end");
    for set in registry.load().sets() {
        set.segments.as_ref().unwrap().0.refresh().await;
    }
    let state = AppState {
        registry,
        status,
        clock: Arc::new(Stepping::default()),
        settings: Arc::new(Settings::default()),
    };
    let (closing, _) = watch::channel(false);
    let (ops, probes) = listen(handle, ops_router(state), &closing);
    let (_, info) = request(&ops, "GET /info", "", "");
    stop.send_replace(true);
    assert!(matches!(within(task).await, Some(Ok(()))));
    closing.send_replace(true);
    assert!(matches!(within(probes).await, Some(Ok(()))));
    info.at("config").at("segmentBindings").clone()
}

// Go keeps one binding for each segments object (connection, key and content of the file) and connection
// (`flagdata.objectName`, `segmentruntime.Bindings`), however many flag sets and places name it
#[test]
fn a_segments_file_is_one_binding_however_many_flag_sets_and_places_name_it() {
    run(|handle| async move {
        let handle = &handle;
        struct Case {
            name: &'static str,
            sets: &'static [(&'static str, &'static [&'static str])],
            want: &'static str,
        }
        let cases = [
            Case {
                name: "two places name one file",
                sets: &[("flagsets/s", &["x.yaml"]), ("more/t", &["x.yaml"])],
                want: r#"{"live":1,"snapshots":[{"connection":"v","loaded":1,"stale":0,"missing":0,"neverLoaded":0,"members":3}]}"#,
            },
            Case {
                name: "one set names a file of another and a file more",
                sets: &[
                    ("flagsets/s", &["x.yaml"]),
                    ("flagsets/t", &["x.yaml", "y.yaml"]),
                ],
                want: r#"{"live":2,"snapshots":[{"connection":"v","loaded":2,"stale":0,"missing":0,"neverLoaded":0,"members":5}]}"#,
            },
        ];
        for case in cases {
            let want = json(case.want);
            assert_eq!(bindings_of(handle, case.sets).await, want, "{}", case.name);
        }
    });
}
