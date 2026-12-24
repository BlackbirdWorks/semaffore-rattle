//! Rows over the real routes on a bound listener, and the start gate against the passes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use semaffore::app::{first_start_end, start_failure, RunError};
use sr_config::Layout;
use sr_core::loader::Loader;
use sr_core::poll::{
    run_after_connections_refreshable, Awaited, Check, Class, PollSettings, Polling, Spread,
    StartFailed, StartGate, Tally, Target, Waiter, CHECK_RETRY_EVERY,
};
use sr_core::segments::{default_key, Store};
use sr_core::source::BoxFuture;
use sr_core::state::{Readiness, Registry, Status};
use sr_http::listen::{serve, Env, Limits, Server, Stats};
use sr_http::server::{router, AppState, Settings};
use sr_json::Value;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::net::TcpListener;
use sr_rt::{mpsc, now_or_never, oneshot, watch, yield_now, Handle, JoinHandle, ManualTimer};

use super::{flag_file, rig_over, value, FixedClock, Mem, GATED, KEY, SEGMENT_SET, SET, SNAPSHOT};
use crate::common::{exchange, run, wiring, BOUND};
use crate::seg_store::MemoryStore;

struct Served {
    address: String,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Served {
    /// The main routes over `registry` and `status` on a port of the kernel's choice.
    fn start(handle: &Handle, registry: &Arc<Registry>, status: &Arc<Status>) -> Self {
        let state = AppState {
            registry: Arc::clone(registry),
            status: Arc::clone(status),
            clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
            settings: Arc::new(Settings::default()),
        };
        let socket = TcpListener::bind(handle, "127.0.0.1:0".parse().unwrap(), 128).unwrap();
        let address = socket.local_addr().unwrap().to_string();
        let server = Server {
            socket,
            service: Arc::new(router(state)),
            tls: None,
            limits: Limits::api(false, Duration::from_secs(5)),
        };
        let env = Env {
            handle: handle.clone(),
            timer: wiring(handle).timer,
            log: Logger::disabled(),
            stats: Arc::new(Stats::default()),
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let task = handle.spawn(async move {
            serve(server, env, async move {
                let _ = stopped.await;
            })
            .await;
        });
        Self {
            address,
            stop,
            task,
        }
    }

    async fn end(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }
}

/// The status code and the JSON body of one request.
fn answer(address: &str, request: &str) -> (u16, Value) {
    let text = exchange(address, request);
    let code = text
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status: {text:?}"));
    let body = text.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    let body = sr_json::parse(body.as_bytes()).unwrap_or_else(|e| panic!("{e}: {text:?}"));
    (code, body)
}

fn evaluate(address: &str, path: &str) -> Value {
    let body = r#"{"context":{"targetingKey":"user"}}"#;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: relay\r\nConnection: close\r\nX-Api-Key: {KEY}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    answer(address, &request).1
}

fn number(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(number) => number.as_i64(),
        _ => None,
    }
}

const GENERATIONS: i64 = 300;
const READERS: usize = 4;
const FLAGS_PER_FILE: i64 = 5;

fn generation_files(generation: i64) -> Vec<(String, String)> {
    ["a", "b"]
        .iter()
        .map(|file| {
            let mut body = String::new();
            for i in 0..FLAGS_PER_FILE {
                let _ = writeln!(
                    body,
                    "{file}{i}:\n  variations: {{v: {generation}}}\n  defaultRule: {{name: d, variation: v}}"
                );
            }
            (format!("{file}.yaml"), body)
        })
        .collect()
}

/// One reader: single and bulk answers in turn until the reloads are over; the last generation it saw and its rounds.
fn read_in_turn(address: &str, done: &AtomicBool) -> Result<(i64, u64), String> {
    let (mut last, mut answers) = (0_i64, 0_u64);
    loop {
        let single = evaluate(address, "/ofrep/v1/evaluate/flags/a0");
        let seen = number(single.get("value")).ok_or("no single answer")?;
        if seen < last {
            return Err(format!("single went back from {last} to {seen}"));
        }
        last = seen;
        let bulk = evaluate(address, "/ofrep/v1/evaluate/flags");
        let flags = bulk
            .get("flags")
            .and_then(Value::as_array)
            .ok_or("no bulk answer")?;
        let generations: BTreeSet<i64> = flags
            .iter()
            .filter_map(|flag| number(flag.get("value")))
            .collect();
        if flags.len() != 10 || generations.len() != 1 {
            return Err(format!("a bulk answer mixes generations: {generations:?}"));
        }
        let all = generations.iter().copied().next().unwrap_or_default();
        if all < last {
            return Err(format!("bulk went back from {last} to {all}"));
        }
        last = all;
        answers += 1;
        // checked after a full round: a reader that starts after the last reload still answers once
        if done.load(Ordering::Acquire) {
            return Ok((last, answers));
        }
    }
}

/// Reloads in a loop against the real HTTP routes (single and bulk) of a bound listener: every flag carries the
/// generation, a bulk answer holds one generation (the handler resolves one snapshot per request), and no reader sees
/// a generation older than one it already saw (newest wins).
#[test]
fn reloads_against_http_requests_never_mix_or_go_back() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put(
            "sets/s.yaml",
            "name: s\napiKeys: [reload-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n",
        );
        mem.put_all(&generation_files(1));
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        let served = Served::start(&handle, &rig.registry, &rig.status);
        let done = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..READERS)
            .map(|_| {
                let (address, done) = (served.address.clone(), Arc::clone(&done));
                std::thread::spawn(move || read_in_turn(&address, &done))
            })
            .collect();
        for generation in 2..=GENERATIONS {
            mem.put_all(&generation_files(generation));
            rig.loader.pass().await;
            yield_now().await;
        }
        done.store(true, Ordering::Release);
        for reader in readers {
            let (last, answers) = reader.join().unwrap().unwrap();
            assert!(answers > 0, "a reader answered");
            assert!(last <= GENERATIONS);
        }
        assert_eq!(value(&rig, "b4").await, Some(GENERATIONS));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        served.end().await;
    });
}

const START_LIMIT: Duration = Duration::from_secs(30);

/// A `startup: wait` store that the test brings up (`up`), or that never answers.
struct Switch {
    up: watch::Receiver<bool>,
}

impl Awaited for Switch {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            if *self.up.borrow() {
                Check::Passed
            } else {
                Check::Failed(Class::Timeout, "")
            }
        })
    }

    fn target(&self) -> Target {
        store_target()
    }
}

fn store_target() -> Target {
    Target {
        kind: "valkey",
        endpoint: "db:6379".to_owned(),
        dial_bound: Duration::from_secs(5),
    }
}

fn store_failed(name: &str) -> StartFailed {
    StartFailed {
        name: name.to_owned(),
        target: store_target(),
        class: Class::Timeout,
    }
}

/// A waiter that the test drives: the pause between two tries of the check returns at once, the bound of the check
/// ends at once when `limit_ends` and never otherwise, and each other wait (the pause of the poll loop) takes one tick.
struct Release {
    ticks: sr_rt::Mutex<mpsc::Receiver<()>>,
    limit_ends: bool,
}

impl Waiter for Release {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if delay == CHECK_RETRY_EVERY {
                yield_now().await;
            } else if delay == START_LIMIT {
                if self.limit_ends {
                    yield_now().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } else {
                let _ = self.ticks.lock().await.recv().await;
            }
        })
    }
}

/// The relay as `app::run_with` wires it: the loader and the poll loop with a start gate over the real status and
/// registry. The test drives time through the store and the ticks only.
struct Wired {
    up: watch::Sender<bool>,
    tick: mpsc::Sender<()>,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<(), StartFailed>>,
}

fn wire(handle: &Handle, loader: Loader, status: &Arc<Status>, never: bool) -> Wired {
    let (up, up_rx) = watch::channel(false);
    let (tick, ticks) = mpsc::channel(4);
    let (stop, stopped) = watch::channel(false);
    status.waiting_for_connections(true);
    let awaited: Arc<dyn Awaited> = Arc::new(Switch { up: up_rx });
    let gate = StartGate {
        waits: vec![("store".to_owned(), awaited)],
        limit: START_LIMIT,
        status: Arc::clone(status),
        tally: Arc::new(Tally::new(1)),
    };
    let waiter: Arc<dyn Waiter> = Arc::new(Release {
        ticks: sr_rt::Mutex::new(ticks),
        limit_ends: never,
    });
    let polling = Polling {
        loader,
        settings: PollSettings::default(),
        waiter,
        spread: Spread::new(7),
        stop: stopped,
        timer: Arc::new(ManualTimer::new()),
    };
    let task = handle.spawn(run_after_connections_refreshable(gate, polling, None));
    Wired {
        up,
        tick,
        stop,
        task,
    }
}

impl Wired {
    /// The store comes up and the wait of the probes is cleared (a yield, never a sleep).
    async fn bring_up(&self, status: &Status) {
        self.up.send(true).unwrap();
        let began = Instant::now();
        while status.is_waiting() {
            assert!(began.elapsed() < BOUND, "the store is still awaited");
            yield_now().await;
        }
    }

    async fn end(self) {
        self.stop.send(true).unwrap();
        assert_eq!(self.task.await.unwrap(), Ok(()));
    }
}

fn probe(served: &Served, path: &str) -> (u16, String) {
    let request = format!("GET {path} HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n\r\n");
    let (code, body) = answer(&served.address, &request);
    let word = body
        .get("reason")
        .and_then(Value::as_str)
        .or_else(|| body.get("state").and_then(Value::as_str))
        .unwrap_or_default()
        .to_owned();
    (code, word)
}

async fn passes(status: &Status, at_least: u64) {
    status
        .subscribe()
        .wait_for(|n| *n >= at_least)
        .await
        .unwrap();
}

fn small_bucket() -> Arc<Mem> {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    mem
}

/// The start gate against the first pass (semaphore: `Readiness.Ready` and `firstPullWait`, `TestStartup_GatedConnection`
/// row "before: waiting", `connectcheck.Gate`): the passes run while a `startup: wait` store is down, flags are loaded
/// meanwhile, and `/readyz` says `waiting-for-connections` until the store answers.
#[test]
fn a_wait_store_that_is_down_holds_readiness_while_the_flags_are_already_loaded() {
    run(|handle| async move {
        let rig = rig_over(&handle, &small_bucket());
        let (registry, status) = (rig.registry, rig.status);
        let wired = wire(&handle, rig.loader, &status, false);
        let served = Served::start(&handle, &registry, &status);
        passes(&status, 1).await;
        assert_eq!(
            registry.load().resolve(KEY).map(|s| s.flags.len()),
            Some(1),
            "the flags are loaded while the store is down"
        );
        for path in ["/readyz", "/livez", "/startupz"] {
            assert_eq!(
                probe(&served, path),
                (503, "waiting-for-connections".to_owned()),
                "{path}"
            );
        }
        wired.bring_up(&status).await;
        assert_eq!(probe(&served, "/readyz"), (200, "serving".to_owned()));
        assert_eq!(probe(&served, "/livez").0, 200);
        assert_eq!(probe(&served, "/startupz").0, 200);
        wired.end().await;
        served.end().await;
    });
}

/// A source that cannot be read while the store is down: the reason of the flag source wins (`Readiness.Ready`: the
/// wait is named only once the first pull is complete), and a failed first pass is retried by the poll loop, so the relay
/// is ready after a later pass that reads (no ordering is needed).
#[test]
fn a_failed_first_pass_is_retried_and_readiness_needs_both() {
    run(|handle| async move {
        let mem = small_bucket();
        *mem.fail_prefix.lock().unwrap() = Some("sets/".to_owned());
        let rig = rig_over(&handle, &mem);
        let (registry, status) = (rig.registry, rig.status);
        let wired = wire(&handle, rig.loader, &status, false);
        let served = Served::start(&handle, &registry, &status);
        passes(&status, 1).await;
        assert_eq!(
            probe(&served, "/readyz"),
            (503, "flag-source-unread".to_owned()),
            "unread wins over the wait"
        );
        assert_eq!(probe(&served, "/startupz").1, "waiting-for-connections");
        wired.bring_up(&status).await;
        assert_eq!(
            probe(&served, "/readyz"),
            (503, "flag-source-unread".to_owned()),
            "the store is up, the source still is not read"
        );
        *mem.fail_prefix.lock().unwrap() = None;
        wired.tick.send(()).await.unwrap();
        passes(&status, 2).await;
        assert_eq!(probe(&served, "/readyz"), (200, "serving".to_owned()));
        assert_eq!(registry.load().resolve(KEY).map(|s| s.flags.len()), Some(1));
        wired.end().await;
        served.end().await;
    });
}

/// A store that never answers fails the start with its name (`connectcheck.Gate.Record`), the poll task ends, and a
/// stop ends the wait at once (it is not left running until the limit).
#[test]
fn a_store_that_never_answers_fails_the_start_and_a_stop_ends_the_wait() {
    run(|handle| async move {
        let mem = small_bucket();
        let rig = rig_over(&handle, &mem);
        let status = rig.status;
        let wired = wire(&handle, rig.loader, &status, true);
        assert_eq!(wired.task.await.unwrap(), Err(store_failed("store")));
        assert!(!matches!(status.readiness(), Readiness::Ready(_)));
        // a store that is still awaited when the stop comes: the task ends at once with no error
        let rig = rig_over(&handle, &mem);
        let wired = wire(&handle, rig.loader, &rig.status, false);
        passes(&rig.status, 1).await;
        wired.end().await;
    });
}

/// A store that does not answer fails the start only while no signal has arrived: after SIGTERM the connection timeout
/// does not cut the drain delay short (the gate never resolves, the end stays clean).
#[test]
fn a_store_timeout_after_a_signal_does_not_fail_the_start() {
    struct Row {
        name: &'static str,
        signalled: bool,
        want: Option<String>,
    }
    let rows = [
        Row {
            name: "no signal: the start fails",
            signalled: false,
            want: Some(store_failed("store").text()),
        },
        Row {
            name: "signal first: the drain is kept",
            signalled: true,
            want: None,
        },
    ];
    for row in rows {
        let (failed_tx, failed_rx) = oneshot::channel::<StartFailed>();
        let (signal_tx, signal_rx) = watch::channel(false);
        if row.signalled {
            signal_tx.send(true).unwrap();
        }
        failed_tx.send(store_failed("store")).unwrap();
        // the failure is already sent: one poll resolves the gate when it resolves at all
        let ended = now_or_never(start_failure(Logger::disabled(), failed_rx, signal_rx));
        let got = ended.map(|end| match end {
            Err(RunError::ConnectionFailed(text)) => text,
            other => panic!("{}: {other:?}", row.name),
        });
        assert_eq!(got, row.want, "{}", row.name);
    }
}

/// The watchdog and a store that did not answer end the start in one poll: the log names the store.
#[test]
fn a_failed_store_is_named_when_the_watchdog_is_ready_too() {
    let sink = Capture::default();
    let log = Logger::new(Format::Text, Level::Info, Arc::new(sink.clone()));
    let (failed_tx, failed_rx) = oneshot::channel::<StartFailed>();
    let (_signal_tx, signal_rx) = watch::channel(false);
    failed_tx.send(store_failed("store-one")).unwrap();
    let gate = start_failure(log, failed_rx, signal_rx);
    let watchdog = std::future::ready(Err(RunError::StartTimeout));
    let ended = now_or_never(first_start_end(gate, watchdog)).unwrap();
    assert!(
        matches!(&ended, Err(RunError::ConnectionFailed(text))
            if text.contains("\"store-one\" (valkey at db:6379) did not connect, error=timeout")),
        "{ended:?}"
    );
    assert_eq!(sink.lines_with("store-one"), 1, "{}", sink.text());
}

/// The variant of the gated flag for `user`.
fn variant(served: &Served, user: &str) -> Option<String> {
    let body = format!("{{\"context\":{{\"userId\":\"{user}\"}}}}");
    let request = format!(
        "POST /ofrep/v1/evaluate/flags/gated HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let (_, body) = answer(&served.address, &request);
    body.get("variant")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// A store that a segment needs is down at the first pass, which still loads the flags; the store comes up, the next
/// pass reads the snapshot, and the relay is ready and answers from it.
#[test]
fn a_segment_store_that_was_down_at_the_first_pass_is_read_by_the_next() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENT_SET);
        mem.put("f.yaml", GATED);
        mem.put("segs.yaml", SNAPSHOT);
        let store = Arc::new(MemoryStore::default());
        store.set_down(true);
        let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
        stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(&store));
        let rig = rig_over(&handle, &mem);
        let (registry, status) = (rig.registry, rig.status);
        let loader = rig
            .loader
            .with_segments(super::setup_with(stores, Logger::disabled()));
        let wired = wire(&handle, loader, &status, false);
        let served = Served::start(&handle, &registry, &status);
        passes(&status, 1).await;
        assert_ne!(
            variant(&served, "alice").as_deref(),
            Some("a"),
            "the snapshot is not loaded yet"
        );
        assert_eq!(probe(&served, "/readyz").1, "waiting-for-connections");
        store.set_down(false);
        store.put_set(&default_key("", "snap", Layout::Set), &["alice"]);
        store.put_version("snap-version", "1");
        wired.bring_up(&status).await;
        wired.tick.send(()).await.unwrap();
        passes(&status, 2).await;
        assert_eq!(probe(&served, "/readyz"), (200, "serving".to_owned()));
        assert_eq!(variant(&served, "alice").as_deref(), Some("a"));
        wired.end().await;
        served.end().await;
    });
}
