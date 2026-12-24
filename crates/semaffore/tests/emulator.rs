//! Rows against the gopherstack AWS emulator (the one semaphore's own S3 tests use). They need
//! `SEMAFFORE_S3_EMULATOR=127.0.0.1:<port>`; without it each row says so and does nothing. Each row writes a bucket of
//! its own. The original's `the_s3_source_passes_the_source_rows` is in the S3 crate's `tests/emulator.rs`.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic
)]

#[path = "common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/s3_admin.rs"]
mod s3_admin;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_awscreds::{Context, RuntimeFiles, SystemClock};
use sr_config::{Bootstrap, Connection, Flag, S3Connection};
use sr_core::loader::{Loader, LoaderConfig, PassReport, SetSource};
use sr_core::ratelimit::{Elapsed, Limit, Limited};
use sr_core::source::{Source, SourceError};
use sr_core::state::{Readiness, Registry, Status};
use sr_eval::Clock;
use sr_http::server::{router, AppState};
use sr_httpclient::HttpClient;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::Handle;
use sr_s3::{client_config, S3Source, S3Stats};
use sr_time::Timestamp;
use sr_tls::RustlsClient;

use common::{free_port, run, wiring, NoAws, TempDir};
use rig::{decode, Served};
use s3_admin::{denying_proxy, emulator, flaky_proxy, secret, Admin};

/// `tenant-key-word`.
const TENANT_KEY: &str = "dGVuYW50LWtleS13b3Jk";

fn tenant(i: usize) -> String {
    format!("{}-{i}", decode(TENANT_KEY))
}

fn set_file(name: &str, key: &str, flag_file: &str) -> Vec<u8> {
    format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: {flag_file}\n").into_bytes()
}

fn flags(value: i64) -> Vec<u8> {
    flag_named("f", value)
}

fn flag_named(name: &str, value: i64) -> Vec<u8> {
    format!(
        "{name}:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
    .into_bytes()
}

/// What a relay over the bucket is built from.
struct Setup<'a> {
    endpoint: &'a str,
    bucket: &'a str,
    extra: &'a str,
    sources: &'a str,
    secret: &'a str,
}

fn setup<'a>(admin: &'a Admin, endpoint: &'a str, secret: &'a str) -> Setup<'a> {
    Setup {
        endpoint,
        bucket: &admin.bucket,
        extra: "",
        sources: "{connection: s3, prefix: sets/}",
        secret,
    }
}

/// The bootstrap file of a relay over the bucket and the file that holds its secret.
fn bootstrap(setup: &Setup<'_>, dir: &TempDir) -> Bootstrap {
    let Setup {
        endpoint,
        bucket,
        extra,
        sources,
        secret,
    } = setup;
    let file = dir.path().join("credential");
    std::fs::write(&file, secret).unwrap();
    let file = file.display();
    let port = free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  s3: {{type: s3, region: us-east-1, endpoint: \"{endpoint}\", pathStyle: true, bucket: {bucket}, credentials: {{type: static, accessKeyId: {{fromFile: {file}}}, secretAccessKey: {{fromFile: {file}}}}}{extra}}}\nflagSets:\n  jitter: 0\n  sources: [{sources}]\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
    );
    Bootstrap::from_yaml(&yaml).unwrap()
}

fn s3_of(bootstrap: &Bootstrap) -> &S3Connection {
    let Some(Connection::S3(conn)) = bootstrap.connections.get("s3") else {
        panic!("no S3 connection");
    };
    conn
}

/// The source of the connection, as the relay wires one.
async fn source_of(handle: &Handle, bootstrap: &Bootstrap, log: &Logger) -> S3Source {
    let conn = s3_of(bootstrap);
    let timer = wiring(handle).timer;
    let http: HttpClient<RustlsClient> = HttpClient::new(
        handle.clone(),
        Arc::clone(&timer),
        None,
        client_config(conn),
    );
    let context = Context {
        env: Arc::new(NoAws),
        files: Arc::new(RuntimeFiles(handle.clone())),
        http: Arc::new(http),
        timer,
        clock: Arc::new(SystemClock),
        jitter: Arc::new(|| 0.0),
        region: String::new(),
    };
    let var = |_: &str| None;
    S3Source::connect("s3", conn, &var, handle, context)
        .await
        .unwrap()
        .with_log(log)
}

async fn source_for(handle: &Handle, admin: &Admin) -> S3Source {
    let dir = TempDir::new();
    let secret = secret();
    let bootstrap = bootstrap(&setup(admin, &admin.endpoint(), &secret), &dir);
    source_of(handle, &bootstrap, &Logger::disabled()).await
}

struct Rig {
    loader: Loader,
    registry: Arc<Registry>,
    status: Arc<Status>,
    stats: Arc<S3Stats>,
    log: Capture,
}

async fn rig_of(handle: &Handle, setup: Setup<'_>) -> Rig {
    let dir = TempDir::new();
    let bootstrap = bootstrap(&setup, &dir);
    let log = Capture::default();
    let logger = Logger::new(Format::Text, Level::Info, Arc::new(log.clone()));
    let mut wiring = wiring(handle);
    wiring.log = logger.clone();
    let var = |_: &str| None;
    let parts = semaffore::wire::from_bootstrap(&wiring, &bootstrap, &var, None)
        .await
        .unwrap();
    let source = source_of(handle, &bootstrap, &logger)
        .await
        .with_page_size(2);
    let stats = source.stats();
    let source: Arc<dyn Source> = Arc::new(source);
    let registry = Arc::new(Registry::new().with_logger(logger));
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        handle,
        parts.loader,
        BTreeMap::from([("s3".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    Rig {
        loader,
        registry,
        status,
        stats,
        log,
    }
}

async fn rig_at(handle: &Handle, admin: &Admin, endpoint: &str) -> Rig {
    let secret = secret();
    rig_of(handle, setup(admin, endpoint, &secret)).await
}

async fn rig(handle: &Handle, admin: &Admin) -> Rig {
    rig_at(handle, admin, &admin.endpoint()).await
}

fn seeded(address: &str, tag: &str, sets: usize) -> Admin {
    let admin = Admin::new(address, tag);
    for i in 0..sets {
        let flag_file = format!("flags/f{i}.yaml");
        admin.put(
            &format!("sets/s{i}.yaml"),
            &set_file(&format!("s{i}"), &tenant(i), &flag_file),
        );
        admin.put(&flag_file, &flags(i64::try_from(i).unwrap()));
    }
    admin
}

fn served_flags(rig: &Rig, i: usize) -> Option<BTreeMap<String, Flag>> {
    rig.registry.load().resolve(&tenant(i)).map(|set| {
        set.flags
            .iter()
            .map(|(key, flag)| (key.clone(), Flag::clone(flag)))
            .collect()
    })
}

/// The variation `a` of the flag `f`, the value that [`flags`] writes.
fn variation_a(flags: &BTreeMap<String, Flag>) -> Option<i64> {
    flags.get("f")?.variations()?.get("a")?.as_i64()
}

fn served(rig: &Rig, i: usize) -> Option<String> {
    rig.registry
        .load()
        .resolve(&tenant(i))
        .map(|set| set.version.clone())
}

fn names(rig: &Rig, i: usize) -> Vec<String> {
    served_flags(rig, i).map_or_else(Vec::new, |f| f.keys().cloned().collect())
}

fn counts(report: &PassReport) -> (usize, usize, usize) {
    (report.sets, report.flags, report.failures)
}

/// Run one row against the emulator, when there is one.
fn row<F: std::future::Future<Output = ()>>(body: impl FnOnce(Handle, String) -> F) {
    let Some(address) = emulator() else { return };
    run(|handle| body(handle, address));
}

#[test]
fn first_load_unchanged_poll_and_one_changed_file() {
    row(|handle, address| async move {
        let admin = seeded(&address, "poll", 5);
        let mut rig = rig(&handle, &admin).await;
        assert_eq!(counts(&rig.loader.pass().await), (5, 5, 0));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        // 5 set files + 5 flag files read once; paginated listings (page of 2)
        assert_eq!(rig.stats.gets(), 10);
        assert!(rig.stats.lists() >= 3, "pagination: {}", rig.stats.lists());
        let before: Vec<_> = (0..5).map(|i| served(&rig, i).unwrap()).collect();
        let gets = rig.stats.gets();
        let parsed = rig.loader.stats().queries_parsed;
        rig.loader.pass().await;
        assert_eq!(
            rig.stats.gets(),
            gets,
            "an unchanged poll downloads nothing"
        );
        assert_eq!(
            rig.loader.stats().queries_parsed,
            parsed,
            "an unchanged poll parses nothing"
        );
        admin.put("flags/f3.yaml", &flags(99));
        rig.loader.pass().await;
        assert_eq!(
            rig.stats.gets(),
            gets + 1,
            "only the changed object is read"
        );
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        let after: Vec<_> = (0..5).map(|i| served(&rig, i).unwrap()).collect();
        for i in 0..5 {
            assert_eq!(before[i] != after[i], i == 3, "set {i}");
        }
    });
}

#[test]
fn a_deleted_set_file_withdraws_the_set_and_a_new_one_appears() {
    row(|handle, address| async move {
        let admin = seeded(&address, "gone", 2);
        let mut rig = rig(&handle, &admin).await;
        rig.loader.pass().await;
        assert!(served(&rig, 1).is_some());
        admin.delete("sets/s1.yaml");
        rig.loader.pass().await;
        assert!(served(&rig, 1).is_none(), "withdrawn: its key is unknown");
        assert!(served(&rig, 0).is_some());
        admin.put("flags/f9.yaml", &flags(9));
        admin.put("sets/s9.yaml", &set_file("s9", &tenant(9), "flags/f9.yaml"));
        rig.loader.pass().await;
        assert!(served(&rig, 9).is_some());
    });
}

#[test]
fn broken_yaml_keeps_the_last_good_state() {
    row(|handle, address| async move {
        let admin = seeded(&address, "broken", 1);
        let mut rig = rig(&handle, &admin).await;
        rig.loader.pass().await;
        let good = served_flags(&rig, 0).unwrap();
        admin.put("flags/f0.yaml", b"f: [not a flag");
        rig.loader.pass().await;
        assert_eq!(
            served_flags(&rig, 0),
            Some(good.clone()),
            "last good flags are served"
        );
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        // the file is repaired: the new content is served again
        admin.put("flags/f0.yaml", &flags(7));
        rig.loader.pass().await;
        assert_eq!(variation_a(&served_flags(&rig, 0).unwrap()), Some(7));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

/// A zero-byte object is "the object is empty" (`polling/load.go`): the last good content is served, no failure counts.
#[test]
fn a_zero_byte_object_keeps_the_last_good_state() {
    row(|handle, address| async move {
        let admin = seeded(&address, "empty", 1);
        let mut rig = rig(&handle, &admin).await;
        rig.loader.pass().await;
        let good = served_flags(&rig, 0).unwrap();
        admin.put("flags/f0.yaml", b"");
        assert_eq!(rig.loader.pass().await.failures, 0);
        assert_eq!(served_flags(&rig, 0), Some(good.clone()));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        admin.put("flags/f0.yaml", &flags(7));
        rig.loader.pass().await;
        assert_eq!(variation_a(&served_flags(&rig, 0).unwrap()), Some(7));
    });
}

#[test]
fn an_oversized_object_is_refused_and_the_last_good_state_kept() {
    row(|handle, address| async move {
        let admin = seeded(&address, "big", 1);
        let mut rig = rig(&handle, &admin).await;
        rig.loader.pass().await;
        let good = served_flags(&rig, 0).unwrap();
        let mut big = flags(1);
        big.extend(std::iter::repeat_n(b'#', 17 * 1024 * 1024));
        admin.put("flags/f0.yaml", &big);
        let gets = rig.stats.gets();
        assert_eq!(rig.loader.pass().await.failures, 1);
        assert_eq!(
            rig.stats.gets(),
            gets,
            "the listing says the object is over the limit: it is never requested"
        );
        assert_eq!(served_flags(&rig, 0), Some(good));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

#[test]
fn an_unreachable_endpoint_is_not_ready_until_it_answers() {
    row(|handle, address| async move {
        // the bucket is made on the emulator; the first pass goes to a port nobody listens on
        let admin = Admin::new(&address, "late");
        let mut dead = rig_at(&handle, &admin, "http://127.0.0.1:9").await;
        dead.loader.pass().await;
        assert_eq!(
            dead.status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
        let mut live = rig(&handle, &admin).await;
        live.loader.pass().await;
        assert_eq!(live.status.readiness(), Readiness::Ready("empty"));
    });
}

/// The clock of the fixtures of semaphore.
struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        "2025-06-15T12:00:00Z".parse().unwrap()
    }
}

/// One evaluation request with `key`: the status, the head and the JSON body.
fn post(served: &Served, path: &str, key: &str) -> (u16, String, sr_json::Value) {
    let headers = format!("X-API-Key: {key}\r\nContent-Type: application/json\r\n");
    let answer = served.send(
        "POST",
        path,
        &headers,
        r#"{"context":{"targetingKey":"user-1"}}"#,
    );
    let body = sr_json::parse(answer.body.as_bytes()).unwrap();
    (answer.status, answer.head, body)
}

fn number(body: &sr_json::Value, name: &str) -> Option<i64> {
    body.get(name).map(sr_json::to_string)?.parse().ok()
}

fn etag(head: &str) -> String {
    head.lines()
        .find(|line| line.to_ascii_lowercase().starts_with("etag:"))
        .map(str::to_owned)
        .unwrap()
}

#[test]
fn end_to_end_ofrep_answers_from_the_bucket_and_follows_a_change() {
    row(|handle, address| async move {
        let admin = Admin::new(&address, "e2e");
        admin.put("sets/s0.yaml", &set_file("s0", &tenant(0), "flags/f0.yaml"));
        admin.put("flags/f0.yaml", &flags(5));
        // a second keyed set stays, so authentication stays on when the first one goes
        admin.put("sets/s1.yaml", &set_file("s1", &tenant(1), "flags/f0.yaml"));
        let dir = TempDir::new();
        let secret = secret();
        let bootstrap = bootstrap(&setup(&admin, &admin.endpoint(), &secret), &dir);
        let var = |_: &str| None;
        let parts = semaffore::wire::from_bootstrap(&wiring(&handle), &bootstrap, &var, None)
            .await
            .unwrap();
        let registry = Arc::new(Registry::new());
        let status = Arc::new(Status::new());
        let mut loader = Loader::new(
            &handle,
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        );
        let state = AppState {
            registry,
            status,
            clock: Arc::new(FixedClock),
            settings: Arc::new(parts.settings),
        };
        let served = Served::start(&handle, Arc::new(router(state)));
        loader.pass().await;
        let key = tenant(0);
        let (code, _, body) = post(&served, "/ofrep/v1/evaluate/flags/f", &key);
        assert_eq!(code, 200);
        assert_eq!(number(&body, "value"), Some(5));
        let (code, head, _) = post(&served, "/ofrep/v1/evaluate/flags", &key);
        assert_eq!(code, 200);
        let first_tag = etag(&head);

        admin.put("flags/f0.yaml", &flags(6));
        loader.pass().await;
        let (_, _, body) = post(&served, "/ofrep/v1/evaluate/flags/f", &key);
        assert_eq!(
            number(&body, "value"),
            Some(6),
            "the answer follows the object"
        );
        let (_, head, _) = post(&served, "/ofrep/v1/evaluate/flags", &key);
        assert_ne!(etag(&head), first_tag);

        admin.delete("sets/s0.yaml");
        loader.pass().await;
        let (code, _, body) = post(&served, "/ofrep/v1/evaluate/flags/f", &key);
        assert_eq!(code, 401, "the key of a deleted set file is refused");
        assert_eq!(
            body.get("message").and_then(sr_json::Value::as_str),
            Some("Unauthorized")
        );
        served.stop().await;
    });
}

/// A clock that only moves when the test says so.
#[derive(Clone, Default)]
struct Stepped(Arc<Mutex<Duration>>);

impl Stepped {
    fn set(&self, at: Duration) {
        *self.0.lock().unwrap() = at;
    }
}

impl Elapsed for Stepped {
    fn elapsed(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

#[test]
fn the_request_limit_allows_its_rate_under_an_injected_clock() {
    row(|handle, address| async move {
        let admin = seeded(&address, "limit", 1);
        let source = source_for(&handle, &admin).await;
        let stats = source.stats();
        let now = Stepped::default();
        let limited = Limited::new(source, 3, now.clone());
        // 8 polls at one instant: the burst of one second's worth (3) goes out, the rest is refused
        for _ in 0..8 {
            let _ = limited.list("sets/").await;
        }
        assert_eq!(stats.requests(), 3);
        assert_eq!(limited.refused(), 5);
        // half a second later: 1.5 tokens, one more request
        now.set(Duration::from_millis(500));
        for _ in 0..4 {
            let _ = limited.list("sets/").await;
        }
        assert_eq!(stats.requests(), 4);
        // two seconds later the bucket is full again, never above the burst
        now.set(Duration::from_secs(3));
        for _ in 0..8 {
            let _ = limited.list("sets/").await;
        }
        assert_eq!(stats.requests(), 7);
    });
}

/// A transient failure through the proxy, with what `extra` adds to the connection.
async fn retried(handle: &Handle, address: &str, tag: &str, extra: &str) {
    let admin = seeded(address, tag, 2);
    let failed = Arc::new(AtomicBool::new(false));
    let proxy = flaky_proxy(address, Arc::clone(&failed));
    let url = proxy.url();
    let secret = secret();
    let mut flaky = rig_of(
        handle,
        Setup {
            extra,
            ..setup(&admin, &url, &secret)
        },
    )
    .await;
    let report = flaky.loader.pass().await;
    assert!(
        failed.load(Ordering::Acquire),
        "the proxy failed one request"
    );
    assert_eq!(counts(&report), (2, 2, 0));
    assert_eq!(flaky.stats.retries(), 1, "one retry counted");
}

#[test]
fn a_transient_failure_is_retried_once_and_the_pass_succeeds() {
    row(|handle, address| async move {
        retried(&handle, &address, "retry", "").await;
    });
}

/// `client.retryMode: adaptive` builds a working client that retries (Go: `TestFactory_Set_ClientSectionRefused`
/// holds the refusal of an unknown value; the config tests hold ours).
#[test]
fn adaptive_retry_mode_retries_a_transient_failure() {
    row(|handle, address| async move {
        retried(
            &handle,
            &address,
            "adaptive",
            ", client: {retryMode: adaptive}",
        )
        .await;
    });
}

/// A listing of five set files in pages of two takes three requests of the limit (one per page), and a listing that
/// the limit stops resumes after its last good page (Go: `TestSource_Poll_RateLimitResumesFromTheLastPage`).
#[test]
fn the_request_limit_counts_pages_and_a_stopped_listing_resumes() {
    row(|handle, address| async move {
        let admin = seeded(&address, "pages", 5);
        let now = Stepped::default();
        let limit = Arc::new(Limit::new(2, Arc::new(now.clone())));
        let source = source_for(&handle, &admin)
            .await
            .with_page_size(2)
            .with_limit(Arc::clone(&limit));
        let stats = source.stats();
        // the limit allows two requests: two pages are listed, the third is refused
        let first = source.list("sets/").await;
        assert!(matches!(&first, Err(SourceError::Throttled)), "{first:?}");
        assert_eq!((stats.lists(), limit.refused()), (2, 1));
        // a second later: one page is left, not three
        now.set(Duration::from_secs(1));
        let all = source.list("sets/").await.unwrap();
        assert_eq!(all.len(), 5, "the pages of both listings, once each");
        assert_eq!(stats.lists(), 3, "resumed after the last good page");
        // reads share the limit: one token is left, then the bucket is empty
        assert!(source.read("sets/s0.yaml").await.is_ok());
        let refused = source.read("sets/s1.yaml").await;
        assert!(
            matches!(&refused, Err(SourceError::Throttled)),
            "{refused:?}"
        );
        assert_eq!(limit.refused(), 2);
    });
}

/// Credentials denied from the start, then accepted (Go: the first pass fails and the relay is not ready, the next
/// good pass makes it ready and serves the flags; nothing stops the loop).
#[test]
fn denied_credentials_are_not_ready_until_they_are_accepted() {
    row(|handle, address| async move {
        let admin = seeded(&address, "denied", 2);
        let deny = Arc::new(AtomicBool::new(true));
        let proxy = denying_proxy(&address, Arc::clone(&deny));
        let mut denied = rig_at(&handle, &admin, &proxy.url()).await;
        for _ in 0..3 {
            let report = denied.loader.pass().await;
            assert_eq!((report.sets, report.flags), (0, 0));
            assert!(report.failures >= 1, "the denied listing is a failure");
            assert_eq!(
                denied.status.readiness(),
                Readiness::NotReady("flag-source-unread")
            );
            assert!(served(&denied, 0).is_none());
        }
        deny.store(false, Ordering::Release);
        let report = denied.loader.pass().await;
        assert_eq!(counts(&report), (2, 2, 0));
        assert_eq!(denied.status.readiness(), Readiness::Ready("serving"));
        assert!(served(&denied, 1).is_some());
    });
}

/// A denied pass (Go: the class of the failure is logged, the relay stays not ready, the login is never printed):
/// the key id and the secret, whole or in part, are in no log line and in no error text. Credentials are built at run
/// time from base64, the emulator does not check them (it cannot deny; the proxy does). At the default level (info).
#[test]
fn a_denied_pass_logs_no_credential_material() {
    row(|handle, address| async move {
        let secret = decode("QUtJQURFTklFRDEyMzQ1Ng==");
        let admin = seeded(&address, "denylog", 1);
        let proxy = denying_proxy(&address, Arc::new(AtomicBool::new(true)));
        let mut denied = rig_of(&handle, setup(&admin, &proxy.url(), &secret)).await;
        let report = denied.loader.pass().await;
        assert!(report.failures >= 1, "the denied listing is a failure");
        assert_eq!(
            denied.status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
        let logged = denied.log.text();
        assert!(!logged.is_empty(), "the denial is logged");
        let text = format!("{logged}{report:?}{:?}", denied.status.readiness());
        for part in [
            secret.as_str(),
            secret.get(..8).unwrap(),
            secret.get(8..).unwrap(),
            secret.get(4..12).unwrap(),
        ] {
            assert!(
                !text.contains(part),
                "a credential fragment of {} bytes is in the log",
                part.len()
            );
        }
    });
}

/// Flag files named by one key, by several keys and by a prefix; a deleted file of a prefix leaves the set, a deleted
/// file named by its key keeps its own last good content while the other files serve what they read now
/// (`TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion`, `TestConsumer_Handle_FailedFileOfASet`).
#[test]
fn key_forms_and_a_deleted_flag_file() {
    row(|handle, address| async move {
        let admin = Admin::new(&address, "forms");
        let set = format!(
            "name: s0\napiKeys: [{}]\nflags:\n  - key: one/a.yaml\n  - key: one/b.yaml\n  - prefix: dir/\n",
            tenant(0)
        );
        admin.put("sets/s0.yaml", set.as_bytes());
        admin.put("one/a.yaml", &flag_named("fa", 1));
        admin.put("one/b.yaml", &flag_named("fb", 1));
        admin.put("dir/c.yaml", &flag_named("fc", 1));
        admin.put("dir/d.yaml", &flag_named("fd", 1));
        admin.put("dir/ignored.txt", b"not yaml");
        // the prefix names the set file itself (a key is refused on an S3 connection)
        let secret = secret();
        let endpoint = admin.endpoint();
        let mut rig = rig_of(
            &handle,
            Setup {
                sources: "{connection: s3, prefix: sets/s0.yaml}",
                ..setup(&admin, &endpoint, &secret)
            },
        )
        .await;
        rig.loader.pass().await;
        assert_eq!(names(&rig, 0), ["fa", "fb", "fc", "fd"]);
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        // a file below the prefix goes: its flags go, nothing is wrong
        admin.delete("dir/d.yaml");
        rig.loader.pass().await;
        assert_eq!(names(&rig, 0), ["fa", "fb", "fc"]);
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        // a file named by its key goes: its last good content stays, the changed file below the prefix is served
        admin.delete("one/b.yaml");
        admin.put("dir/c.yaml", &flag_named("fc2", 2));
        rig.loader.pass().await;
        assert_eq!(
            names(&rig, 0),
            ["fa", "fb", "fc2"],
            "old b stays, new c is served"
        );
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        // it comes back: the set is built again from every file
        admin.put("one/b.yaml", &flag_named("fb", 3));
        rig.loader.pass().await;
        assert_eq!(names(&rig, 0), ["fa", "fb", "fc2"]);
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

/// A place whose flag set files the store cannot give is not read yet: not ready with `flag-source-unread`; a bad
/// flag set file among good ones leaves the relay ready (`TestConsumer_Run_UnreadSources`, `TestReadiness`).
#[test]
fn readiness_after_a_first_read_that_failed() {
    row(|handle, address| async move {
        let admin = Admin::new(&address, "first");
        admin.put("sets/only.yaml", b"not: [a set");
        let mut rig = rig(&handle, &admin).await;
        rig.loader.pass().await;
        // the content is bad but it was read: ready and empty, told by the log
        assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
        admin.put("sets/s1.yaml", &set_file("s1", &tenant(1), "flags/f1.yaml"));
        admin.put("flags/f1.yaml", &flags(1));
        rig.loader.pass().await;
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
        assert!(served(&rig, 1).is_some());
    });
}

/// Sixty flag set files of one flag file behind five requests a second: 63 requests, so 13 passes (semaphore measures
/// the same on this emulator), and no pass goes over the limit.
#[test]
fn a_round_under_the_request_limit_ends_in_thirteen_passes() {
    row(|handle, address| async move {
        let admin = seeded(&address, "round", 1);
        admin.put("f.yaml", &flags(1));
        for i in 0..60 {
            // a key of its own: public sets may not share a flag key
            let body = format!("name: r{i:02}\napiKeys: [set-{i:02}]\nflags:\n  - key: f.yaml\n");
            admin.put(&format!("round/r{i:02}.yaml"), body.as_bytes());
        }
        let now = Stepped::default();
        let source = source_for(&handle, &admin)
            .await
            .with_limit(Arc::new(Limit::new(5, Arc::new(now.clone()))));
        let stats = source.stats();
        let shared: Arc<dyn Source> = Arc::new(source);
        let mut loader = Loader::new(
            &handle,
            LoaderConfig {
                unusable: BTreeMap::default(),
                set_sources: vec![SetSource {
                    connection: "s3".to_owned(),
                    prefix: Some("round/".to_owned()),
                    key: None,
                }],
                default_set: None,
            },
            BTreeMap::from([("s3".to_owned(), shared)]),
            Arc::new(Registry::new()),
            Arc::new(Status::new()),
        );
        let mut made = Vec::new();
        loop {
            let before = stats.requests();
            let report = loader.pass().await;
            made.push(stats.requests().saturating_sub(before));
            if report.sets == 60 || made.len() > 20 {
                break;
            }
            let at = now.elapsed();
            now.set(at + Duration::from_secs(1));
        }
        assert_eq!(made, [5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 3]);
    });
}
