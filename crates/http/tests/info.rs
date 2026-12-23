//! `/info` of the ops port against the answers a release build of semaffore gave (`fixtures/wire/info`), and the `/info`
//! rows of its `tls.rs`. Masked, on both sides: the `date` header; `content-length` (timestamps differ in length, so it
//! is checked against the body first); `lastPass`, `lastConfirmed`, `lastSuccessfulReload`, `at`, `ageSeconds` (the
//! times of the run); `notBefore`, `notAfter`, `fingerprintSha256` (the certificate of the run).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use sr_config::ApiKey;
use sr_core::flush::{FlushSettings, Flusher};
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::{PollSettings, Spread, TimerWaiter, Waiter};
use sr_core::ratelimit::{Limit, Monotonic};
use sr_core::report::RequestLimit;
use sr_core::segments::{
    CallBound, Command, ConnStates, DialState, Reply, SegmentSetup, Store, StoreError, Stores,
    SystemTicker,
};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{Registry, Status};
use sr_core::supervisor::{run_lanes, Schedule};
use sr_core::usage::UsageLedger;
use sr_http::otel_info::{OpenTelemetryInfo, SignalInfo};
use sr_http::server::{ops_router, AppState, Settings};
use sr_http::service::{Body, BodyError, Head, Request, Response, Service};
use sr_http::tls::{CertRegistry, CertSource, Identity, Redacted, TlsSettings};
use sr_rt::Handle;
use support::{at, certs, logger, Dir};

/// `wire-parity-key`.
const KEY: &str = "d2lyZS1wYXJpdHkta2V5";
const FLAGS: &str = include_str!("fixtures/wire/flags.yaml");
const RICH_FLAGS: &str = r#"good:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment("vip")', variation: on}
    - {query: 'targetingKey in segment("gone")', variation: on}
    - {query: 'targetingKey in segment("dyn")', variation: on}
    - {query: 'targetingKey in segment("snap")', variation: on}
  defaultRule: {variation: off}
  extraThing: 1
"#;
const SEGMENTS: &str = "apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: vip, members: [u]}
  - {name: dyn, connection: vk, key: dyn-set, mode: snapshot}
  - {name: snap, connection: vk, key: snap-set, mode: snapshot, version: {key: snap-version}}
";
/// The time of the files the answers were recorded from.
const MODIFIED: u64 = 1_700_000_000;

struct Files(BTreeMap<String, String>);

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok(self
                .0
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(body.clone()),
                    size: u64::try_from(body.len()).ok(),
                    modified: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(MODIFIED)),
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.0.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(body.clone()),
                body: body.clone().into_bytes(),
            })
        })
    }
}

/// A Valkey that nobody listens on.
struct Unreachable;

impl Store for Unreachable {
    fn dial_state(&self) -> DialState {
        DialState::Failed
    }

    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn round_trip<'a>(
        &'a self,
        _commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }
}

fn key() -> String {
    String::from_utf8(sr_crypto::base64::Encoding::Standard.decode(KEY).unwrap()).unwrap()
}

fn main_set(extra: &str) -> (String, String) {
    (
        "sets/main.yaml".to_owned(),
        format!(
            "name: main\napiKeys: [{}]\nflags:\n  - {{key: flags/f.yaml}}\n{extra}",
            key()
        ),
    )
}

fn owned(files: &[(&str, &str)]) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(key, body)| ((*key).to_owned(), (*body).to_owned()))
        .collect()
}

async fn loaded(
    handle: &Handle,
    files: BTreeMap<String, String>,
    registry: Registry,
    status: &Arc<Status>,
    segments: bool,
) -> AppState {
    let registry = Arc::new(registry);
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "fs".to_owned(),
            prefix: Some("sets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(Files(files));
    let mut loader = Loader::new(
        handle,
        config,
        BTreeMap::from([("fs".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(status),
    )
    .with_clock(at(1_800_000_000));
    if segments {
        let store: Arc<dyn Store> = Arc::new(Unreachable);
        let timer = Arc::new(sr_rt::ManualTimer::new());
        loader = loader.with_segments(SegmentSetup {
            stores: BTreeMap::from([("vk".to_owned(), store)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: 0,
            states: ConnStates::default(),
            call: CallBound::new(None, Arc::new(TimerWaiter::new(timer))),
        });
    }
    // only the lanes publish what `/info` reads of the loader
    let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter::new(Arc::new(sr_rt::ManualTimer::new())));
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits: (Arc::clone(&waiter), waiter),
        spread: Spread::new(7),
        timer: Arc::new(sr_rt::ManualTimer::new()),
    };
    let mut passes = status.subscribe();
    let (stop, stopped) = sr_rt::watch::channel(false);
    let lanes = handle.spawn(run_lanes(loader, schedule, stopped, None, None));
    assert!(passes.wait_for(|count| *count >= 1).await.is_ok());
    let _ = stop.send(true);
    assert!(lanes.await.is_ok());
    AppState {
        registry,
        status: Arc::clone(status),
        clock: at(1_800_000_005),
        settings: Arc::new(Settings {
            version: "v0.1.0".to_owned(),
            open_telemetry: Some(Arc::new(OpenTelemetryInfo::off(
                "no endpoint or exporter configured",
            ))),
            ..Settings::default()
        }),
    }
}

async fn plain(handle: &Handle) -> AppState {
    let mut files = owned(&[("flags/f.yaml", FLAGS)]);
    files.extend([main_set("")]);
    loaded(
        handle,
        files,
        Registry::new(),
        &Arc::new(Status::new()),
        false,
    )
    .await
}

async fn empty(handle: &Handle) -> AppState {
    loaded(
        handle,
        BTreeMap::new(),
        Registry::new(),
        &Arc::new(Status::new()),
        false,
    )
    .await
}

async fn rich(handle: &Handle) -> AppState {
    let mut files = owned(&[
        ("flags/f.yaml", RICH_FLAGS),
        ("flags/p.yaml", FLAGS),
        ("seg/s.yaml", SEGMENTS),
        (
            "sets/open.yaml",
            "name: open\nflags:\n  - {key: flags/p.yaml}\n",
        ),
        ("sets/broken.yaml", "name: broken\nflags: 7\n"),
    ]);
    files.extend([main_set("segments:\n  - {key: seg/s.yaml}\n")]);
    let status = Arc::new(Status::new());
    let admin = vec![ApiKey::from(key())];
    let registry = Registry::guarded(admin, Arc::clone(&status));
    status.set_request_limits(vec![RequestLimit {
        connection: "fs".to_owned(),
        max_per_second: 1000,
        limit: Arc::new(Limit::new(1000, Arc::new(Monotonic::start()))),
    }]);
    let flusher = Flusher::new(
        "usage",
        Arc::new(UsageLedger::default()),
        Arc::new(support::Sink),
        FlushSettings::default(),
        Arc::new(sr_rt::ManualTimer::new()),
    );
    let store: Arc<dyn Store> = Arc::new(Unreachable);
    status.set_adapters(
        Stores(BTreeMap::from([("vk".to_owned(), store)])),
        Some(Arc::new(flusher)),
    );
    status.cache_in_use();
    loaded(handle, files, registry, &status, true).await
}

async fn tls_otel(handle: &Handle) -> AppState {
    let mut state = plain(handle).await;
    let registry = Arc::new(CertRegistry::default());
    let dir = Dir::new();
    let (cert_file, key_file) = dir.write(&certs());
    for name in ["api", "ops"] {
        let source = CertSource::Files {
            cert_file: cert_file.clone(),
            key_file: key_file.clone(),
        };
        load(handle, name, source, &registry).await;
    }
    let traces = SignalInfo::new("otlp", "http/protobuf", "environment")
        .with_endpoint("127.0.0.1:1")
        .with_sampler((
            "parentbased_traceidratio(0.25)".to_owned(),
            "bootstrap".to_owned(),
            String::new(),
        ));
    let metrics =
        SignalInfo::new("otlp", "http/protobuf", "environment").with_endpoint("127.0.0.1:1");
    let info = OpenTelemetryInfo::on(
        ("relay-under-test".to_owned(), "bootstrap"),
        ["baggage", "traceparent", "tracestate"]
            .map(str::to_owned)
            .to_vec(),
    )
    .with_traces(traces)
    .with_metrics(metrics);
    state.settings = Arc::new(Settings {
        certificates: registry,
        open_telemetry: Some(Arc::new(info)),
        version: "v0.1.0".to_owned(),
        ..Settings::default()
    });
    state
}

async fn load(handle: &Handle, name: &str, source: CertSource, registry: &Arc<CertRegistry>) {
    let settings = TlsSettings {
        name: name.to_owned(),
        source,
        min_tls13: false,
        http2: false,
    };
    let loaded = Identity::load(
        handle,
        settings,
        Arc::clone(registry),
        at(1_700_000_000),
        logger().0,
    )
    .await;
    assert!(loaded.is_ok(), "{name}");
}

struct NoBody;

impl Body for NoBody {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        Box::pin(async { Ok(None) })
    }
}

async fn get(state: &AppState, method: &str) -> Response {
    let ops = ops_router(state.clone());
    let mut body = NoBody;
    let head = Head {
        method: method.to_owned(),
        target: "/info".to_owned(),
        version: sr_http::service::Version::Http11,
        headers: sr_http1::HeaderMap::new(),
        peer: "127.0.0.1:1".parse().unwrap(),
        no_delay: true,
    };
    ops.call(Request {
        head,
        body: &mut body,
    })
    .await
}

/// The answer as the recording has it: the fields of the port without the listener's (`connection`, `date`).
fn written(response: &Response, body: bool) -> String {
    let mut out = format!("HTTP/1.1 {} OK\r\n", response.status);
    for (name, value) in response.headers.iter() {
        let value = String::from_utf8_lossy(value);
        let value = if name == "content-length" {
            assert_eq!(value, response.body.len().to_string());
            "<length>".into()
        } else {
            value
        };
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("\r\n");
    if body {
        out.push_str(&String::from_utf8_lossy(&response.body));
    }
    mask(out)
}

fn mask(mut text: String) -> String {
    for (field, quoted) in [
        ("lastPass", true),
        ("lastConfirmed", true),
        ("lastSuccessfulReload", true),
        ("at", true),
        ("notBefore", true),
        ("notAfter", true),
        ("fingerprintSha256", true),
        ("ageSeconds", false),
    ] {
        let open = format!("\"{field}\":{}", if quoted { "\"" } else { "" });
        let mark = if quoted {
            format!("<{field}>")
        } else {
            "<age>".to_owned()
        };
        let mut from = 0;
        while let Some(found) = text[from..].find(&open) {
            let start = from + found + open.len();
            let length = text[start..]
                .find(|c| {
                    if quoted {
                        c == '"'
                    } else {
                        c == ',' || c == '}'
                    }
                })
                .unwrap();
            text.replace_range(start..start + length, &mark);
            from = start + mark.len();
        }
    }
    text
}

fn recorded(name: &str) -> String {
    let path = format!(
        "{}/tests/fixtures/wire/info/{name}.res",
        env!("CARGO_MANIFEST_DIR")
    );
    String::from_utf8(std::fs::read(path).unwrap())
        .unwrap()
        .replace("connection: close\r\n", "")
        .replace("date: <date>\r\n", "")
}

#[test]
fn info_is_the_bytes_of_semaffore() {
    support::run(|handle| async move {
        let cases = [
            ("plain-get", "GET", plain(&handle).await),
            ("plain-head", "HEAD", plain(&handle).await),
            ("empty-get", "GET", empty(&handle).await),
            ("rich-get", "GET", rich(&handle).await),
            ("tls-otel-get", "GET", tls_otel(&handle).await),
        ];
        let mut failures = Vec::new();
        for (name, method, state) in &cases {
            let response = get(state, method).await;
            let got = written(&response, *method == "GET");
            let want = recorded(name);
            if got != want {
                failures.push(format!(
                    "{name}\n--- semaffore\n{want:?}\n--- port\n{got:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    });
}

#[test]
fn a_listener_is_reported_by_its_source() {
    support::run(|handle| async move {
        let made = certs();
        let dir = Dir::new();
        let (cert_file, key_file) = dir.write(&made);
        let cases = [
            (
                "files",
                CertSource::Files {
                    cert_file,
                    key_file,
                },
                "files",
                false,
            ),
            (
                "secrets",
                CertSource::Pem {
                    cert: made.cert.clone(),
                    key: Redacted::new(made.key.clone()),
                },
                "env",
                false,
            ),
            (
                "generated",
                CertSource::SelfSigned(sr_tls::SelfSignedSpec::new("127.0.0.1", Vec::new(), None)),
                "selfSigned",
                true,
            ),
        ];
        for (name, source, word, pem) in cases {
            let registry = Arc::new(CertRegistry::default());
            load(&handle, "api", source, &registry).await;
            let mut state = plain(&handle).await;
            state.settings = Arc::new(Settings {
                certificates: registry,
                ..Settings::default()
            });
            let response = get(&state, "GET").await;
            let body = String::from_utf8(response.body).unwrap();
            let listeners = &body[body.find("\"listeners\":").expect(name)..];
            assert!(
                listeners.contains(&format!("\"name\":\"api\",\"source\":\"{word}\"")),
                "{name}: {listeners}"
            );
            assert_eq!(
                listeners.contains("\"certificate\":\"-----BEGIN CERTIFICATE-----\\n"),
                pem,
                "{name}"
            );
            assert!(listeners.contains("Z\",\"name\""), "{name}: {listeners}");
            // a relay with no description of OpenTelemetry leaves the field out
            assert!(!body.contains("openTelemetry"), "{name}");
        }
    });
}
