//! `startTimeout` with a flag source that never answers: the start fails at the bound with one error line, as
//! semaphore's does. The line names the bound that was in force, so a configured value that is ignored shows.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::poll_fn;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    free_port, leaving_no_descriptor, no_task_left, NoAws, Relay, TempDir, BOUND as CEILING,
};
use semaffore::app::{run_with, RunError};
use semaffore::host::Host;
use sr_config::Overrides;
use sr_log::Capture;
use sr_rt::{BoxFuture, ManualTimer, Runtime, Timer};

/// The made-up credentials of the S3 connection, base64 as `fromEnvB64` reads them.
const ACCESS_KEY: &str = "dGVzdC1hY2Nlc3M=";
const SECRET_KEY: &str = "dGVzdC1zZWNyZXQ=";
const LINE: &str =
    "flag data: the start timeout is over and a flag source was never read: the relay is not ready";
/// Not the default of one minute, and no round number that another bound of the start has.
const BOUND: Duration = Duration::from_millis(1200);
const CONFIGURED: &str = "1200ms";
const FIELD: &str = r#""startTimeout":"1.2s""#;

/// A bootstrap file whose one flag source is an S3 endpoint that takes the connection and never answers: the listener
/// is bound and never accepted.
struct Silent {
    _endpoint: TcpListener,
    dir: TempDir,
}

impl Silent {
    fn new(api: &str) -> Self {
        let endpoint = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = endpoint.local_addr().unwrap().port();
        let silent = Self {
            _endpoint: endpoint,
            dir: TempDir::new(),
        };
        std::fs::write(
            silent.config(),
            format!(
                "version: 2\nstartTimeout: {CONFIGURED}\nconnections:\n  s: {{type: s3, region: us-east-1, endpoint: \"http://127.0.0.1:{port}\", pathStyle: true, bucket: b, credentials: {{type: static, accessKeyId: {{fromEnvB64: AK}}, secretAccessKey: {{fromEnvB64: SK}}}}}}\nflags: {{sources: [{{connection: s, key: a.yaml}}]}}\nserver:\n  listeners:\n    - {{name: api, address: \"{api}\"}}\n"
            ),
        )
        .unwrap();
        silent
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("bootstrap.yaml")
    }
}

/// The process: exit code, the one line and the value on it.
#[test]
fn a_flag_source_that_never_answers_fails_the_start_at_the_timeout() {
    let silent = Silent::new(&format!("127.0.0.1:{}", free_port()));
    let started = Instant::now();
    let mut relay = Relay::start(
        silent.dir.path(),
        &[],
        &[
            ("SEMAPHORE_CONFIG", silent.config().to_str().unwrap()),
            ("AK", ACCESS_KEY),
            ("SK", SECRET_KEY),
        ],
    );
    let code = relay.code();
    let waited = started.elapsed();
    let text = relay.output();
    assert_eq!(code, Some(1), "{text}");
    assert!(waited >= BOUND, "{waited:?} {text}");
    let lines: Vec<&str> = text.lines().filter(|line| line.contains(LINE)).collect();
    assert_eq!(lines.len(), 1, "{text}");
    assert!(lines.concat().contains(FIELD), "{text}");
}

/// A manual clock that tells once a wait of the configured bound is open.
struct Told {
    timer: Arc<ManualTimer>,
    armed: Sender<()>,
}

impl Timer for Told {
    fn now(&self) -> Instant {
        self.timer.now()
    }

    fn sleep_until(&self, deadline: Instant) -> BoxFuture<()> {
        let ours = deadline.saturating_duration_since(self.timer.now()) == BOUND;
        let mut sleep = self.timer.sleep_until(deadline);
        let armed = ours.then(|| self.armed.clone());
        Box::pin(poll_fn(move |context| {
            let polled = sleep.as_mut().poll(context);
            if let (Some(armed), true) = (&armed, polled.is_pending()) {
                // told again at each later look; the row has stopped listening by then
                armed.send(()).ok();
            }
            polled
        }))
    }
}

/// In process on a manual clock, where the time that passes is the time of the timers: the line of the bound is logged
/// at the configured value, neither before it nor at the default, however slow the machine is.
#[test]
fn the_start_bound_fires_at_the_configured_value_and_not_before() {
    leaving_no_descriptor(the_bound_on_a_manual_clock);
}

fn the_bound_on_a_manual_clock() {
    let silent = Silent::new(&format!("127.0.0.1:{}", free_port()));
    let config = silent.config();
    let lines = Capture::default();
    let timer = Arc::new(ManualTimer::new());
    let (arm, armed) = channel();
    let clock = Told {
        timer: Arc::clone(&timer),
        armed: arm,
    };
    let mut runtime = Runtime::new(2).unwrap();
    let host = Host {
        handle: runtime.handle(),
        timer: Arc::new(clock),
        sink: Arc::new(lines.clone()),
        log: Arc::default(),
        aws: Arc::new(NoAws),
        signals: None,
    };
    let relay = runtime.spawn(async move {
        run_with(
            host,
            &config,
            &Overrides::default(),
            &sr_otel::Variables::default(),
            Arc::new(|name: &str| match name {
                "AK" => Some(ACCESS_KEY.to_owned()),
                "SK" => Some(SECRET_KEY.to_owned()),
                _ => None,
            }),
        )
        .await
    });
    // the watchdog waits for its bound: only then is the bound counted from the time the clock stands at
    armed.recv_timeout(CEILING).unwrap();
    timer.advance(BOUND - Duration::from_millis(1));
    assert_eq!(lines.lines_with(LINE), 0, "{}", lines.text());
    assert!(!relay.is_finished(), "{}", lines.text());
    timer.advance(Duration::from_millis(1));
    let result = runtime.block_on(relay).unwrap();
    assert!(matches!(result, Err(RunError::StartTimeout)), "{result:?}");
    let text = lines.text();
    assert_eq!(lines.lines_with(LINE), 1, "{text}");
    assert!(text.contains(FIELD), "{text}");
    no_task_left(&runtime);
    runtime.shutdown(CEILING);
}
