//! `SEMAPHORE_CONFIG=<bootstrap.yaml> semaffore`: the relay, configured by the file and the variables of semaphore.

use std::io::Write;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use semaffore::app;
use semaffore::environment::{resolve, Environment, Resolved};
use semaffore::host::{Host, Signals};
use sr_log::{Stdout, Value};
use sr_rt::signal::{Signal, Signals as Delivered, Subscription};
use sr_rt::{mpsc, Config, Runtime, ThreadTimer};

/// How long the runtime waits for its threads after the relay stopped: a lane stuck in a blocking call cannot be
/// stopped, and must not hold the process.
const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(5);
/// Threads for file and name lookups; their queue is bounded and a job waits its turn.
const BLOCKING_THREADS: usize = 16;

fn say(text: &str) {
    let _ = writeln!(std::io::stderr(), "semaffore: {text}");
}

/// The worker threads as tokio counts them: `TOKIO_WORKER_THREADS`, else what the system says is available (which
/// follows the CPU affinity and the cgroup quota).
fn workers() -> Result<usize, String> {
    match std::env::var_os("TOKIO_WORKER_THREADS") {
        None => Ok(std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)),
        Some(value) => value
            .to_str()
            .and_then(|text| text.parse().ok())
            .filter(|count| *count > 0)
            .ok_or_else(|| "TOKIO_WORKER_THREADS must be a positive integer".to_owned()),
    }
}

/// Passes the signals on. A stop signal that comes before the relay listens for it ends the process, as the default
/// action of the signal would.
async fn route(
    delivered: Delivered,
    armed: Arc<AtomicBool>,
    hangups: mpsc::Sender<()>,
    stops: mpsc::Sender<()>,
) {
    while let Ok(signal) = delivered.recv().await {
        match signal {
            Signal::Hangup => {
                let _ = hangups.try_send(());
            }
            Signal::Interrupt | Signal::Terminate if armed.load(Ordering::Acquire) => {
                let _ = stops.try_send(());
            }
            Signal::Interrupt => std::process::exit(130),
            Signal::Terminate => std::process::exit(143),
        }
    }
}

fn run(config: &std::path::Path, resolved: &Resolved) -> ExitCode {
    // before any thread: the signals are held for the relay from here on
    let subscription = Subscription::new(&[Signal::Hangup, Signal::Interrupt, Signal::Terminate]);
    let workers = match workers() {
        Ok(workers) => workers,
        Err(why) => {
            say(&format!("no runtime: {why}"));
            return ExitCode::FAILURE;
        }
    };
    let built = Runtime::with_config(Config::new(workers).blocking_threads(BLOCKING_THREADS))
        .and_then(|runtime| ThreadTimer::new().map(|timer| (runtime, timer)));
    let (mut runtime, timer) = match built {
        Ok(built) => built,
        Err(err) => {
            say(&format!("no runtime: {err}"));
            return ExitCode::FAILURE;
        }
    };
    let (signals, hangups, stops) = Signals::channel();
    let delivered = subscription.and_then(|held| Delivered::new(&runtime.handle(), held));
    let (router, signals) = match delivered {
        Ok(delivered) => {
            let armed = Arc::clone(&signals.armed);
            let router = runtime.spawn(route(delivered, armed, hangups, stops));
            (Some(router), Some(signals))
        }
        Err(_) => (None, None),
    };
    let log = Arc::new(OnceLock::new());
    let host = Host {
        handle: runtime.handle(),
        timer: Arc::new(timer),
        sink: Arc::new(Stdout),
        log: Arc::clone(&log),
        aws: Arc::new(sr_awscreds::ProcessEnv),
        signals,
    };
    let result = runtime.block_on(app::run_with(
        host,
        config,
        &resolved.overrides,
        &resolved.telemetry,
        Arc::new(|name: &str| std::env::var(name).ok()),
    ));
    let code = match &result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            if let Some(log) = log.get() {
                log.at("semaffore")
                    .error("the relay stopped", &[("error", Value::display(err))]);
            }
            // logging is not set up when the bootstrap file is refused, so the reason goes to stderr as well
            say(&err.report());
            ExitCode::FAILURE
        }
    };
    drop(router);
    if matches!(result, Err(app::RunError::HardStop)) {
        // a second signal asked for the end at once: no wait for a thread stuck in a blocking call
        runtime.shutdown(Duration::ZERO);
        std::mem::forget(runtime);
    } else if !runtime.shutdown(RUNTIME_SHUTDOWN).is_clean() {
        // dropping it would wait for the stuck thread for ever
        std::mem::forget(runtime);
    }
    code
}

fn main() -> ExitCode {
    // the one argument: the release checks run `--version`
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => {}
        [only] if only == "--version" => {
            let _ = writeln!(std::io::stdout(), "semaffore {}", sr_http::server::VERSION);
            return ExitCode::SUCCESS;
        }
        _ => {
            say("no arguments are taken, the relay is configured by the bootstrap file and SEMAPHORE_* variables");
            return ExitCode::from(2);
        }
    }
    // the one place that reads the environment; the rest of the relay is handed the values
    // a value that is not UTF-8 is not dropped as unset: it reaches its check (which refuses it, naming the variable)
    let resolved = resolve(&Environment::read(|name| {
        std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
    }));
    let Some(config) = resolved.config.clone() else {
        say("no bootstrap file given: set SEMAPHORE_CONFIG");
        return ExitCode::FAILURE;
    };
    run(&config, &resolved)
}
