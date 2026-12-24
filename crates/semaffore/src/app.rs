//! The run of the relay: bootstrap, loader, poll loop, server, shutdown by signal.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crate::describe;
use crate::host::{Host, Signals as Feed};
use crate::reload;
use crate::wire::{check_roots, from_bootstrap, with_cache, Parts, WireError, Wiring};
use sr_config::{Bootstrap, ConfigError, LogFormat, LogLevel, Overrides};
use sr_core::flush::Flusher;
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::{
    run_after_connections_refreshable, run_check_counted, run_holder_traced, run_meta_watch,
    Awaited, Checked, MetaWatch, PollSettings, Polling, Spread, StartFailed, StartGate, Tally,
    TimerWaiter, Waiter, CHECK_BOUND,
};
use sr_core::ratelimit::{Elapsed, Monotonic};
use sr_core::refresh::{BoundedCheck, Places, WAIT};
use sr_core::secret::Lookup;
use sr_core::segments::{SegmentSetup, Stores};
use sr_core::source::Source;
use sr_core::state::{Registry, Status};
use sr_core::trace::{PassTrace, SharedTracer};
use sr_eval::Clock;
use sr_http::listen::{serve, Env, Limits, Server, Stats, TlsListener};
use sr_http::server::{ops_router, router, AppState, Settings, VERSION};
use sr_http::service::Service;
use sr_http::tls::Identity;
use sr_http::traced::Traced;
use sr_log::{Format, Level, Logger, Value};
use sr_otel::{
    shutdown_bounded, Env as OtelEnv, OtelError, OtelTracer, RuntimeMetrics, SdkSettings,
    Settings as OtelSettings, ShutdownOutcome, Variables,
};
use sr_rt::net::{lookup_host, TcpListener};
use sr_rt::{mpsc, oneshot, race2, race3, watch, Handle, JoinHandle, JoinSet, Race2, Race3, Timer};
use sr_time::Timestamp;

const TARGET: &str = "semaffore::app";

/// Why the relay stopped with an error.
#[derive(Debug)]
#[non_exhaustive]
pub enum RunError {
    /// The bootstrap file could not be read.
    Read(io::Error),
    /// The bootstrap file is not valid.
    Config(ConfigError),
    /// The bootstrap file asks for something this relay cannot do.
    Wire(WireError),
    /// A listener could not bind or failed while serving; `role` is `main` or `ops`.
    Listen {
        /// Which listener.
        role: &'static str,
        /// Its address.
        address: String,
        /// The I/O error.
        source: io::Error,
    },
    /// The flag sources were not all read inside `startTimeout`: the start ends with this, as semaphore's does
    /// (`Core.failStart` wraps `ErrStartFailed` around `flagdata.StartError`).
    StartTimeout,
    /// A connection that the start waits for did not connect (`connectcheck.Gate.Record`): the text names the
    /// connection, its kind and endpoint, the class and what to check.
    ConnectionFailed(String),
    /// A second SIGTERM or SIGINT ended the shutdown at once (semaphore `hardStop`): the exit code is 1.
    HardStop,
    /// A background task outlived the shutdown bound and was aborted.
    TasksNotStopped,
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(error) => write!(f, "reading the bootstrap file: {error}"),
            Self::Config(error) => write!(f, "bootstrap file: {error}"),
            Self::Wire(error) => write!(f, "bootstrap file: {error}"),
            Self::Listen {
                role,
                address,
                source,
            } => write!(f, "{role} listener {address}: {source}"),
            Self::StartTimeout => f.write_str(
                "the start failed: the start timeout is over and a flag source was never read",
            ),
            Self::ConnectionFailed(text) => write!(f, "the start failed: {text}"),
            Self::HardStop => f.write_str("shutdown: stopped hard by a second signal"),
            Self::TasksNotStopped => f.write_str(
                "the background tasks of the relay did not stop within the shutdown bound",
            ),
        }
    }
}

impl std::error::Error for RunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read(error) => Some(error),
            Self::Config(error) => Some(error),
            Self::Wire(error) => Some(error),
            Self::Listen { source, .. } => Some(source),
            Self::StartTimeout
            | Self::ConnectionFailed(_)
            | Self::HardStop
            | Self::TasksNotStopped => None,
        }
    }
}

impl From<io::Error> for RunError {
    fn from(error: io::Error) -> Self {
        Self::Read(error)
    }
}

impl From<ConfigError> for RunError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<WireError> for RunError {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

impl RunError {
    /// The text for the operator on stderr. A YAML error is shown by its position only: the parser quotes the offending
    /// value, which could be a secret. Every other error names the key path and holds no value.
    #[must_use]
    pub fn report(&self) -> String {
        match self {
            Self::Config(ConfigError::Yaml(error)) => error.location().map_or_else(
                || "bootstrap file: not valid YAML or does not fit the model".to_owned(),
                |at| {
                    format!(
                        "bootstrap file: yaml: not valid at line {} column {} (the value is not shown)",
                        at.line(),
                        at.column()
                    )
                },
            ),
            Self::Read(_)
            | Self::Config(_)
            | Self::Wire(_)
            | Self::Listen { .. }
            | Self::StartTimeout
            | Self::ConnectionFailed(_)
            | Self::HardStop
            | Self::TasksNotStopped => self.to_string(),
        }
    }
}

/// The wall clock, in UTC.
pub struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_system_time(std::time::SystemTime::now()).unwrap_or(Timestamp::UNIX_EPOCH)
    }
}

/// The text of a file, as `std::fs::read_to_string` reads it.
pub(crate) async fn read_text(handle: &Handle, path: &Path) -> io::Result<String> {
    String::from_utf8(sr_rt::fs::read(handle, path).await?).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "stream did not contain valid UTF-8",
        )
    })
}

/// The logger the bootstrap file asks for. The relay has no third-party logging crates, so the one level applies.
fn logging(host: &Host, bootstrap: &Bootstrap) -> Logger {
    let level = match bootstrap
        .observability
        .logging
        .and_then(|l| l.level)
        .unwrap_or(LogLevel::Info)
    {
        LogLevel::Debug => Level::Debug,
        LogLevel::Info => Level::Info,
        LogLevel::Warn => Level::Warn,
        LogLevel::Error => Level::Error,
    };
    let format = match bootstrap
        .observability
        .logging
        .and_then(|l| l.format)
        .unwrap_or(LogFormat::Json)
    {
        LogFormat::Json => Format::Json,
        LogFormat::Text => Format::Text,
    };
    // a logger is set once
    host.log
        .get_or_init(|| Logger::new(format, level, Arc::clone(&host.sink)))
        .clone()
}

fn waiter_on(timer: &Arc<dyn Timer>) -> Arc<dyn Waiter> {
    Arc::new(TimerWaiter::new(Arc::clone(timer)))
}

/// The gate of the checks that clients ask for, on the real clock and timer; the poll loop runs it and the HTTP
/// surface asks it through [`BoundedCheck`].
fn timed_places(wiring: &Wiring, count: usize, interval: Duration) -> (Places, Arc<dyn Elapsed>) {
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::on(Arc::clone(&wiring.timer)));
    let waiter = waiter_on(&wiring.timer);
    (
        Places::new(&wiring.handle, count, interval, &clock, &waiter),
        clock,
    )
}

/// The registry and the probe facts that the tasks share.
fn shared_state(parts: &Parts, log: &Logger) -> (Arc<Registry>, Arc<Status>) {
    let status = Arc::new(Status::new());
    status.set_request_limits(parts.request_limits.clone());
    status.set_adapters(
        Stores(parts.segment_setup.stores.clone()),
        parts.flusher.clone(),
    );
    let registry =
        Registry::guarded(parts.admin_keys.clone(), Arc::clone(&status)).with_logger(log.clone());
    // `startup: wait`: the probes answer 503 `waiting-for-connections` until every such store answered
    status.waiting_for_connections(!parts.waits.is_empty());
    (Arc::new(registry), status)
}

/// The loader of the flag sources, with the gate of the checks that clients ask for.
fn make_loader(
    wiring: &Wiring,
    (config, sources, segments): (
        LoaderConfig,
        BTreeMap<String, Arc<dyn Source>>,
        SegmentSetup,
    ),
    interval: Duration,
    (registry, status): (&Arc<Registry>, &Arc<Status>),
    (tracer, pass_trace): (Option<&SharedTracer>, &PassTrace),
) -> (
    Loader,
    Arc<Places>,
    Arc<dyn Elapsed>,
    watch::Sender<Vec<SetSource>>,
) {
    let (sender, changes) = watch::channel(config.set_sources.clone());
    let loader = Loader::new(
        &wiring.handle,
        config,
        sources,
        Arc::clone(registry),
        Arc::clone(status),
    )
    .with_clock(Arc::new(WallClock))
    .with_segments(segments)
    .with_reload(changes);
    let (places, clock) = timed_places(wiring, loader.places(), interval);
    let places = Arc::new(places);
    let loader = loader.with_place_map(places.map());
    let loader = match tracer {
        Some(tracer) => loader.with_tracer(pass_trace.follow(Arc::clone(tracer))),
        None => loader,
    };
    (loader, places, clock, sender)
}

/// The loader with what the bootstrap file bounds: flag set files of a place, and span attribute headers of a flag.
fn bounded(loader: Loader, max_objects: Option<usize>, refused_headers: &[String]) -> Loader {
    loader
        .with_max_objects(max_objects)
        .with_refused_span_headers(refused_headers)
}

/// Telemetry, then the parts of the relay: the first dial of a connection starts in the wiring, and its span needs the
/// tracer.
async fn wired(
    wiring: &Wiring,
    bootstrap: &Bootstrap,
    variables: &Variables,
    var: &Lookup,
) -> Result<(Telemetry, Parts), RunError> {
    let telemetry = Telemetry::start(wiring, bootstrap, variables, var).await?;
    match Box::pin(from_bootstrap(
        wiring,
        bootstrap,
        var,
        telemetry.tracer.as_ref(),
    ))
    .await
    {
        Ok(parts) => Ok((telemetry, parts)),
        Err(error) => {
            // what the dials traced is sent
            telemetry.shutdown(&wiring.log, TELEMETRY_BOUND).await;
            Err(error.into())
        }
    }
}

/// Run until SIGTERM or SIGINT.
///
/// The signal context runs the server, and a fresh timeout bounds the shutdown. A second signal during the shutdown
/// stops the relay at once. SIGHUP reads the bootstrap file again.
///
/// # Errors
/// [`RunError`] for a bootstrap file that cannot be used, a listener that fails, a start that times out, or a hard
/// stop.
pub async fn run_with(
    host: Host,
    config: &Path,
    overrides: &Overrides,
    variables: &Variables,
    var: Arc<Lookup>,
) -> Result<(), RunError> {
    // TODO(rattle-route): boxed to get past compiler proof bug, remove
    let run: std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), RunError>> + Send + '_>,
    > = Box::pin(run_with_unboxed(host, config, overrides, variables, var));
    run.await
}

async fn run_with_unboxed(
    mut host: Host,
    config: &Path,
    overrides: &Overrides,
    variables: &Variables,
    var: Arc<Lookup>,
) -> Result<(), RunError> {
    let text = read_text(&host.handle, config).await?;
    let bootstrap = Bootstrap::from_yaml_with(&text, overrides)?;
    let log = logging(&host, &bootstrap);
    let wiring = Wiring {
        handle: host.handle.clone(),
        timer: Arc::clone(&host.timer),
        log: log.clone(),
        aws: Arc::clone(&host.aws),
    };
    // semaphore builds every file store at the start and refuses a root that is not a directory
    check_roots(&wiring.handle, &bootstrap).await?;
    let (telemetry, parts) = wired(&wiring, &bootstrap, variables, var.as_ref()).await?;
    trace_flusher(parts.flusher.as_ref(), &telemetry);
    let ((registry, status), held) = (shared_state(&parts, &log), held_stores(&parts));
    let connections: Vec<String> = parts.segment_setup.stores.keys().cloned().collect();
    let (loader, places, clock, sources) = make_loader(
        &wiring,
        (parts.loader, parts.sources, parts.segment_setup),
        parts.config_sync_interval,
        (&registry, &status),
        (telemetry.tracer.as_ref(), &parts.pass_trace),
    );
    let loader = bounded(loader, parts.max_objects, &parts.refused_span_headers);
    let wanted = Wanted {
        address: &parts.address,
        ops_address: parts.ops_address.as_deref(),
        tls: (parts.main_tls, parts.ops_tls),
        h2c: parts.h2c,
    };
    let listeners = match bind_listeners(&wiring, wanted, parts.shutdown_timeout).await {
        Ok(listeners) => listeners,
        Err(error) => {
            // every exit after the exporters started goes through the bounded shutdown
            telemetry.shutdown(&wiring.log, TELEMETRY_BOUND).await;
            return Err(error);
        }
    };
    let (stop, stopped) = watch::channel(false);
    let traced = (telemetry.tracer.as_ref(), &parts.pass_trace);
    let (watchers, holder) =
        spawn_segment_work(&wiring, (connections, &registry), &stopped, traced);
    // `startup: wait`: the passes run while the wait lasts and `/readyz` needs both; a store that does not answer fails
    // the start
    let (failed_tx, failed_rx) = oneshot::channel::<StartFailed>();
    let (start_gate, tally) = start_gate(
        &log,
        parts.waits,
        parts.checks.len(),
        parts.start_timeout,
        Arc::clone(&status),
    );
    let mut settings = parts.settings;
    settings.open_telemetry = Some(Arc::new(describe::of_bootstrap(&bootstrap, variables)));
    let check = (&places, clock, parts.config_sync_interval);
    let checks_end = own_config_checks(&wiring, &mut settings, check, &telemetry, stop.subscribe());
    let poller = spawn_poller(
        &wiring,
        Pass {
            gate: start_gate,
            loader: with_cache(&wiring, loader, parts.cache_dir),
            poll: parts.poll,
            places,
        },
        stopped,
        failed_tx,
    );
    let mut checkers = spawn_checkers(&wiring, parts.checks, &stop, &tally);
    checkers.push(checks_end);
    // moved, not borrowed: the sink and its store connection end with the flush task, before the telemetry stage
    let flusher = start_flusher(&wiring, parts.flusher, &stop);
    let state = AppState {
        registry,
        status: Arc::clone(&status),
        clock: Arc::new(WallClock),
        settings: Arc::new(settings),
    };
    let (hangups, stops) = match host.signals.take() {
        Some(feed) => {
            feed.arm();
            let Feed { hangups, stops, .. } = feed;
            (Some(hangups), Some(stops))
        }
        None => (None, None),
    };
    let signals = spawn_signal(&wiring, stops, Arc::clone(&status), parts.drain_delay);
    let mut hard_rx = signals.hard.clone();
    let to = (sources, &stop, &signals, &state);
    let reload_task = spawn_reload(&wiring, hangups, (config, overrides, bootstrap, var), to);
    let waiter = TimerWaiter::new(Arc::clone(&wiring.timer));
    let watchdog = start_watchdog(
        log.clone(),
        (Arc::clone(&status), signals.signalled.clone()),
        parts.start_timeout,
        &waiter,
    );
    let gate = start_failure(log.clone(), failed_rx, signals.signalled);
    let outcome = {
        let hard = hard_rx.wait_true();
        let start = first_start_end(gate, watchdog);
        let server = serve_listeners(
            &wiring,
            listeners,
            state,
            signals.drained,
            telemetry.tracer.clone(),
        );
        match race3(hard, start, server).await {
            Race3::First(_) => Err(RunError::HardStop),
            Race3::Second(ended) => ended,
            Race3::Third(result) => result,
        }
    };
    let _ = stop.send(true);
    reload_task.abort();
    let ended = Ended {
        poller,
        holder,
        watchers,
        checkers,
        flusher,
        held,
    };
    finish(
        &wiring,
        outcome,
        Shutdown {
            ended,
            telemetry,
            bound: parts.shutdown_timeout,
            drained_at: Arc::clone(&signals.drained_at),
        },
        hard_rx,
        signals.task,
    )
    .await
}

/// Where the listeners bind and how they speak.
struct Wanted<'a> {
    address: &'a str,
    ops_address: Option<&'a str>,
    tls: (Option<Identity>, Option<Identity>),
    h2c: (bool, bool),
}

/// Bind the listeners.
async fn bind_listeners(
    wiring: &Wiring,
    wanted: Wanted<'_>,
    bound: Duration,
) -> Result<Listeners, RunError> {
    let Wanted {
        address,
        ops_address,
        tls,
        h2c,
    } = wanted;
    let limits = (Limits::api(h2c.0, bound), Limits::ops(h2c.1, bound));
    bind_all(wiring, address, ops_address, tls, limits).await
}

/// The usage flusher starts its spans in the tracer of the relay, when there is one.
fn trace_flusher(flusher: Option<&Arc<Flusher>>, telemetry: &Telemetry) {
    if let (Some(flusher), Some(tracer)) = (flusher, &telemetry.tracer) {
        flusher.set_tracer(Arc::clone(tracer));
    }
}

/// The stores with a start-up check: the shutdown closes the tasks they own.
fn held_stores(parts: &Parts) -> Vec<Arc<dyn Awaited>> {
    parts
        .waits
        .iter()
        .chain(&parts.checks)
        .map(|(_, store)| Arc::clone(store))
        .collect()
}

/// What the end of the run waits for.
struct Shutdown {
    ended: Ended,
    telemetry: Telemetry,
    bound: Duration,
    drained_at: Arc<OnceLock<Instant>>,
}

/// The bound of the last stage, the stop of OpenTelemetry.
///
/// Its own, not taken from the shutdown timeout (semaphore `stopTelemetryBound`), so a collector that does not answer
/// holds the exit for this long at most.
///
/// ```
/// assert_eq!(semaffore::app::TELEMETRY_BOUND, std::time::Duration::from_secs(3));
/// ```
pub const TELEMETRY_BOUND: Duration = Duration::from_secs(3);

/// The end of the run, stage by stage as semaphore `Shutdown`: the servers are down; the usage exporter drains in a
/// window of its own; the other tasks are joined within what the timeout had left when the servers stopped (the window
/// takes none of it); OpenTelemetry stops last.
async fn finish(
    wiring: &Wiring,
    outcome: Result<(), RunError>,
    shutdown: Shutdown,
    hard: watch::Receiver<bool>,
    signal_task: JoinHandle<()>,
) -> Result<(), RunError> {
    let Shutdown {
        ended,
        telemetry,
        bound,
        drained_at,
    } = shutdown;
    // what the servers left of the timeout: the drain delay is not part of it
    let spent = drained_at.get().map_or(Duration::ZERO, |at| {
        wiring.timer.now().saturating_duration_since(*at)
    });
    let remaining = bound.saturating_sub(spent);
    end_run(
        &wiring.log,
        outcome,
        ended.stop(wiring, remaining),
        |bound| telemetry.shutdown(&wiring.log, bound),
        hard,
        signal_task,
    )
    .await
}

/// The stages after the servers: `tasks` stops the exporter and the loops and says whether every loop ended by itself;
/// `telemetry` stops OpenTelemetry within the bound it is given ([`TELEMETRY_BOUND`]).
///
/// The second signal ends either stage at once. Cut in `tasks` it is an error of the shutdown (Go: the core stop
/// returns the cancelled context); cut in the last stage it is not (Go `stopTelemetry` returns nothing).
///
/// # Errors
/// [`RunError::HardStop`] when the second signal came before `tasks` ended, [`RunError::TasksNotStopped`] when a loop
/// outlived its bound, else `outcome`.
pub async fn end_run<T: Future<Output = ()>>(
    log: &Logger,
    outcome: Result<(), RunError>,
    tasks: impl Future<Output = bool>,
    telemetry: impl FnOnce(Duration) -> T,
    mut hard: watch::Receiver<bool>,
    signal_task: JoinHandle<()>,
) -> Result<(), RunError> {
    let log = log.at(TARGET);
    if outcome.is_ok() {
        log.info("shutdown: API server stopped", &[]);
    }
    let Some(joined) = cut_by_hard_stop(tasks, &mut hard).await else {
        signal_task.abort();
        log.error(
            "shutdown: stopped hard by a second signal, what was cut is not waited for",
            &[],
        );
        return Err(RunError::HardStop);
    };
    // the tasks are gone, aborted ones included: the last spans go out on a fresh bound
    log.info("shutdown: OpenTelemetry is stopping, last", &[]);
    let _ = cut_by_hard_stop(telemetry(TELEMETRY_BOUND), &mut hard).await;
    signal_task.abort();
    if !joined && outcome.is_ok() {
        // semaphore `errLoopsNotStopped`: a loop that outlived the bound is an error of the shutdown
        return Err(RunError::TasksNotStopped);
    }
    outcome
}

/// Run `stage` until it ends or the second signal comes; the second signal drops it and returns none. A second signal
/// that is already there wins.
pub async fn cut_by_hard_stop<T>(
    stage: impl Future<Output = T>,
    hard: &mut watch::Receiver<bool>,
) -> Option<T> {
    match race2(hard.wait_true(), stage).await {
        Race2::First(_) => None,
        Race2::Second(done) => Some(done),
    }
}

/// What the signal task tells: the first signal, the end of the drain delay, and the second signal.
struct Signals {
    task: JoinHandle<()>,
    signalled: watch::Receiver<bool>,
    drained: watch::Receiver<bool>,
    hard: watch::Receiver<bool>,
    /// When the drain delay ended: the clock of the shutdown timeout starts there.
    drained_at: Arc<OnceLock<Instant>>,
}

/// The signal task: on SIGTERM or SIGINT the probes turn to shutting down and the listeners keep serving for
/// `drain_delay`. A second signal ends the drain and the shutdown at once (semaphore `hardStop`).
fn spawn_signal(
    wiring: &Wiring,
    stops: Option<mpsc::Receiver<()>>,
    status: Arc<Status>,
    drain_delay: Duration,
) -> Signals {
    let (signalled, signal_rx) = watch::channel(false);
    let (drained, drain_rx) = watch::channel(false);
    let (hard, hard_rx) = watch::channel(false);
    let drained_at = Arc::new(OnceLock::new());
    let stamp = Arc::clone(&drained_at);
    let (log, timer) = (wiring.log.at(TARGET), Arc::clone(&wiring.timer));
    let task = wiring.handle.spawn(async move {
        // no signals, or their source gone: the senders stay, so nothing reads as a stop
        let Some(mut stops) = stops else {
            std::future::pending::<()>().await;
            return;
        };
        if stops.recv().await.is_none() {
            std::future::pending::<()>().await;
        }
        status.shutting_down();
        log.info("shutdown: readiness off, /readyz answers 503", &[]);
        let _ = signalled.send(true);
        if !drain_delay.is_zero() {
            log.info("shutdown: draining, still serving", &[]);
        }
        // keep serving while the load balancer notices `/readyz`
        let delay = sr_rt::sleep(timer.as_ref(), drain_delay);
        if let Race2::First(Some(())) = race2(stops.recv(), delay).await {
            log.warn(
                "shutdown: the drain delay was cut short by a second signal",
                &[],
            );
            let _ = hard.send(true);
        }
        let _ = stamp.set(timer.now());
        let _ = drained.send(true);
        if stops.recv().await.is_none() {
            std::future::pending::<()>().await;
        }
        let _ = hard.send(true);
        // the receivers keep reading the values after the task has said its last word
        std::future::pending::<()>().await;
    });
    Signals {
        task,
        signalled: signal_rx,
        drained: drain_rx,
        hard: hard_rx,
        drained_at,
    }
}

/// The reload task: every SIGHUP reads the bootstrap file again (semaphore `relay.reload`). Once a stop signal came,
/// a SIGHUP is neither read nor logged, as in semaphore.
fn spawn_reload(
    wiring: &Wiring,
    hangups: Option<mpsc::Receiver<()>>,
    (config, overrides, running, var): (&Path, &Overrides, Bootstrap, Arc<Lookup>),
    (sources, stop, signals, state): (
        watch::Sender<Vec<SetSource>>,
        &watch::Sender<bool>,
        &Signals,
        &AppState,
    ),
) -> JoinHandle<()> {
    let (mut stop, mut signalled) = (stop.subscribe(), signals.signalled.clone());
    let config: Arc<Path> = Arc::from(config);
    let overrides = Arc::new(overrides.clone());
    let running = Arc::new(running);
    let registry = Arc::clone(&state.registry);
    let status = Arc::clone(&state.status);
    let clock = Arc::clone(&state.clock);
    let (log, handle) = (wiring.log.clone(), wiring.handle.clone());
    wiring.handle.spawn(async move {
        let target = log.at(TARGET);
        let Some(mut hangup) = hangups else {
            target.warn(
                "the reload on SIGHUP is off: the signal could not be registered",
                &[],
            );
            return;
        };
        let mut told: Vec<&'static str> = Vec::new();
        // the start has logged these already
        let mut told_ignored = running.ignored.clone();
        loop {
            match race3(
                stop.wait_true(),
                signalled.wait_true(),
                hangup.recv(),
            )
            .await
            {
                Race3::Third(Some(())) => {}
                Race3::Third(None) | Race3::First(_) | Race3::Second(_) => return,
            }
            // the read runs as a task of its own; the set owns it: a stop below or an abort of this task drops the
            // set, which aborts the read
            let mut job = JoinSet::new(&handle);
            job.spawn({
                let (config, overrides, running, var) = (
                    Arc::clone(&config),
                    Arc::clone(&overrides),
                    Arc::clone(&running),
                    Arc::clone(&var),
                );
                let handle = handle.clone();
                async move {
                    reload::read_again(&handle, &config, &overrides, &running, var.as_ref()).await
                }
            });
            let ended = match race3(
                stop.wait_true(),
                signalled.wait_true(),
                job.join_next(),
            )
            .await
            {
                Race3::Third(ended) => ended,
                Race3::First(_) | Race3::Second(_) => return,
            };
            let Some(Ok(read)) = ended else {
                return;
            };
            let read = read.map(|read| {
                if read.ignored != told_ignored {
                    crate::unapplied::warn(&log, &read.ignored);
                    told_ignored = read.ignored;
                }
                registry.set_admin_keys(read.admin_keys);
                // the lanes follow the list; one that did not change wakes nobody
                let applied = *sources.borrow() != read.sources;
                if applied {
                    let _ = sources.send_replace(read.sources);
                    target.info("reload: the flag sources changed and are applied", &[]);
                } else {
                    // semaphore: a round of the same input is stored as ignored
                    status.count_ignored_reload(clock.now());
                }
                read.outcome
            });
            match read {
                Ok(reload::Outcome::Unchanged) => {
                    status.set_pending_restart(Vec::new());
                    told.clear();
                    target.info(
                        "reload: the bootstrap file was read again, nothing that needs a restart changed",
                        &[],
                    );
                }
                Ok(reload::Outcome::NeedsRestart(settings)) => {
                    status.set_pending_restart(settings.clone());
                    // once for each change of the list, as semaphore does
                    if settings != told {
                        target.warn(
                            "bootstrap settings changed that need a restart; the relay keeps running with the ones it started with",
                            &[("settings", Value::display(settings.join(",")))],
                        );
                        told = settings;
                    }
                }
                Err(error) => {
                    // semaphore rejects the round of a file whose admin keys cannot be read, and counts it
                    if matches!(error, RunError::Wire(WireError::AdminKey(_))) {
                        status.count_rejected_reload(clock.now());
                    }
                    target.error(
                        "the reload of the bootstrap file was refused, the relay keeps its settings",
                        &[("error", Value::display(error.report()))],
                    );
                }
            }
        }
    })
}

/// The usage flusher and its task.
struct Flushing {
    task: JoinHandle<()>,
    flusher: Arc<Flusher>,
}

fn start_flusher(
    wiring: &Wiring,
    flusher: Option<Arc<Flusher>>,
    stop: &watch::Sender<bool>,
) -> Option<Flushing> {
    let flusher = flusher?;
    let task = spawn_flusher(
        &wiring.handle,
        Arc::clone(&flusher),
        waiter_on(&wiring.timer),
        stop.subscribe(),
    );
    Some(Flushing { task, flusher })
}

/// Aborts the tasks it holds when it is dropped.
struct AbortOnDrop(Vec<sr_rt::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// The background tasks that end after the listeners.
struct Ended {
    poller: JoinHandle<()>,
    holder: JoinHandle<()>,
    watchers: Vec<JoinHandle<()>>,
    checkers: Vec<JoinHandle<()>>,
    flusher: Option<Flushing>,
    /// The stores whose own tasks end here (a Valkey connection's dial task).
    held: Vec<Arc<dyn Awaited>>,
}

impl Ended {
    /// Not `async`: the tasks have their owner before the first poll, see [`stop_tasks`].
    fn stop(self, wiring: &Wiring, remaining: Duration) -> impl Future<Output = bool> {
        let tasks = [self.poller, self.holder]
            .into_iter()
            .chain(self.watchers)
            .chain(self.checkers)
            .collect();
        let flushing = self
            .flusher
            .map(|flushing| (flushing.task, flushing.flusher));
        stop_tasks(
            (Arc::clone(&wiring.timer), wiring.log.clone()),
            flushing,
            tasks,
            self.held,
            remaining,
        )
    }
}

/// The stages of semaphore `Shutdown` after the servers.
///
/// The usage exporter drains first, in a window of its own (its `drainTimeout`, `drainEvents`), which takes nothing from the timeout; a flush that outlives the window is cut with
/// a warning and the exit code stays what the rest of the shutdown made it. The other `tasks` are then joined all
/// within `remaining`, the part of the timeout the servers left (`joinLoops`); a task still running then is aborted
/// and awaited, so nothing of it runs once the telemetry stage starts. The `held` stores are closed after the loops,
/// within the same bound. Returns whether every task ended by itself.
///
/// A second signal drops this future: every task that was not joined yet is aborted with it, none is left detached.
/// That holds from the call on, also for a future that is never polled.
pub fn stop_tasks(
    on: (Arc<dyn Timer>, Logger),
    flushing: Option<(JoinHandle<()>, Arc<Flusher>)>,
    tasks: Vec<JoinHandle<()>>,
    held: Vec<Arc<dyn Awaited>>,
    remaining: Duration,
) -> impl Future<Output = bool> {
    let owner = AbortOnDrop(
        tasks
            .iter()
            .chain(flushing.as_ref().map(|(task, _)| task))
            .map(JoinHandle::abort_handle)
            .collect(),
    );
    async move {
        let _owner = owner;
        join_stages(on, flushing, tasks, held, remaining).await
    }
}

async fn join_stages(
    (timer, log): (Arc<dyn Timer>, Logger),
    flushing: Option<(JoinHandle<()>, Arc<Flusher>)>,
    tasks: Vec<JoinHandle<()>>,
    held: Vec<Arc<dyn Awaited>>,
    remaining: Duration,
) -> bool {
    let log = log.at(TARGET);
    if let Some((task, flusher)) = flushing {
        // the listener is down, so every answer is counted
        let ended = join_bounded(timer.as_ref(), task, flusher.drain_timeout()).await;
        let owed = flusher.owed_count();
        if ended && owed == 0 {
            log.info("shutdown: exporters drained", &[]);
        } else {
            log.warn(
                "shutdown finished with undelivered events",
                &[
                    ("exporters_cut", Value::from(u32::from(!ended))),
                    ("not_confirmed_delivered", Value::from(owed)),
                ],
            );
        }
    }
    let deadline = deadline_in(timer.as_ref(), remaining);
    let mut all = true;
    for task in tasks {
        all &= join_until(timer.as_ref(), task, deadline).await;
    }
    // after the loops: nothing of the relay asks a store any more; on what is left of the same bound
    for store in held {
        let _ = sr_rt::timeout_at(timer.as_ref(), deadline, store.close()).await;
    }
    if all {
        log.info(
            "shutdown: core stopped, events flushed and state written",
            &[],
        );
    } else {
        log.error(
            "the loops of the relay did not stop within the shutdown deadline, the process exits without them",
            &[],
        );
    }
    all
}

/// Wait for `task` at most `bound`; a task still running then is aborted and awaited, so it does not run on.
///
/// Returns whether the task ended by itself.
pub async fn join_bounded(timer: &dyn Timer, task: JoinHandle<()>, bound: Duration) -> bool {
    join_until(timer, task, deadline_in(timer, bound)).await
}

fn deadline_in(timer: &dyn Timer, bound: Duration) -> Instant {
    let now = timer.now();
    now.checked_add(bound).unwrap_or(now)
}

async fn join_until(timer: &dyn Timer, mut task: JoinHandle<()>, deadline: Instant) -> bool {
    if sr_rt::timeout_at(timer, deadline, &mut task).await.is_ok() {
        return true;
    }
    // the abort drops the task and what it holds; awaiting it ends it before the next stage
    task.abort();
    let _ = task.await;
    false
}

/// The background work of the segments, traced under `pass_trace` so that the stores tell of their calls.
fn spawn_segment_work(
    wiring: &Wiring,
    (connections, registry): (Vec<String>, &Arc<Registry>),
    stopped: &watch::Receiver<bool>,
    (tracer, pass_trace): (Option<&SharedTracer>, &PassTrace),
) -> (Vec<JoinHandle<()>>, JoinHandle<()>) {
    let tracer = tracer.map(|tracer| pass_trace.follow(Arc::clone(tracer)));
    let watchers = spawn_meta_watchers(wiring, connections, registry, stopped, tracer.as_ref());
    (watchers, spawn_holder(wiring, registry, stopped, tracer))
}

/// The versions and the metadata of the segment writer: one task for each connection, at the shortest `version.interval`
/// of its segments (5 s by default), off the flag pass.
fn spawn_meta_watchers(
    wiring: &Wiring,
    connections: Vec<String>,
    registry: &Arc<Registry>,
    stopped: &watch::Receiver<bool>,
    tracer: Option<&SharedTracer>,
) -> Vec<JoinHandle<()>> {
    connections
        .into_iter()
        .map(|connection| {
            let registry = Arc::clone(registry);
            let stop = stopped.clone();
            let tracer = tracer.cloned();
            // the spread of the first poll of a binding: random in [0, limit), as semaphore `RandomSpread`
            let mut spread = Spread::new(seed());
            let waiter = TimerWaiter::new(Arc::clone(&wiring.timer));
            wiring.handle.spawn(async move {
                let watch = MetaWatch {
                    connection,
                    registry,
                    on_pass: Arc::new(|_| {}),
                    tracer,
                };
                run_meta_watch(
                    watch,
                    &waiter,
                    move |limit| limit.mul_f64(spread.next_unit()),
                    stop,
                )
                .await;
            })
        })
        .collect()
}

/// One task for each `startup: skip` connection: it checks the store beside the start and only reports.
fn spawn_checkers(
    wiring: &Wiring,
    checks: Vec<(String, Arc<dyn Awaited>)>,
    stop: &watch::Sender<bool>,
    tally: &Arc<Tally>,
) -> Vec<JoinHandle<()>> {
    checks
        .into_iter()
        .map(|(name, store)| {
            let stopped = stop.subscribe();
            let tally = Arc::clone(tally);
            // the bound of a check that does not wait: the dial bound of the connection and the default bound
            // (`storecheck.go`: `Bound: conn.dialBound + connectcheck.DefaultBound`)
            let bound = store.target().dial_bound.saturating_add(CHECK_BOUND);
            let waiter = TimerWaiter::new(Arc::clone(&wiring.timer));
            wiring.handle.spawn(async move {
                let checked = Checked {
                    name: &name,
                    store: store.as_ref(),
                    bound,
                };
                run_check_counted(checked, &waiter, stopped, &tally).await;
            })
        })
        .collect()
}

/// The start fails at `startTimeout` when the flag sources were not all read; after that this never resolves.
///
/// It covers only the first read of the flag sources (semaphore `flagdata` `Consumer`): it never reports a connection.
/// The wait for the connections owns its own deadline (`Gate`): while it waits, the connection that does not answer
/// ends the start at its own bound with its own text, so this deadline does not fall before it.
///
/// # Errors
/// [`RunError::StartTimeout`] when the deadline fell and a flag source was still unread, and no stop was asked.
pub async fn start_watchdog(
    log: Logger,
    (status, mut signal_rx): (Arc<Status>, watch::Receiver<bool>),
    deadline: Duration,
    waiter: &dyn Waiter,
) -> Result<(), RunError> {
    // subscribed before the first look, so no pass is missed
    let mut passes = status.subscribe();
    let read = async {
        while !status.flag_sources_read() {
            if passes.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    };
    let expired = async {
        waiter.wait(deadline).await;
        while status.is_waiting() {
            waiter.wait(Duration::from_millis(20)).await;
        }
    };
    // a stop wins over the deadline (semaphore: a run that ends is a stop, not a start timeout); the deadline wins
    // over the read: with both ready, the check below decides, and its row runs it every time
    match race3(signal_rx.changed(), expired, read).await {
        Race3::Second(()) => {
            // a source read just as the deadline fell made the start
            if !status.flag_sources_read() {
                // semaphore `Consumer.noteTimeout`: the one line of the bound
                // the bound in force, so that an operator sees which value ended the start
                log.at(TARGET).error(
                    "flag data: the start timeout is over and a flag source was never read: the relay is not ready",
                    &[("startTimeout", Value::debug(&deadline))],
                );
                return Err(RunError::StartTimeout);
            }
        }
        Race3::First(_) | Race3::Third(()) => {}
    }
    std::future::pending().await
}

/// Bind a listener; the error names the role and the address.
async fn bind(handle: &Handle, role: &'static str, address: &str) -> Result<TcpListener, RunError> {
    listen(handle, address)
        .await
        .map_err(|source| RunError::Listen {
            role,
            address: address.to_owned(),
            source,
        })
}

/// The connections that wait to be accepted, as `TcpListener::bind` asks for.
const BACKLOG: u32 = 1024;

/// Listen on `address`. An address with no host (`:1031`, the form of Go's documentation and of semaphore's default) or
/// with the host `[::]` or `0.0.0.0` takes every address of both families, as Go's `net.Listen` does; any other goes to
/// the standard resolver.
async fn listen(handle: &Handle, address: &str) -> io::Result<TcpListener> {
    if let Some(port) = port_of_every_host(address) {
        return listen_everywhere(handle, port);
    }
    let candidates = match address.parse::<SocketAddr>() {
        Ok(address) => vec![address],
        Err(_) => {
            let invalid = |what| io::Error::new(io::ErrorKind::InvalidInput, what);
            let (host, port) = address
                .rsplit_once(':')
                .ok_or_else(|| invalid("invalid socket address"))?;
            let port = port.parse().map_err(|_| invalid("invalid port value"))?;
            lookup_host(handle, host, port).await?
        }
    };
    let mut last = io::Error::new(
        io::ErrorKind::InvalidInput,
        "could not resolve to any addresses",
    );
    for candidate in candidates {
        match TcpListener::bind(handle, candidate, BACKLOG) {
            Ok(listener) => return Ok(listener),
            Err(error) => last = error,
        }
    }
    Err(last)
}

/// The last colon ends the host in every form that the bootstrap check accepts (an IPv6 host is in brackets).
fn port_of_every_host(address: &str) -> Option<u16> {
    match address.rsplit_once(':')? {
        ("" | "[::]" | "0.0.0.0", port) => port.parse().ok(),
        _ => None,
    }
}

/// One socket on `[::]` that takes IPv4 too (the system default, `net.ipv6.bindv6only=0`), or `0.0.0.0` where the host
/// has no IPv6. Any other failure ends the start: an IPv4 socket alone would leave the IPv6 clients out unseen.
fn listen_everywhere(handle: &Handle, port: u16) -> io::Result<TcpListener> {
    let on = |host: IpAddr| TcpListener::bind(handle, SocketAddr::new(host, port), BACKLOG);
    match on(IpAddr::V6(Ipv6Addr::UNSPECIFIED)) {
        // what `socket` says without IPv6: the original falls back only when it cannot make the socket
        Err(error) if matches!(error.raw_os_error(), Some(EAFNOSUPPORT | EPROTONOSUPPORT)) => {
            on(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
        }
        bound => bound,
    }
}

const EPROTONOSUPPORT: i32 = 93;
const EAFNOSUPPORT: i32 = 97;

/// What a start line says of a listener: TLS on or off, and the protocols it speaks.
const fn protocols_of(tls: Option<&Identity>, h2c: bool) -> (bool, &'static str) {
    match tls {
        None if h2c => (false, "h2c,http1"),
        None => (false, "http1"),
        Some(identity) if identity.http2() => (true, "h2,http1"),
        Some(_) => (true, "http1"),
    }
}

/// Bind the main listener and, when the file defines one, the ops listener; each keeps its certificate.
async fn bind_all(
    wiring: &Wiring,
    address: &str,
    ops_address: Option<&str>,
    (main_tls, ops_tls): (Option<Identity>, Option<Identity>),
    (main_limits, ops_limits): (Limits, Limits),
) -> Result<Listeners, RunError> {
    let listener = bind(&wiring.handle, "main", address).await?;
    let (tls, protocols) = protocols_of(main_tls.as_ref(), main_limits.h2c);
    told_listening(&wiring.log, "listening", address, (tls, protocols));
    let ops = bind_ops(wiring, ops_address, ops_tls.as_ref(), ops_limits.h2c).await?;
    Ok(Listeners {
        main: (listener, address.to_owned(), main_tls, main_limits),
        ops: ops
            .zip(ops_address)
            .map(|(listener, address)| (listener, address.to_owned(), ops_tls, ops_limits)),
    })
}

fn told_listening(log: &Logger, message: &str, address: &str, (tls, protocols): (bool, &str)) {
    log.at(TARGET).info(
        message,
        &[
            ("address", Value::display(address)),
            ("tls", Value::from(tls)),
            ("protocols", Value::from(protocols)),
        ],
    );
}

/// The check that a client's newer configuration asks for, on the real timer.
fn config_check(
    wiring: &Wiring,
    (places, clock, interval): (&Arc<Places>, Arc<dyn Elapsed>, Duration),
    telemetry: &Telemetry,
) -> Arc<BoundedCheck> {
    let check = BoundedCheck::new(
        Arc::clone(places),
        WAIT,
        (waiter_on(&wiring.timer), waiter_on(&wiring.timer)),
        clock,
        interval,
    );
    Arc::new(check.with_tracer(telemetry.tracer.clone()))
}

/// The checks that clients ask for, put into `settings`, and their owner: at the stop it ends them and waits for them.
fn own_config_checks(
    wiring: &Wiring,
    settings: &mut Settings,
    check: (&Arc<Places>, Arc<dyn Elapsed>, Duration),
    telemetry: &Telemetry,
    mut stopped: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let checks = config_check(wiring, check, telemetry);
    let shared = Arc::clone(&checks);
    settings.config_check = Some(shared);
    wiring.handle.spawn(async move {
        // an error is the sender gone, which is a stop too
        let _ = stopped.wait_true().await;
        checks.stop().await;
    })
}

/// The gate of the start and the count of every checked connection (the ones that wait and the ones that do not).
fn start_gate(
    log: &Logger,
    waits: Vec<(String, Arc<dyn Awaited>)>,
    checks: usize,
    limit: Duration,
    status: Arc<Status>,
) -> (StartGate, Arc<Tally>) {
    let total = u32::try_from(waits.len().saturating_add(checks)).unwrap_or(u32::MAX);
    let tally = Arc::new(Tally::new(total).with_logger(log.clone()));
    let gate = StartGate {
        tally: Arc::clone(&tally),
        waits,
        limit,
        status,
    };
    (gate, tally)
}

/// The task that keeps the published snapshot fresh.
fn spawn_holder(
    wiring: &Wiring,
    registry: &Arc<Registry>,
    stopped: &watch::Receiver<bool>,
    tracer: Option<SharedTracer>,
) -> JoinHandle<()> {
    let registry = Arc::clone(registry);
    let stopped = stopped.clone();
    let waiter = TimerWaiter::new(Arc::clone(&wiring.timer));
    wiring.handle.spawn(async move {
        run_holder_traced(registry, &waiter, stopped, tracer).await;
    })
}

/// What the poll loop runs.
struct Pass {
    gate: StartGate,
    loader: Loader,
    poll: PollSettings,
    places: Arc<Places>,
}

/// The poll loop with the start wait; a connection that fails the start is told on `failed`.
fn spawn_poller(
    wiring: &Wiring,
    pass: Pass,
    stopped: watch::Receiver<bool>,
    failed: oneshot::Sender<StartFailed>,
) -> JoinHandle<()> {
    let timer = Arc::clone(&wiring.timer);
    wiring.handle.spawn(async move {
        let polling = Polling {
            loader: pass.loader,
            settings: pass.poll,
            waiter: waiter_on(&timer),
            spread: Spread::new(seed()),
            stop: stopped,
            timer,
        };
        let started =
            run_after_connections_refreshable(pass.gate, polling, Some(pass.places)).await;
        if let Err(failure) = started {
            let _ = failed.send(failure);
        }
    })
}

/// Bind the ops listener when the bootstrap file defines one.
async fn bind_ops(
    wiring: &Wiring,
    address: Option<&str>,
    identity: Option<&Identity>,
    h2c: bool,
) -> Result<Option<TcpListener>, RunError> {
    let Some(address) = address else {
        return Ok(None);
    };
    let bound = bind(&wiring.handle, "ops", address).await?;
    let (tls, protocols) = protocols_of(identity, h2c);
    told_listening(&wiring.log, "ops listening", address, (tls, protocols));
    Ok(Some(bound))
}

/// The bound listeners with their addresses, for the error text.
struct Listeners {
    main: (TcpListener, String, Option<Identity>, Limits),
    ops: Option<(TcpListener, String, Option<Identity>, Limits)>,
}

// A function, not a closure: Rattle refuses a server of another crate that holds one.
async fn stopped_by(mut drain: watch::Receiver<bool>, mut halted: watch::Receiver<bool>) {
    race2(drain.wait_true(), halted.wait_true()).await;
}

/// Serve the main listener and, when there is one, the ops listener; both drain on the one signal. When either fails,
/// the relay stops with that error: the other listener is drained first.
async fn serve_listeners(
    wiring: &Wiring,
    listeners: Listeners,
    state: AppState,
    drain: watch::Receiver<bool>,
    tracer: Option<SharedTracer>,
) -> Result<(), RunError> {
    let (halt, halted) = watch::channel(false);
    let (main_listener, _, main_tls, main_limits) = listeners.main;
    let server = async {
        // no tracer: the bare service is served, with no wrapper and no span
        let main = router(state.clone());
        let service: Arc<dyn Service> = match tracer {
            Some(tracer) => Arc::new(Traced::new(main, tracer)),
            None => Arc::new(main),
        };
        serve_one(
            wiring,
            (main_listener, service, main_tls, main_limits),
            stopped_by(drain.clone(), halted.clone()),
        )
        .await;
        Ok(())
    };
    let Some((ops_listener, _, ops_tls, ops_limits)) = listeners.ops else {
        return server.await;
    };
    let ops = async {
        serve_one(
            wiring,
            (
                ops_listener,
                Arc::new(ops_router(state.clone())),
                ops_tls,
                ops_limits,
            ),
            stopped_by(drain.clone(), halted.clone()),
        )
        .await;
        Ok(())
    };
    join_listeners(&wiring.log, server, ops, &halt).await
}

async fn serve_one(
    wiring: &Wiring,
    (socket, service, tls, limits): (TcpListener, Arc<dyn Service>, Option<Identity>, Limits),
    shutdown: impl Future<Output = ()> + Send,
) {
    let env = Env {
        handle: wiring.handle.clone(),
        timer: Arc::clone(&wiring.timer),
        log: wiring.log.clone(),
        stats: Arc::new(Stats::default()),
    };
    let server = Server {
        socket,
        service,
        // the certificate files are looked at again every 30 seconds, on a timer
        tls: tls.map(|identity| TlsListener::new(identity, waiter_on(&wiring.timer))),
        limits,
    };
    serve(server, env, shutdown).await;
}

/// Run two listener futures to the end; the seam of `serve_listeners`, so a test can pass one that fails.
///
/// When one ends first, `halt` is sent so the other drains, and both are awaited; the relay stops with the first error.
/// A second error is not dropped: it is logged at error level, with the listener name and address its error carries.
///
/// # Errors
/// The [`RunError`] of the listener that failed first, or of the other one when only it failed.
pub async fn join_listeners(
    log: &Logger,
    server: impl Future<Output = Result<(), RunError>>,
    ops: impl Future<Output = Result<(), RunError>>,
    halt: &watch::Sender<bool>,
) -> Result<(), RunError> {
    let mut server: Pin<Box<_>> = Box::pin(server);
    let mut ops: Pin<Box<_>> = Box::pin(ops);
    let (first, other) = match race2(server.as_mut(), ops.as_mut()).await {
        Race2::First(done) => {
            let _ = halt.send(true);
            (done, ops.await)
        }
        Race2::Second(done) => {
            let _ = halt.send(true);
            (done, server.await)
        }
    };
    match (first, other) {
        (Err(first), Err(second)) => {
            log.at(TARGET).error(
                "a second listener failed while the relay was stopping",
                &[("error", Value::display(&second))],
            );
            Err(first)
        }
        (Err(failed), Ok(())) | (Ok(()), Err(failed)) => Err(failed),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Run the usage flusher as a watched task. The handle ends when the flusher has ended.
pub fn spawn_flusher(
    handle: &Handle,
    flusher: Arc<Flusher>,
    waiter: Arc<dyn Waiter>,
    stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    // one task, no inner one: an abort of this handle drops the flusher with it
    handle.spawn(async move {
        flusher.run(&*waiter, stop).await;
    })
}

/// The first end of the start: when the watchdog and the failure of a store are both ready in one poll, the failure
/// wins, so the log names the store (the same error is returned either way).
///
/// # Errors
/// [`RunError::StartTimeout`] when either end comes.
pub async fn first_start_end(
    gate: impl Future<Output = Result<(), RunError>>,
    watchdog: impl Future<Output = Result<(), RunError>>,
) -> Result<(), RunError> {
    match race2(gate, watchdog).await {
        Race2::First(gated) => gated,
        Race2::Second(checked) => checked,
    }
}

/// The OpenTelemetry parts that are on: none when no endpoint is set (Go `OtelService.Enabled`).
struct Telemetry {
    tracer: Option<SharedTracer>,
    otel: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    timer: Arc<dyn Timer>,
}

impl Telemetry {
    async fn start(
        wiring: &Wiring,
        bootstrap: &Bootstrap,
        variables: &Variables,
        var: &Lookup,
    ) -> Result<Self, WireError> {
        let tracing = bootstrap.observability.tracing.as_ref();
        let traces_on = sr_otel::enabled(tracing, variables);
        let metrics_on = sr_otel::metrics_enabled(tracing, variables);
        let off = Self {
            tracer: None,
            otel: None,
            metrics: None,
            timer: Arc::clone(&wiring.timer),
        };
        if !traces_on && !metrics_on {
            return Ok(off);
        }
        let version = format!("v{VERSION}");
        let mut settings = OtelSettings::from_bootstrap(tracing, &version, variables.clone());
        settings.ca_pem = ca_pem(&wiring.handle, variables).await?;
        settings.sdk = SdkSettings::read(var);
        let env = OtelEnv {
            handle: wiring.handle.clone(),
            timer: Arc::clone(&wiring.timer),
            log: wiring.log.clone(),
        };
        let otel = match traces_on {
            true => Some(Arc::new(
                OtelTracer::otlp(&settings, &env).map_err(not_built)?,
            )),
            false => None,
        };
        let metrics = match metrics_on {
            true => Some(RuntimeMetrics::otlp(&settings, &env).map_err(not_built)?),
            false => None,
        };
        let tracer = otel.clone().map(|otel| {
            let shared: SharedTracer = otel;
            shared
        });
        Ok(Self {
            tracer,
            otel,
            metrics,
            ..off
        })
    }

    /// Flush and stop the exporters within `bound`.
    async fn shutdown(self, log: &Logger, bound: Duration) {
        let log = log.at(TARGET);
        let clock = Monotonic::on(Arc::clone(&self.timer));
        let waiter = TimerWaiter::new(self.timer);
        match shutdown_bounded(self.otel, self.metrics, bound, &clock, &waiter).await {
            ShutdownOutcome::TimedOut => log.warn(
                "the exporters did not stop within the shutdown bound: given up, the last telemetry may be lost",
                &[],
            ),
            ShutdownOutcome::Completed { traces, metrics } => {
                if let Some(Err(error)) = traces {
                    log.warn(
                        "the last spans were not all exported",
                        &[("error", Value::display(&error))],
                    );
                }
                if let Some(Err(error)) = metrics {
                    log.warn(
                        "the last runtime metrics were not all exported",
                        &[("error", Value::display(&error))],
                    );
                }
            }
        }
    }
}

/// The refusal of an exporter that could not be built.
fn not_built(error: OtelError) -> WireError {
    // TODO(sr-otel): move: the original's HTTP client takes any PEM text and fails when it is built
    let error = if error == OtelError::Exporter("the CA certificate is not valid PEM") {
        OtelError::Exporter("building the HTTP client failed")
    } else {
        error
    };
    WireError::Telemetry(error.to_string())
}

/// The CA certificate of the collector, from `OTEL_EXPORTER_OTLP_CERTIFICATE` (a PEM file, as the Go exporter reads it).
async fn ca_pem(handle: &Handle, variables: &Variables) -> Result<Option<Vec<u8>>, WireError> {
    let Some(path) = variables.get("OTEL_EXPORTER_OTLP_CERTIFICATE") else {
        return Ok(None);
    };
    sr_rt::fs::read(handle, Path::new(path))
        .await
        .map(Some)
        .map_err(|_| {
            WireError::Telemetry("OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read".to_owned())
        })
}

/// The start failure of a store that did not answer within `startTimeout`.
///
/// It resolves with the error only while no signal has arrived: after one the drain delay is kept and the end is clean,
/// as the watchdog treats the flag sources (a stop ends the wait, it is not a failed start). Without a failure it never
/// resolves.
///
/// # Errors
/// [`RunError::StartTimeout`] when a store did not answer and no signal arrived before.
pub async fn start_failure(
    log: Logger,
    failed: oneshot::Receiver<StartFailed>,
    signal: watch::Receiver<bool>,
) -> Result<(), RunError> {
    if let Ok(failure) = failed.await {
        if !*signal.borrow() {
            log.at(TARGET).error(
                "connection did not connect: the start fails",
                &[
                    ("connection", Value::display(&failure.name)),
                    ("error", Value::from(failure.class.word())),
                ],
            );
            return Err(RunError::ConnectionFailed(failure.text()));
        }
    }
    std::future::pending::<Result<(), RunError>>().await
}

/// A random seed for the spread of the poll delays.
fn seed() -> u64 {
    let mut bytes = [0_u8; 8];
    // without randomness the spread is the same in every process, which costs only the spread
    let _ = sr_sys::random(&mut bytes);
    u64::from_le_bytes(bytes)
}
