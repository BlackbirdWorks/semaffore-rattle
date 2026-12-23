//! The state lines of the export (Go `withExportState` and `stateExporter`).
//!
//! They tell the first batch that was delivered, the export starting to fail (one warning however many batches fail, a
//! reminder every fifteen minutes) and its recovery. A line carries a class and a fixed cause, never the text of the
//! client: that text can hold the URL.

use std::sync::atomic::{AtomicU16, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_core::ratelimit::Elapsed;
use sr_httpclient::{Cause, HttpError};
use sr_log::{Logger, Value};
use sr_tls::TlsError;

use crate::export::{ExportFuture, SpanData, SpanExport};
use crate::metrics::{MetricExport, MetricsData};

const TARGET: &str = "semaffore_otel::export_state";
const REMIND_EVERY: Duration = Duration::from_secs(15 * 60);

/// The closed set of failure classes an operator can act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Refused,
    Timeout,
    Dns,
    Tls,
    Other,
}

impl Class {
    fn of(error: &HttpError) -> Self {
        match error.cause() {
            Cause::Tls(error) => Self::of_tls(error),
            Cause::NoTls => Self::Tls,
            Cause::Dns => Self::Dns,
            Cause::Connect(std::io::ErrorKind::ConnectionRefused)
            | Cause::Io(std::io::ErrorKind::ConnectionRefused) => Self::Refused,
            Cause::ConnectTimeout
            | Cause::Timeout
            | Cause::Connect(std::io::ErrorKind::TimedOut)
            | Cause::Io(std::io::ErrorKind::TimedOut) => Self::Timeout,
            _ => Self::Other,
        }
    }

    /// The original reads the words of the TLS library's error: a certificate or a handshake is `tls`, a peer that
    /// does not speak TLS at all is not.
    fn of_tls(error: &TlsError) -> Self {
        let detail = match error {
            TlsError::Alert(detail) | TlsError::Protocol(detail) => detail.to_ascii_lowercase(),
            _ => return Self::Tls,
        };
        if [
            "certificate",
            "tls",
            "handshake",
            "unknownissuer",
            "invalid peer",
        ]
        .iter()
        .any(|word| detail.contains(word))
        {
            Self::Tls
        } else {
            Self::Other
        }
    }

    const fn code(self) -> u8 {
        match self {
            Self::Other => 0,
            Self::Refused => 1,
            Self::Timeout => 2,
            Self::Dns => 3,
            Self::Tls => 4,
        }
    }

    const fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Refused,
            2 => Self::Timeout,
            3 => Self::Dns,
            4 => Self::Tls,
            _ => Self::Other,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Timeout => "timeout",
            Self::Dns => "dns",
            Self::Tls => "tls",
            Self::Other => "other",
        }
    }

    /// What the class means (Go `connectcheck.Cause`).
    const fn cause(self) -> &'static str {
        match self {
            Self::Refused => {
                "nothing listens at the address: check the host, the port and the firewall"
            }
            Self::Timeout => {
                "no answer within the bound: check the route to the address and the firewall"
            }
            Self::Dns => "the name does not resolve: check the host name and the DNS of the relay",
            Self::Tls => {
                "the TLS handshake failed: check the https endpoint and the CA bundle of the relay"
            }
            Self::Other => "the export failed",
        }
    }
}

/// What the HTTP client saw of the last request: the class of its failure and the status of the answer (0 when none).
#[derive(Debug, Default)]
pub struct Observed {
    class: AtomicU8,
    status: AtomicU16,
}

impl Observed {
    fn set(&self, class: Class, status: u16) {
        self.class.store(class.code(), Ordering::Relaxed);
        self.status.store(status, Ordering::Relaxed);
    }

    /// Note an answer; a success clears what was seen before.
    pub(crate) fn answered(&self, status: u16) {
        let kept = if (200..300).contains(&status) {
            0
        } else {
            status
        };
        self.set(Class::Other, kept);
    }

    pub(crate) fn failed(&self, error: &HttpError) {
        self.set(Class::of(error), error.status().unwrap_or(0));
    }
}

#[derive(Debug, Default)]
struct Inner {
    last_told: Option<Duration>,
    failed: u32,
    working: bool,
    failing: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Signal {
    Traces,
    Metrics,
}

impl Signal {
    fn field(self) -> (&'static str, Value) {
        let name = match self {
            Self::Traces => "traces",
            Self::Metrics => "metrics",
        };
        ("signal", Value::from(name))
    }
}

/// What the exports of one signal tell, once per change.
struct State {
    signal: Signal,
    observed: Arc<Observed>,
    clock: Arc<dyn Elapsed>,
    log: Logger,
    inner: Mutex<Inner>,
}

impl State {
    fn new(signal: Signal, observed: Arc<Observed>, clock: Arc<dyn Elapsed>, log: &Logger) -> Self {
        Self {
            signal,
            observed,
            clock,
            log: log.at(TARGET),
            inner: Mutex::default(),
        }
    }

    fn note(&self, items: usize, failed: bool) {
        let items = u64::try_from(items).unwrap_or(u64::MAX);
        let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if !failed {
            if state.failing {
                let failed = ("failedBatches", Value::from(state.failed));
                match self.signal {
                    Signal::Traces => self.log.info(
                        "trace export recovered",
                        &[failed, ("spans", Value::from(items))],
                    ),
                    Signal::Metrics => self.log.info(
                        "metric export recovered",
                        &[self.signal.field(), failed, ("items", Value::from(items))],
                    ),
                }
            } else if !state.working {
                match self.signal {
                    Signal::Traces => self.log.info(
                        "trace export delivered its first batch",
                        &[("spans", Value::from(items))],
                    ),
                    Signal::Metrics => self.log.info(
                        "metric export delivered its first batch",
                        &[self.signal.field(), ("items", Value::from(items))],
                    ),
                }
            }
            *state = Inner {
                working: true,
                ..Inner::default()
            };
            return;
        }
        state.failed = state.failed.saturating_add(1);
        let now = self.clock.elapsed();
        if state.failing
            && state
                .last_told
                .is_some_and(|told| now.saturating_sub(told) < REMIND_EVERY)
        {
            return;
        }
        state.failing = true;
        state.last_told = Some(now);
        let class = Class::from_code(self.observed.class.load(Ordering::Relaxed));
        let status = self.observed.status.load(Ordering::Relaxed);
        let mut fields = Vec::with_capacity(5);
        if self.signal == Signal::Metrics {
            fields.push(self.signal.field());
        }
        fields.extend([
            ("error", Value::from(class.name())),
            ("cause", Value::from(class.cause())),
            ("failedBatches", Value::from(state.failed)),
        ]);
        if status != 0 {
            fields.push(("httpStatus", Value::from(u32::from(status))));
        }
        let message = match self.signal {
            Signal::Traces => "trace export is failing: spans are dropped until it recovers",
            Signal::Metrics => "metric export is failing: metrics are dropped until it recovers",
        };
        self.log.warn(message, &fields);
    }
}

/// A span exporter that tells the state of the export. A failed batch is told here and returned as delivered, so that
/// nothing else logs it again for every batch.
pub struct StateSpanExporter<E> {
    inner: E,
    state: State,
}

impl<E> std::fmt::Debug for StateSpanExporter<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateSpanExporter")
            .field("observed", &self.state.observed)
            .finish_non_exhaustive()
    }
}

impl<E> StateSpanExporter<E> {
    /// Wrap `inner`; `clock` times the reminders.
    #[must_use]
    pub fn with_clock(
        inner: E,
        observed: Arc<Observed>,
        clock: Arc<dyn Elapsed>,
        log: &Logger,
    ) -> Self {
        Self {
            inner,
            state: State::new(Signal::Traces, observed, clock, log),
        }
    }
}

/// The same for the metric exporter.
pub struct StateMetricExporter<E> {
    inner: E,
    state: State,
}

impl<E> std::fmt::Debug for StateMetricExporter<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateMetricExporter")
            .field("observed", &self.state.observed)
            .finish_non_exhaustive()
    }
}

impl<E> StateMetricExporter<E> {
    /// Wrap `inner`; `clock` times the reminders.
    #[must_use]
    pub fn with_clock(
        inner: E,
        observed: Arc<Observed>,
        clock: Arc<dyn Elapsed>,
        log: &Logger,
    ) -> Self {
        Self {
            inner,
            state: State::new(Signal::Metrics, observed, clock, log),
        }
    }
}

impl<E: SpanExport> SpanExport for StateSpanExporter<E> {
    fn export(&self, batch: Vec<SpanData>) -> ExportFuture<'_> {
        Box::pin(async move {
            let items = batch.len();
            let result = self.inner.export(batch).await;
            self.state.note(items, result.is_err());
            Ok(())
        })
    }
}

impl<E: MetricExport> MetricExport for StateMetricExporter<E> {
    fn export(&self, data: MetricsData) -> ExportFuture<'_> {
        Box::pin(async move {
            let result = self.inner.export(data).await;
            self.state.note(1, result.is_err());
            Ok(())
        })
    }
}
