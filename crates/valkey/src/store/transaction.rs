//! Whether the lookups run in `MULTI`/`EXEC`, and the schedule on which a refused transaction is tried again.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sr_log::{Logger, Value as Field};
use sr_rt::Timer;

/// First wait before a refused transaction is tried again, then twice the wait up to [`TX_RECHECK_MAX`] (semaphore
/// `recheck`).
const TX_RECHECK_FIRST: Duration = Duration::from_secs(60);
/// Longest wait between tries of a refused transaction.
const TX_RECHECK_MAX: Duration = Duration::from_secs(900);

pub(super) struct Transaction {
    on: AtomicBool,
    /// `atomic` was set in the connection: a refusal is an error, never a fallback.
    pub(super) explicit: bool,
    first_wait: Duration,
    timer: Arc<dyn Timer>,
    epoch: Instant,
    due_ms: AtomicU64,
    wait_ms: AtomicU64,
    probing: AtomicBool,
    tries: AtomicU64,
}

fn millis(of: Duration) -> u64 {
    u64::try_from(of.as_millis()).unwrap_or(u64::MAX)
}

impl Transaction {
    pub(super) fn new(
        atomic: Option<bool>,
        first_wait: Option<Duration>,
        timer: Arc<dyn Timer>,
    ) -> Self {
        Self {
            on: AtomicBool::new(atomic.unwrap_or(true)),
            explicit: atomic.is_some(),
            first_wait: first_wait.unwrap_or(TX_RECHECK_FIRST),
            epoch: timer.now(),
            timer,
            due_ms: AtomicU64::new(0),
            wait_ms: AtomicU64::new(0),
            probing: AtomicBool::new(false),
            tries: AtomicU64::new(0),
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }

    pub(super) fn tries(&self) -> u64 {
        self.tries.load(Ordering::Relaxed)
    }

    fn now_ms(&self) -> u64 {
        millis(self.timer.now().saturating_duration_since(self.epoch))
    }

    fn arm(&self, wait: Duration) {
        let ms = millis(wait);
        self.wait_ms.store(ms, Ordering::Relaxed);
        self.due_ms
            .store(self.now_ms().saturating_add(ms), Ordering::Relaxed);
    }

    /// The transaction is refused: off, one warning, the first try after the first wait.
    pub(super) fn disable(&self, name: &str, log: &Logger) {
        if self.on.swap(false, Ordering::Relaxed) {
            self.arm(self.first_wait);
            log.warn(
                "the valkey user has no MULTI or EXEC permission (+multi +exec), so the segment lookups run without a transaction: the existence of a set and the membership of an id are not read at one instant; grant the permissions or set atomic to false; the relay tries again after one minute, then at twice the wait up to 15 minutes, and goes back to the transaction when it is allowed",
                &[("connection", Field::display(name))],
            );
        }
    }

    /// Is a try due? The one caller that gets true makes it.
    pub(super) fn claim(&self) -> bool {
        !self.enabled()
            && !self.explicit
            && self.now_ms() >= self.due_ms.load(Ordering::Relaxed)
            && self
                .probing
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
    }

    pub(super) fn failed(&self) {
        let wait = Duration::from_millis(self.wait_ms.load(Ordering::Relaxed))
            .saturating_mul(2)
            .min(TX_RECHECK_MAX);
        self.arm(wait);
        self.probing.store(false, Ordering::Release);
    }

    pub(super) fn restored(&self, name: &str, log: &Logger) {
        self.on.store(true, Ordering::Relaxed);
        self.probing.store(false, Ordering::Release);
        log.info(
            "the valkey user may run MULTI and EXEC again: the segment lookups run in a transaction again",
            &[("connection", Field::display(name))],
        );
    }
}

/// The claim of one try of the refused transaction: the try is counted when it ends, and the claim is given back when
/// it ended with no answer.
pub(super) struct Claim {
    pub(super) tx: Arc<Transaction>,
    pub(super) settled: bool,
}

impl Claim {
    /// The try has its answer: it is counted, and the claim is kept for the schedule to settle.
    pub(super) fn settle(&mut self) {
        self.settled = true;
        self.tx.tries.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if !self.settled {
            self.tx.tries.fetch_add(1, Ordering::Relaxed);
            self.tx.probing.store(false, Ordering::Release);
        }
    }
}
