//! What the test files of this crate share: a runtime per test that checks for leaked tasks, and a temporary folder.
#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::collections::{BTreeMap, VecDeque};
use std::future::{poll_fn, Future};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sr_core::poll::Waiter;
use sr_core::refresh::Places;
use sr_core::source::BoxFuture;
use sr_core::usage::{AttemptId, Settlement, UsageError, UsageRecord, UsageSink};
use sr_rt::{Handle, Runtime, Semaphore};

/// Run one test body on a runtime of its own. Every task the body started must have ended when it returns.
pub fn run<F: Future<Output = ()>>(body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle));
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
}

/// [`run`] on `workers` workers, for a test whose tasks block their thread. A worker that a test left blocked is
/// given until the shutdown to end.
pub fn run_workers<F: Future<Output = ()>>(workers: usize, body: impl FnOnce(Handle) -> F) {
    let mut runtime = Runtime::new(workers).unwrap();
    let handle = runtime.handle();
    runtime.block_on(body(handle.clone()));
    runtime.block_on(async {
        // a task that was told to end may still be on a worker
        let ended = within(Duration::from_secs(30), async {
            while handle.alive_tasks() > 0 {
                sr_rt::yield_now().await;
            }
        });
        assert!(ended.await.is_ok(), "a task of the test is left");
    });
    runtime.shutdown(Duration::from_secs(30));
}

/// The output of `future` within `bound` of real time: the guard against a hang, never a wait.
pub async fn within<F: Future>(bound: Duration, future: F) -> Result<F::Output, sr_rt::Elapsed> {
    let timer = sr_rt::ThreadTimer::new().unwrap();
    sr_rt::timeout(&timer, bound, future).await
}

/// Run one test body as a task of a runtime with one worker, so that a yield lets every woken task run first.
pub fn run_single<F>(body: impl FnOnce(Handle) -> F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut runtime = Runtime::new(1).unwrap();
    let handle = runtime.handle();
    let done = runtime.block_on(handle.spawn(body(handle.clone())));
    assert!(done.is_ok(), "the body of the test failed");
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
}

/// A folder of the system's temporary folder, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "sr-core-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A sink that keeps what it took and answers as the test scripted it.
#[derive(Default)]
pub struct MemoryUsageSink {
    batches: Mutex<Vec<Vec<UsageRecord>>>,
    script: Mutex<VecDeque<Result<(), UsageError>>>,
    /// The answers of `settle`, in order; `NotApplied` when empty.
    settlements: Mutex<VecDeque<Settlement>>,
    applied_on_loss: AtomicBool,
    settled: AtomicU64,
    abandoned: AtomicU64,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl MemoryUsageSink {
    pub fn new() -> Self {
        Self::default()
    }

    /// Answer the next calls with these results, in order.
    pub fn script(&self, answers: impl IntoIterator<Item = Result<(), UsageError>>) {
        lock(&self.script).extend(answers);
    }

    /// Answer the next `settle` calls with these, in order.
    pub fn settlements(&self, answers: impl IntoIterator<Item = Settlement>) {
        lock(&self.settlements).extend(answers);
    }

    /// A scripted `Lost` answer applies the batch, as a transaction whose answer was lost on the way back.
    pub fn apply_when_lost(&self) {
        self.applied_on_loss.store(true, Ordering::SeqCst);
    }

    /// How many times `settle` was asked.
    pub fn settled(&self) -> u64 {
        self.settled.load(Ordering::SeqCst)
    }

    /// How many attempts were abandoned.
    pub fn abandoned(&self) -> u64 {
        self.abandoned.load(Ordering::SeqCst)
    }

    /// The batches received so far, in order.
    pub fn batches(&self) -> Vec<Vec<UsageRecord>> {
        lock(&self.batches).clone()
    }

    /// The sum of the counts of the batches the sink took, by flag set and flag.
    pub fn totals(&self) -> BTreeMap<(String, String), i64> {
        let mut out = BTreeMap::new();
        for record in lock(&self.batches).iter().flatten() {
            let total = out
                .entry((record.flag_set.clone(), record.flag.clone()))
                .or_insert(0_i64);
            *total = total.saturating_add(record.count);
        }
        out
    }
}

impl UsageSink for MemoryUsageSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let answer = lock(&self.script).pop_front().unwrap_or(Ok(()));
        let lost_and_applied = matches!(answer, Err(UsageError::Lost(_)))
            && self.applied_on_loss.load(Ordering::SeqCst);
        if answer.is_ok() || lost_and_applied {
            lock(&self.batches).push(records.to_vec());
        }
        Box::pin(async move { answer })
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        self.settled.fetch_add(1, Ordering::SeqCst);
        let answer = lock(&self.settlements)
            .pop_front()
            .unwrap_or(Settlement::NotApplied);
        Box::pin(async move { answer })
    }

    fn abandon(&self, _attempt: AttemptId) {
        self.abandoned.fetch_add(1, Ordering::SeqCst);
    }
}

/// A waiter that resolves only when the test lets it: `tick` lets one wait resolve. No timer, no sleep.
pub struct ManualWaiter {
    permits: Semaphore,
    waits: AtomicU64,
    parked: AtomicU64,
    delays: Mutex<Vec<Duration>>,
}

impl ManualWaiter {
    pub fn new() -> Self {
        Self {
            permits: Semaphore::new(0),
            waits: AtomicU64::new(0),
            parked: AtomicU64::new(0),
            delays: Mutex::new(Vec::new()),
        }
    }

    /// Let one wait resolve.
    pub fn tick(&self) {
        self.permits.add_permits(1);
    }

    /// The delay of every wait that was asked for, in order.
    pub fn delays(&self) -> Vec<Duration> {
        lock(&self.delays).clone()
    }

    /// How many waits were asked for.
    pub fn waits(&self) -> u64 {
        self.waits.load(Ordering::SeqCst)
    }

    /// Until `count` waits have queued for a tick. Ticks are handed out in the order of the queue, so a tick that
    /// follows goes to a task that is in it, never back to the one an earlier tick has just released.
    pub async fn parked(&self, count: u64) {
        while self.parked.load(Ordering::SeqCst) < count {
            sr_rt::yield_now().await;
        }
    }
}

impl Waiter for ManualWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        lock(&self.delays).push(delay);
        self.waits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let mut acquire = pin!(self.permits.acquire());
            let mut queued = false;
            let acquired = poll_fn(|cx| {
                let polled = acquire.as_mut().poll(cx);
                if polled.is_pending() && !queued {
                    queued = true;
                    self.parked.fetch_add(1, Ordering::SeqCst);
                }
                polled
            })
            .await;
            if let Ok(permit) = acquired {
                permit.forget();
            }
        })
    }
}

/// A logger and what it writes, for a test that reads the lines of a registry.
pub fn logger() -> (sr_log::Logger, sr_log::Capture) {
    let capture = sr_log::Capture::default();
    let log = sr_log::Logger::new(
        sr_log::Format::Text,
        sr_log::Level::Debug,
        std::sync::Arc::new(capture.clone()),
    );
    (log, capture)
}

/// The places, among the first 64, with a pass that a call asked for and the poll loop has not begun.
pub fn asked_places(places: &Places) -> Vec<usize> {
    (0..64)
        .filter(|place| places.get(*place).is_some_and(|gate| gate.is_asked()))
        .collect()
}

/// A pass of the place `place` begins; nothing for a place that is not there.
pub fn begin_place(places: &Places, place: usize) {
    if let Some(refresher) = places.get(place) {
        refresher.begin();
    }
}

/// A pass of the place `place` ended, with the failures of every place by its number.
pub fn end_place(places: &Places, place: usize, failures: &[usize]) {
    if let Some(refresher) = places.get(place) {
        refresher.end(failures.get(place).copied().unwrap_or(0) == 0);
    }
}
