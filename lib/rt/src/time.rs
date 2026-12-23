//! Time as a port: what waits takes a [`Timer`], so a test moves time itself.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use crate::executor::StartError;
use crate::future::{race2, BoxFuture, Race2};
use crate::std_compat::{join, lock, wait};
use crate::waiters::wake_all;

/// A clock that can be waited on. A reactor with its own timers implements this.
pub trait Timer: Send + Sync {
    /// The time now, on a clock that does not go back.
    fn now(&self) -> Instant;

    /// Ends once [`Self::now`] has reached `deadline`. Dropping it leaves nothing registered.
    fn sleep_until(&self, deadline: Instant) -> BoxFuture<()>;
}

/// A sleep longer than the clock can hold is cut to about thirty years.
fn deadline_after(now: Instant, wait: Duration) -> Instant {
    now.checked_add(wait)
        .or_else(|| now.checked_add(Duration::from_secs(30 * 365 * 86_400)))
        .unwrap_or(now)
}

/// Waits for `duration` from the call, not from the first poll.
pub fn sleep(timer: &dyn Timer, duration: Duration) -> BoxFuture<()> {
    timer.sleep_until(deadline_after(timer.now(), duration))
}

/// The time ran out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the deadline has passed")
    }
}

impl std::error::Error for Elapsed {}

/// The output of `future`, if it comes within `duration` from the call.
///
/// The future is dropped otherwise, and the result is [`Elapsed`].
pub fn timeout<F: Future>(
    timer: &dyn Timer,
    duration: Duration,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    timeout_at(timer, deadline_after(timer.now(), duration), future)
}

/// The output of `future`, if it comes before `deadline`. A future that is ready at the deadline still counts.
///
/// The future is dropped otherwise, and the result is [`Elapsed`].
pub fn timeout_at<F: Future>(
    timer: &dyn Timer,
    deadline: Instant,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    let sleeping = timer.sleep_until(deadline);
    async move {
        match race2(future, sleeping).await {
            Race2::First(output) => Ok(output),
            Race2::Second(()) => Err(Elapsed),
        }
    }
}

#[derive(Default)]
struct Alarms {
    /// By deadline, then by the order of registration.
    sleepers: BTreeMap<(Instant, u64), Waker>,
    next: u64,
    /// Set for a manual clock; otherwise the time is the system's.
    manual: Option<Instant>,
    /// The thread that wakes the sleepers of a system clock.
    waker_thread: Option<Thread>,
    stopped: bool,
}

impl Alarms {
    fn now(&self) -> Instant {
        self.manual.unwrap_or_else(Instant::now)
    }

    /// Takes the sleepers that are due, in deadline order.
    fn take_due(&mut self, now: Instant) -> Vec<Waker> {
        let mut due = Vec::new();
        while let Some(entry) = self.sleepers.first_entry() {
            if entry.key().0 > now {
                break;
            }
            due.push(entry.remove());
        }
        due
    }
}

#[derive(Default)]
struct Clock {
    alarms: Mutex<Alarms>,
    registered: Condvar,
}

impl Clock {
    fn sleep_until(self: &Arc<Self>, deadline: Instant) -> BoxFuture<()> {
        Box::pin(Sleep {
            clock: Arc::clone(self),
            deadline,
            key: None,
        })
    }

    fn run(&self) {
        lock(&self.alarms).waker_thread = Some(thread::current());
        loop {
            let now = Instant::now();
            let (due, next) = {
                let mut alarms = lock(&self.alarms);
                if alarms.stopped {
                    return;
                }
                let due = alarms.take_due(now);
                (due, alarms.sleepers.keys().next().map(|key| key.0))
            };
            wake_all(due);
            // an unpark that came since the lock was given back ends the park at once
            match next {
                Some(next) => thread::park_timeout(next.saturating_duration_since(now)),
                None => thread::park(),
            }
        }
    }
}

struct Sleep {
    clock: Arc<Clock>,
    deadline: Instant,
    key: Option<u64>,
}

impl Future for Sleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut alarms = lock(&this.clock.alarms);
        if alarms.stopped || alarms.now() >= this.deadline {
            if let Some(key) = this.key.take() {
                alarms.sleepers.remove(&(this.deadline, key));
            }
            return Poll::Ready(());
        }
        let key = if let Some(key) = this.key {
            key
        } else {
            let key = alarms.next;
            alarms.next = key.wrapping_add(1);
            this.key = Some(key);
            key
        };
        alarms
            .sleepers
            .insert((this.deadline, key), cx.waker().clone());
        let first = alarms.sleepers.keys().next() == Some(&(this.deadline, key));
        let thread = alarms.waker_thread.clone().filter(|_| first);
        drop(alarms);
        if let Some(thread) = thread {
            thread.unpark();
        }
        this.clock.registered.notify_all();
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            lock(&self.clock.alarms)
                .sleepers
                .remove(&(self.deadline, key));
        }
    }
}

/// A clock that moves only when told to, for tests.
pub struct ManualTimer {
    clock: Arc<Clock>,
}

impl ManualTimer {
    /// A clock that stands at the time of this call.
    #[must_use]
    pub fn new() -> Self {
        let clock = Clock::default();
        lock(&clock.alarms).manual = Some(Instant::now());
        Self {
            clock: Arc::new(clock),
        }
    }

    /// Moves the clock on and wakes the sleepers that are due, earliest first.
    pub fn advance(&self, by: Duration) {
        let due = {
            let mut alarms = lock(&self.clock.alarms);
            let now = deadline_after(alarms.now(), by);
            alarms.manual = Some(now);
            alarms.take_due(now)
        };
        wake_all(due);
    }

    /// Sleeps that are registered and not due.
    #[must_use]
    pub fn sleepers(&self) -> usize {
        lock(&self.clock.alarms).sleepers.len()
    }

    /// Blocks the thread until at least `count` sleeps are registered, so that a test can advance past them.
    pub fn wait_for_sleepers(&self, count: usize) {
        let mut alarms = lock(&self.clock.alarms);
        while alarms.sleepers.len() < count {
            alarms = wait(&self.clock.registered, alarms);
        }
    }
}

impl Default for ManualTimer {
    fn default() -> Self {
        Self::new()
    }
}

impl Timer for ManualTimer {
    fn now(&self) -> Instant {
        lock(&self.clock.alarms).now()
    }

    fn sleep_until(&self, deadline: Instant) -> BoxFuture<()> {
        self.clock.sleep_until(deadline)
    }
}

impl fmt::Debug for ManualTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManualTimer")
            .field("sleepers", &self.sleepers())
            .finish_non_exhaustive()
    }
}

/// The system clock, with one thread that wakes its sleepers. Dropping it joins the thread and ends every sleep, so
/// that nothing waits on a clock that no longer runs.
pub struct ThreadTimer {
    clock: Arc<Clock>,
    thread: Option<thread::JoinHandle<()>>,
}

impl ThreadTimer {
    /// Starts the timer thread.
    ///
    /// # Errors
    ///
    /// [`StartError::Thread`] if the thread cannot be started.
    pub fn new() -> Result<Self, StartError> {
        let clock = Arc::new(Clock::default());
        let runs = Arc::clone(&clock);
        let thread = thread::Builder::new()
            .name("sr-timer".to_string())
            .spawn(move || runs.run())
            .map_err(StartError::Thread)?;
        Ok(Self {
            clock,
            thread: Some(thread),
        })
    }
}

impl Timer for ThreadTimer {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, deadline: Instant) -> BoxFuture<()> {
        self.clock.sleep_until(deadline)
    }
}

impl Drop for ThreadTimer {
    fn drop(&mut self) {
        let (thread, woken) = {
            let mut alarms = lock(&self.clock.alarms);
            alarms.stopped = true;
            let woken: Vec<Waker> = std::mem::take(&mut alarms.sleepers).into_values().collect();
            (alarms.waker_thread.take(), woken)
        };
        // a thread that has not named itself yet reads `stopped` before it parks
        if let Some(thread) = thread {
            thread.unpark();
        }
        wake_all(woken);
        if let Some(thread) = self.thread.take() {
            join(thread);
        }
    }
}

impl fmt::Debug for ThreadTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThreadTimer").finish_non_exhaustive()
    }
}
