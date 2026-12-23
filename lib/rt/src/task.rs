//! One task: its future, its state, and the handles that own it.

use std::cell::Cell as ThreadSlot;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};

use crate::executor::Shared;
use crate::future::BoxFuture;
use crate::std_compat::lock;

/// Names a task for as long as its runtime lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(u64);

impl TaskId {
    pub(crate) const fn new(number: u64) -> Self {
        Self(number)
    }

    /// The number behind the id, for a key of another type.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

// The one piece of state that is not handed down: callers ask who they are where they hold no handle, as with tokio.
// A thread local holds it, so nothing is shared between threads or runtimes.
std::thread_local! {
    static CURRENT: ThreadSlot<Option<TaskId>> = const { ThreadSlot::new(None) };
}

/// The task that the calling code runs in: while it is polled or its future is dropped, and in a blocking job. `None`
/// elsewhere, in [`block_on`](crate::block_on) too.
#[must_use]
pub fn try_id() -> Option<TaskId> {
    CURRENT.try_with(ThreadSlot::get).ok().flatten()
}

/// Runs `body` as the task `id`.
pub(crate) fn within<R>(id: TaskId, body: impl FnOnce() -> R) -> R {
    let before = CURRENT.try_with(|current| current.replace(Some(id)));
    let output = body();
    if let Ok(before) = before {
        // the thread local is alive, or the replace above would have failed
        let _restored = CURRENT.try_with(|current| current.set(before));
    }
    output
}

/// The task was cancelled: it was aborted, or its runtime shut down, before it returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JoinError {
    id: TaskId,
}

impl JoinError {
    /// The task that was cancelled.
    #[must_use]
    pub const fn id(&self) -> TaskId {
        self.id
    }

    /// Always true: a task that panics ends the process, so cancelling is the one way it can fail.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        true
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the task was cancelled")
    }
}

impl std::error::Error for JoinError {}

/// Run once, after the future of a task is gone.
pub(crate) type Finish = Box<dyn FnOnce() + Send>;

enum Run {
    /// Waits for a wake.
    Idle(BoxFuture<()>),
    /// In the run queue.
    Queued {
        future: BoxFuture<()>,
        aborted: bool,
    },
    /// A worker is polling it and holds the future.
    Running { woken: bool, aborted: bool },
    /// The future is gone or about to be dropped.
    Done,
}

struct Slot {
    run: Run,
    finish: Option<Finish>,
}

pub(crate) struct Task {
    id: TaskId,
    shared: Weak<Shared>,
    /// Locked before the run queue, never after it, so that a task that left `Idle` is in the queue for whoever
    /// locks its slot next.
    slot: Mutex<Slot>,
}

impl Task {
    pub(crate) fn new(
        id: TaskId,
        shared: Weak<Shared>,
        future: BoxFuture<()>,
        finish: Finish,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            shared,
            slot: Mutex::new(Slot {
                run: Run::Queued {
                    future,
                    aborted: false,
                },
                finish: Some(finish),
            }),
        })
    }

    pub(crate) const fn id(&self) -> TaskId {
        self.id
    }

    fn schedule(self: &Arc<Self>) {
        if let Some(shared) = self.shared.upgrade() {
            shared.push(Arc::clone(self));
        }
    }

    pub(crate) fn abort(self: &Arc<Self>) {
        // the future is dropped by a worker, so that no destructor runs under a lock of the caller
        let mut slot = lock(&self.slot);
        match std::mem::replace(&mut slot.run, Run::Done) {
            Run::Idle(future) => {
                slot.run = Run::Queued {
                    future,
                    aborted: true,
                };
                self.schedule();
            }
            Run::Queued { future, .. } => {
                slot.run = Run::Queued {
                    future,
                    aborted: true,
                };
            }
            Run::Running { woken, .. } => {
                slot.run = Run::Running {
                    woken,
                    aborted: true,
                };
            }
            Run::Done => {}
        }
    }

    /// Polls a task taken from the run queue once, or drops it if it was aborted.
    pub(crate) fn run(self: Arc<Self>) {
        let Some(mut future) = self.start() else {
            return;
        };
        let waker = Waker::from(Arc::clone(&self));
        let polled = within(self.id, || {
            future.as_mut().poll(&mut Context::from_waker(&waker))
        });
        let mut slot = lock(&self.slot);
        let (woken, aborted) = match slot.run {
            Run::Running { woken, aborted } => (woken, aborted),
            Run::Idle(_) | Run::Queued { .. } | Run::Done => (false, true),
        };
        if polled.is_ready() || aborted {
            slot.run = Run::Done;
            drop(slot);
            self.complete(future);
        } else if woken {
            slot.run = Run::Queued {
                future,
                aborted: false,
            };
            self.schedule();
        } else {
            slot.run = Run::Idle(future);
        }
    }

    fn start(&self) -> Option<BoxFuture<()>> {
        let mut slot = lock(&self.slot);
        match std::mem::replace(&mut slot.run, Run::Done) {
            Run::Queued {
                future,
                aborted: false,
            } => {
                slot.run = Run::Running {
                    woken: false,
                    aborted: false,
                };
                Some(future)
            }
            Run::Queued {
                future,
                aborted: true,
            } => {
                drop(slot);
                self.complete(future);
                None
            }
            other => {
                slot.run = other;
                None
            }
        }
    }

    /// Ends a task that never reached the run queue.
    pub(crate) fn cancel_unqueued(&self) {
        let mut slot = lock(&self.slot);
        let run = std::mem::replace(&mut slot.run, Run::Done);
        drop(slot);
        if let Run::Queued { future, .. } = run {
            self.complete(future);
        }
    }

    /// The order matters: whoever sees the task finished sees its destructors run and the counts updated.
    fn complete(&self, future: BoxFuture<()>) {
        within(self.id, || drop(future));
        if let Some(shared) = self.shared.upgrade() {
            shared.forget(self.id);
        }
        let finish = lock(&self.slot).finish.take();
        if let Some(finish) = finish {
            finish();
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut slot = lock(&self.slot);
        match std::mem::replace(&mut slot.run, Run::Done) {
            Run::Idle(future) => {
                slot.run = Run::Queued {
                    future,
                    aborted: false,
                };
                self.schedule();
            }
            Run::Running { aborted, .. } => {
                slot.run = Run::Running {
                    woken: true,
                    aborted,
                };
            }
            other @ (Run::Queued { .. } | Run::Done) => slot.run = other,
        }
    }
}

struct Outcome<T> {
    output: Option<T>,
    done: bool,
    waker: Option<Waker>,
}

/// Where a task leaves what it returned.
pub(crate) struct Cell<T>(Mutex<Outcome<T>>);

impl<T> Cell<T> {
    pub(crate) fn new() -> Self {
        Self(Mutex::new(Outcome {
            output: None,
            done: false,
            waker: None,
        }))
    }

    pub(crate) fn set(&self, output: T) {
        lock(&self.0).output = Some(output);
    }

    /// The task is over: with an output, or cancelled.
    pub(crate) fn seal(&self) {
        let waker = {
            let mut outcome = lock(&self.0);
            outcome.done = true;
            outcome.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Aborts a task without owning its output.
#[derive(Clone)]
pub struct AbortHandle(Arc<Task>);

impl AbortHandle {
    /// Cancels the task. It is not polled again, and a worker drops its future.
    pub fn abort(&self) {
        self.0.abort();
    }

    /// The task this handle aborts.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.0.id()
    }
}

impl fmt::Debug for AbortHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AbortHandle").field(&self.id()).finish()
    }
}

/// The owner of a task. Awaiting it gives the output, and dropping it aborts the task.
///
/// Awaiting fails with [`JoinError`] if the task was cancelled; its future is dropped by then.
#[must_use = "dropping the handle aborts the task"]
pub struct JoinHandle<T> {
    task: Arc<Task>,
    cell: Arc<Cell<T>>,
}

impl<T> JoinHandle<T> {
    pub(crate) const fn new(task: Arc<Task>, cell: Arc<Cell<T>>) -> Self {
        Self { task, cell }
    }

    /// The task this handle owns.
    #[must_use]
    pub fn id(&self) -> TaskId {
        self.task.id()
    }

    /// Cancels the task. It is not polled again, and a worker drops its future.
    pub fn abort(&self) {
        self.task.abort();
    }

    /// A handle that aborts the same task.
    #[must_use]
    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle(Arc::clone(&self.task))
    }

    /// The output of a finished task.
    pub(crate) fn take_output(&self) -> Result<T, JoinError> {
        let id = self.task.id();
        lock(&self.cell.0).output.take().ok_or(JoinError { id })
    }

    /// Whether the task has ended and its future is dropped.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        lock(&self.cell.0).done
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let id = self.task.id();
        let mut outcome = lock(&self.cell.0);
        if outcome.done {
            return Poll::Ready(outcome.output.take().ok_or(JoinError { id }));
        }
        outcome.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("JoinHandle").field(&self.id()).finish()
    }
}
