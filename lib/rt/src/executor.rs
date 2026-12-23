//! The run queue, the worker threads and their shutdown.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use crate::blocking::Pool;
use crate::reactor::Reactor;
use crate::std_compat::{join, lock, wait};
use crate::task::{Cell, Finish, JoinHandle, Task, TaskId};

struct Inner {
    queue: VecDeque<Arc<Task>>,
    /// Every task that has not ended. It owns the ones that wait, whoever holds their wakers.
    tasks: BTreeMap<TaskId, Arc<Task>>,
    /// No task is taken any more.
    closing: bool,
    /// The workers end once the queue is empty.
    stopped: bool,
}

pub(crate) struct Shared {
    inner: Mutex<Inner>,
    work: Condvar,
    next_id: AtomicU64,
    workers: usize,
    pool: Arc<Pool>,
    reactor: Arc<Reactor>,
    /// Threads of the runtime that have not ended.
    running: AtomicUsize,
    /// The thread that waits in `shutdown`.
    joiner: Mutex<Option<Thread>>,
}

impl Shared {
    pub(crate) fn push(&self, task: Arc<Task>) {
        lock(&self.inner).queue.push_back(task);
        self.work.notify_one();
    }

    pub(crate) fn forget(&self, id: TaskId) {
        let task = lock(&self.inner).tasks.remove(&id);
        drop(task);
    }

    fn work_loop(&self) {
        loop {
            let task = {
                let mut inner = lock(&self.inner);
                loop {
                    if let Some(task) = inner.queue.pop_front() {
                        break task;
                    }
                    if inner.stopped {
                        return;
                    }
                    inner = wait(&self.work, inner);
                }
            };
            task.run();
        }
    }
}

/// Spawns on a runtime and reads its counts. It keeps no thread alive.
#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
}

impl Handle {
    pub(crate) fn pool(&self) -> &Arc<Pool> {
        &self.shared.pool
    }

    pub(crate) fn reactor(&self) -> &Arc<Reactor> {
        &self.shared.reactor
    }

    /// Descriptors that the reactor watches.
    #[must_use]
    pub fn registered_fds(&self) -> usize {
        self.shared.reactor.registered()
    }

    /// Times that the reactor's wait has ended.
    #[must_use]
    pub fn reactor_wakeups(&self) -> u64 {
        self.shared.reactor.wakeups()
    }

    /// Starts a task. After a shutdown the future is dropped at once and the handle reports it cancelled.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_then(future, |_| Box::new(|| {}))
    }

    /// `then` makes what runs after the handle of the task reads as finished.
    pub(crate) fn spawn_then<F>(
        &self,
        future: F,
        then: impl FnOnce(TaskId) -> Finish,
    ) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_as(self.reserve_id(), future, then)
    }

    /// An id for a task that is spawned later.
    pub(crate) fn reserve_id(&self) -> TaskId {
        TaskId::new(self.shared.next_id.fetch_add(1, Ordering::Relaxed))
    }

    /// As `spawn_then`, under an id that was reserved.
    pub(crate) fn spawn_as<F>(
        &self,
        id: TaskId,
        future: F,
        then: impl FnOnce(TaskId) -> Finish,
    ) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let cell = Arc::new(Cell::new());
        let output = Arc::clone(&cell);
        let sealed = Arc::clone(&cell);
        let then = then(id);
        let task = Task::new(
            id,
            Arc::downgrade(&self.shared),
            Box::pin(deliver(future, output)),
            Box::new(move || {
                sealed.seal();
                then();
            }),
        );
        let mut inner = lock(&self.shared.inner);
        if inner.closing {
            drop(inner);
            task.cancel_unqueued();
        } else {
            inner.tasks.insert(id, Arc::clone(&task));
            inner.queue.push_back(Arc::clone(&task));
            drop(inner);
            self.shared.work.notify_one();
        }
        JoinHandle::new(task, cell)
    }

    /// Tasks that have not ended.
    #[must_use]
    pub fn alive_tasks(&self) -> usize {
        lock(&self.shared.inner).tasks.len()
    }

    /// Tasks that are ready and wait for a worker.
    #[must_use]
    pub fn queue_depth(&self) -> usize {
        lock(&self.shared.inner).queue.len()
    }

    /// Worker threads of the runtime.
    #[must_use]
    pub fn workers(&self) -> usize {
        self.shared.workers
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").finish_non_exhaustive()
    }
}

/// The sizes of a runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    workers: usize,
    blocking_threads: usize,
    blocking_queue: usize,
}

impl Config {
    /// `workers` threads that poll tasks, at least one, 4 blocking threads and a blocking queue of 64.
    #[must_use]
    pub fn new(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            blocking_threads: 4,
            blocking_queue: 64,
        }
    }

    /// The threads that run blocking jobs, at least one.
    #[must_use]
    pub fn blocking_threads(mut self, threads: usize) -> Self {
        self.blocking_threads = threads.max(1);
        self
    }

    /// The blocking jobs that may wait for a thread, at least one.
    #[must_use]
    pub fn blocking_queue(mut self, jobs: usize) -> Self {
        self.blocking_queue = jobs.max(1);
        self
    }
}

/// The runtime could not be started.
#[derive(Debug)]
pub enum StartError {
    /// The system refused a thread.
    Thread(std::io::Error),
    /// The system refused what the reactor waits on.
    Reactor(std::io::Error),
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Thread(error) => write!(f, "a thread of the runtime did not start: {error}"),
            Self::Reactor(error) => write!(f, "the reactor did not start: {error}"),
        }
    }
}

impl std::error::Error for StartError {}

/// What a shutdown left behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownReport {
    /// Tasks whose future is not dropped.
    pub alive_tasks: usize,
    /// Threads that did not end in time. They are still owned by the runtime.
    pub stuck_threads: usize,
    /// The shutdown was asked for on a thread of the runtime itself, which it cannot wait for.
    pub on_own_thread: bool,
}

impl ShutdownReport {
    /// Every task ended and every thread was joined.
    #[must_use]
    pub const fn is_clean(&self) -> bool {
        self.alive_tasks == 0 && self.stuck_threads == 0 && !self.on_own_thread
    }
}

struct Worker {
    ended: Arc<AtomicBool>,
    thread: thread::JoinHandle<()>,
}

/// Marks its thread as ended when dropped, at the end of the thread.
struct Ending {
    ended: Arc<AtomicBool>,
    shared: Arc<Shared>,
}

impl Drop for Ending {
    fn drop(&mut self) {
        // Rattle aborts on a panic. Under cargo an unwinding task would leave its awaiters waiting for good.
        if thread::panicking() {
            std::process::abort();
        }
        self.ended.store(true, Ordering::Release);
        self.shared.running.fetch_sub(1, Ordering::AcqRel);
        if let Some(joiner) = lock(&self.shared.joiner).as_ref() {
            joiner.unpark();
        }
    }
}

/// Owns the threads that run tasks. Dropping it shuts it down and waits for every thread.
///
/// A task or blocking job of the runtime that drops it cannot wait for its own thread. The other threads are joined,
/// one line goes to the standard error, and the own thread ends by itself once the caller returns.
pub struct Runtime {
    handle: Handle,
    threads: Vec<Worker>,
}

impl Runtime {
    /// A runtime with `workers` worker threads.
    ///
    /// # Errors
    ///
    /// [`StartError::Thread`] if a thread cannot be started.
    pub fn new(workers: usize) -> Result<Self, StartError> {
        Self::with_config(Config::new(workers))
    }

    /// A runtime of the given sizes.
    ///
    /// # Errors
    ///
    /// [`StartError::Thread`] if a thread cannot be started.
    pub fn with_config(config: Config) -> Result<Self, StartError> {
        let (reactor, driver) = Reactor::new().map_err(StartError::Reactor)?;
        let shared = Arc::new(Shared {
            inner: Mutex::new(Inner {
                queue: VecDeque::new(),
                tasks: BTreeMap::new(),
                closing: false,
                stopped: false,
            }),
            work: Condvar::new(),
            next_id: AtomicU64::new(0),
            workers: config.workers,
            pool: Arc::new(Pool::new(config.blocking_queue)),
            reactor: Arc::clone(&reactor),
            running: AtomicUsize::new(0),
            joiner: Mutex::new(None),
        });
        let mut runtime = Self {
            handle: Handle { shared },
            threads: Vec::new(),
        };
        runtime.start("sr-reactor", move || reactor.run(&driver))?;
        for _ in 0..config.workers {
            let shared = Arc::clone(&runtime.handle.shared);
            runtime.start("sr-worker", move || shared.work_loop())?;
        }
        for _ in 0..config.blocking_threads {
            let pool = Arc::clone(runtime.handle.pool());
            runtime.start("sr-blocking", move || pool.work_loop())?;
        }
        Ok(runtime)
    }

    fn start(
        &mut self,
        name: &str,
        work: impl FnOnce() + Send + 'static,
    ) -> Result<(), StartError> {
        let ended = Arc::new(AtomicBool::new(false));
        let shared = Arc::clone(&self.handle.shared);
        shared.running.fetch_add(1, Ordering::AcqRel);
        let ending = Ending {
            ended: Arc::clone(&ended),
            shared,
        };
        let thread = thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                let _ending = ending;
                work();
            })
            .map_err(StartError::Thread)?;
        self.threads.push(Worker { ended, thread });
        Ok(())
    }

    /// A handle that tasks can keep to spawn more.
    #[must_use]
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }

    /// Starts a task, as [`Handle::spawn`].
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }

    /// Runs `future` on the calling thread while the workers run the tasks. A task must not call it: it would hold its
    /// worker.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        block_on(future)
    }

    /// Tasks that have not ended.
    #[must_use]
    pub fn alive_tasks(&self) -> usize {
        self.handle.alive_tasks()
    }

    /// Tasks that are ready and wait for a worker.
    #[must_use]
    pub fn queue_depth(&self) -> usize {
        self.handle.queue_depth()
    }

    /// Worker threads of the runtime.
    #[must_use]
    pub fn workers(&self) -> usize {
        self.handle.workers()
    }

    /// Jobs that wait in the queue for a blocking thread.
    #[must_use]
    pub fn blocking_queue_depth(&self) -> usize {
        self.handle.blocking_queue_depth()
    }

    /// Aborts every task, waits at most `timeout` for the threads to end and joins those that did.
    ///
    /// A thread is late only if a task or a blocking job does not return. Calling again waits for it again. Called on a
    /// thread of the runtime, it waits for the others and says so in the report.
    pub fn shutdown(&mut self, timeout: Duration) -> ShutdownReport {
        let shared = &self.handle.shared;
        let tasks: Vec<Arc<Task>> = {
            let mut inner = lock(&shared.inner);
            inner.closing = true;
            inner.tasks.values().map(Arc::clone).collect()
        };
        for task in &tasks {
            task.abort();
        }
        drop(tasks);
        lock(&shared.inner).stopped = true;
        shared.work.notify_all();
        shared.pool.stop();
        shared.reactor.stop();
        let on_own_thread = self.on_own_thread();
        self.wait_for_threads(usize::from(on_own_thread), timeout);
        self.join_ended();
        ShutdownReport {
            alive_tasks: self.alive_tasks(),
            stuck_threads: self.threads.len(),
            on_own_thread,
        }
    }

    fn on_own_thread(&self) -> bool {
        let current = thread::current().id();
        self.threads
            .iter()
            .any(|worker| worker.thread.thread().id() == current)
    }

    /// Waits until at most `left_running` threads have not ended.
    fn wait_for_threads(&self, left_running: usize, timeout: Duration) {
        let shared = &self.handle.shared;
        // set before the count is read, so a thread that ends after the read unparks us
        *lock(&shared.joiner) = Some(thread::current());
        let deadline = Instant::now().checked_add(timeout);
        while shared.running.load(Ordering::Acquire) > left_running {
            match deadline {
                None => thread::park(),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    thread::park_timeout(left);
                }
            }
        }
        *lock(&shared.joiner) = None;
    }

    fn join_ended(&mut self) {
        let (ended, running): (Vec<Worker>, Vec<Worker>) = std::mem::take(&mut self.threads)
            .into_iter()
            .partition(|worker| worker.ended.load(Ordering::Acquire));
        self.threads = running;
        for worker in ended {
            join(worker.thread);
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if self.shutdown(Duration::MAX).on_own_thread {
            // no logger reaches this far down, and a silent misuse would be worse
            eprintln!("a runtime was dropped by its own thread, which it cannot join");
        }
    }
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("workers", &self.workers())
            .finish_non_exhaustive()
    }
}

struct Signal {
    thread: Thread,
    woken: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

/// Runs `future` to its end on the calling thread, which sleeps while the future waits.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let signal = Arc::new(Signal {
        thread: thread::current(),
        woken: AtomicBool::new(true),
    });
    let waker = Waker::from(Arc::clone(&signal));
    let mut context = Context::from_waker(&waker);
    loop {
        // a park may end for no reason, or for an unpark that was meant for someone else
        if signal.woken.swap(false, Ordering::AcqRel) {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
        } else {
            thread::park();
        }
    }
}

async fn deliver<F>(future: F, output: Arc<Cell<F::Output>>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    output.set(future.await)
}
