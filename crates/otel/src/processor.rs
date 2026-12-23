//! The batch span processor of the SDK: a bounded queue that drops when full, one export task that sends every five
//! seconds or as soon as a batch is full, and a bounded flush at shutdown.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sr_rt::{race2, sleep, timeout, Handle, JoinHandle, Notify, Timer};

use crate::export::{SpanData, SpanExport};
use crate::settings::SdkSettings;

struct Shared {
    queue: Mutex<VecDeque<SpanData>>,
    wake: Notify,
    stopping: AtomicBool,
    dropped: AtomicU64,
    max_queue: usize,
    max_batch: usize,
}

impl Shared {
    fn queued(&self) -> usize {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    fn take(&self, limit: usize) -> Vec<SpanData> {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        let count = limit.min(queue.len());
        queue.drain(..count).collect()
    }

    /// Send what is queued now, in batches.
    async fn drain(&self, exporter: &dyn SpanExport) {
        let mut left = self.queued();
        while left > 0 {
            let batch = self.take(self.max_batch.min(left));
            if batch.is_empty() {
                return;
            }
            left = left.saturating_sub(batch.len());
            // the exporter tells its own state
            let _told = exporter.export(batch).await;
        }
    }
}

async fn run(
    shared: Arc<Shared>,
    exporter: Arc<dyn SpanExport>,
    timer: Arc<dyn Timer>,
    delay: Duration,
) {
    let mut last = timer.now();
    loop {
        let since = timer.now().saturating_duration_since(last);
        let remaining = delay.checked_sub(since).unwrap_or(delay);
        let _woken_or_due = race2(shared.wake.notified(), sleep(&*timer, remaining)).await;
        let stopping = shared.stopping.load(Ordering::Acquire);
        let due = timer.now().saturating_duration_since(last) >= delay;
        if stopping || due || shared.queued() >= shared.max_batch {
            last = timer.now();
            shared.drain(&*exporter).await;
        }
        if stopping {
            return;
        }
    }
}

pub(crate) struct Batch {
    shared: Arc<Shared>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Batch {
    pub(crate) fn start(
        handle: &Handle,
        timer: Arc<dyn Timer>,
        exporter: Arc<dyn SpanExport>,
        settings: &SdkSettings,
    ) -> Self {
        let shared = Arc::new(Shared {
            queue: Mutex::default(),
            wake: Notify::new(),
            stopping: AtomicBool::new(false),
            dropped: AtomicU64::new(0),
            max_queue: settings.max_queue_size(),
            max_batch: settings.max_export_batch_size(),
        });
        let task = handle.spawn(run(
            Arc::clone(&shared),
            exporter,
            timer,
            settings.schedule_delay(),
        ));
        Self {
            shared,
            task: Mutex::new(Some(task)),
        }
    }

    pub(crate) fn push(&self, span: SpanData) {
        if self.shared.stopping.load(Ordering::Acquire) {
            return;
        }
        let full = {
            let mut queue = self
                .shared
                .queue
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if queue.len() >= self.shared.max_queue {
                self.shared.dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
            queue.push_back(span);
            queue.len() >= self.shared.max_batch
        };
        if full {
            self.shared.wake.notify_one();
        }
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Flush and end the task within `bound`; `None` when it was already shut down, `false` when the time ran out (the
    /// task is then aborted, as its handle is dropped).
    pub(crate) async fn shutdown(&self, timer: &dyn Timer, bound: Duration) -> Option<bool> {
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()?;
        self.shared.stopping.store(true, Ordering::Release);
        self.shared.wake.notify_one();
        Some(matches!(timeout(timer, bound, task).await, Ok(Ok(()))))
    }
}
