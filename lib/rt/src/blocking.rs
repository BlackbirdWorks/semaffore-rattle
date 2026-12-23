//! The threads for work that blocks, fed by a bounded queue.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};

use crate::executor::Handle;
use crate::oneshot;
use crate::semaphore::Semaphore;
use crate::std_compat::{lock, wait};
use crate::task::JoinHandle;

type Job = Box<dyn FnOnce() + Send>;

struct Queue {
    jobs: VecDeque<Job>,
    stopped: bool,
}

pub(crate) struct Pool {
    queue: Mutex<Queue>,
    ready: Condvar,
    /// The free places in the queue.
    places: Arc<Semaphore>,
}

impl Pool {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(Queue {
                jobs: VecDeque::new(),
                stopped: false,
            }),
            ready: Condvar::new(),
            places: Arc::new(Semaphore::new(capacity)),
        }
    }

    fn push(&self, job: Job) {
        let mut queue = lock(&self.queue);
        if queue.stopped {
            drop(queue);
            drop(job);
            return;
        }
        queue.jobs.push_back(job);
        drop(queue);
        self.ready.notify_one();
    }

    pub(crate) fn work_loop(&self) {
        loop {
            let job = {
                let mut queue = lock(&self.queue);
                loop {
                    if let Some(job) = queue.jobs.pop_front() {
                        break job;
                    }
                    if queue.stopped {
                        return;
                    }
                    queue = wait(&self.ready, queue);
                }
            };
            job();
        }
    }

    /// Drops the queued jobs and ends the threads once they are idle.
    pub(crate) fn stop(&self) {
        let jobs = {
            let mut queue = lock(&self.queue);
            queue.stopped = true;
            std::mem::take(&mut queue.jobs)
        };
        self.ready.notify_all();
        self.places.close();
        drop(jobs);
    }

    pub(crate) fn depth(&self) -> usize {
        lock(&self.queue).jobs.len()
    }
}

impl Handle {
    /// Runs `job` on a blocking thread. While the queue is full the job waits its turn inside the returned task.
    ///
    /// Aborting a job that has not started drops it unrun. One that runs cannot be stopped: the handle reports it
    /// cancelled, and the runtime still joins its thread.
    pub fn spawn_blocking<T: Send + 'static>(
        &self,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> JoinHandle<T> {
        let pool = Arc::clone(self.pool());
        self.spawn(async move {
            if let Ok(place) = Arc::clone(&pool.places).acquire_owned().await {
                let (send, receive) = oneshot::channel();
                pool.push(Box::new(move || {
                    drop(place);
                    if !send.is_closed() {
                        // the task may have been aborted while the job ran
                        drop(send.send(job()));
                    }
                }));
                if let Ok(output) = receive.await {
                    return output;
                }
            }
            // only a shutdown drops a job, and it aborts this task first
            std::future::pending().await
        })
    }

    /// Jobs that wait in the queue for a blocking thread.
    #[must_use]
    pub fn blocking_queue_depth(&self) -> usize {
        self.pool().depth()
    }
}
