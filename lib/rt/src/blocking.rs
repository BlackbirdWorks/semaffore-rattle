//! The threads for work that blocks, fed by a bounded queue.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};

use crate::executor::Handle;
use crate::oneshot;
use crate::semaphore::{OwnedPermit, Semaphore};
use crate::std_compat::{lock, wait};
use crate::task::{within, JoinHandle};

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

    /// Queues `job`, which holds `place` until a thread takes it.
    fn push(&self, place: OwnedPermit, job: impl FnOnce() + Send + 'static) {
        let job: Job = Box::new(move || {
            drop(place);
            job();
        });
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

async fn output_of<T>(receive: oneshot::Receiver<T>) -> T {
    match receive.await {
        Ok(output) => output,
        // only a shutdown drops a job, and it aborts this task first
        Err(_) => std::future::pending().await,
    }
}

impl Handle {
    /// Runs `job` on a blocking thread. It is queued by this call if there is a place; while the queue is full it waits
    /// its turn inside the returned task.
    ///
    /// Aborting a job that has not started drops it unrun. One that runs cannot be stopped: the handle reports it
    /// cancelled, and the runtime still joins its thread.
    pub fn spawn_blocking<T: Send + 'static>(
        &self,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> JoinHandle<T> {
        let pool = Arc::clone(self.pool());
        let (send, receive) = oneshot::channel();
        // the job runs under the id of the handle, which is known before the task exists
        let id = self.reserve_id();
        let run = move || {
            // the task may have been aborted before or while the job ran
            if !send.is_closed() {
                drop(send.send(within(id, job)));
            }
        };
        match Arc::clone(&pool.places).try_acquire_owned() {
            Ok(place) => {
                pool.push(place, run);
                self.spawn_as(id, output_of(receive), |_| Box::new(|| {}))
            }
            Err(_) => {
                let waits = async move {
                    if let Ok(place) = Arc::clone(&pool.places).acquire_owned().await {
                        pool.push(place, run);
                    }
                    output_of(receive).await
                };
                self.spawn_as(id, waits, |_| Box::new(|| {}))
            }
        }
    }

    /// Jobs that wait in the queue for a blocking thread.
    #[must_use]
    pub fn blocking_queue_depth(&self) -> usize {
        self.pool().depth()
    }
}
