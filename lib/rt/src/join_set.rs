//! Tasks that are owned and joined together.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::{poll_fn, Future};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::executor::Handle;
use crate::std_compat::lock;
use crate::task::{AbortHandle, JoinError, JoinHandle, TaskId};

/// The tasks of a set that have ended, in the order they did.
#[derive(Default)]
struct Ended {
    ids: VecDeque<TaskId>,
    waker: Option<Waker>,
}

fn tell(ended: &Mutex<Ended>, id: TaskId) {
    let waker = {
        let mut ended = lock(ended);
        ended.ids.push_back(id);
        ended.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

/// Owns tasks and hands out their results as they end. Dropping the set aborts them all.
pub struct JoinSet<T> {
    handle: Handle,
    tasks: BTreeMap<TaskId, JoinHandle<T>>,
    ended: Arc<Mutex<Ended>>,
}

impl<T: Send + 'static> JoinSet<T> {
    /// An empty set that spawns through `handle`.
    #[must_use]
    pub fn new(handle: &Handle) -> Self {
        Self {
            handle: handle.clone(),
            tasks: BTreeMap::new(),
            ended: Arc::default(),
        }
    }

    /// Starts a task that the set owns.
    pub fn spawn<F>(&mut self, future: F) -> AbortHandle
    where
        F: Future<Output = T> + Send + 'static,
    {
        let ended = Arc::clone(&self.ended);
        let task = self
            .handle
            .spawn_then(future, move |id| Box::new(move || tell(&ended, id)));
        let abort = task.abort_handle();
        self.tasks.insert(task.id(), task);
        abort
    }

    /// The result of the next task that ends, `None` once the set is empty. Dropping the wait loses nothing.
    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        let ended = self.join_next_with_id().await?;
        Some(ended.map(|(_, output)| output))
    }

    /// As [`Self::join_next`], with the id of the task.
    pub async fn join_next_with_id(&mut self) -> Option<Result<(TaskId, T), JoinError>> {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<(TaskId, T), JoinError>>> {
        if self.tasks.is_empty() {
            return Poll::Ready(None);
        }
        let id = {
            let mut ended = lock(&self.ended);
            let id = ended.ids.pop_front();
            if id.is_none() {
                ended.waker = Some(cx.waker().clone());
            }
            id
        };
        // an id is told only after its task has finished, so the output is there unless it was cancelled
        match id.and_then(|id| self.tasks.remove(&id)) {
            Some(task) => {
                let id = task.id();
                Poll::Ready(Some(task.take_output().map(|output| (id, output))))
            }
            None => Poll::Pending,
        }
    }

    /// Cancels every task. Each is still handed out by [`Self::join_next`].
    pub fn abort_all(&self) {
        for task in self.tasks.values() {
            task.abort();
        }
    }

    /// Tasks not handed out yet.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Whether no task is left to hand out.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }
}

impl<T> fmt::Debug for JoinSet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinSet")
            .field("len", &self.tasks.len())
            .finish_non_exhaustive()
    }
}
