//! A CPU bound parse of a fetched document, run on the blocking threads so that the runtime keeps serving (in Go the
//! scheduler preempts the parsing goroutine).
//!
//! semaffore logs a panic of such a parse; here a panic aborts the process, so there is nothing to log or pass on.

use sr_rt::{Handle, JoinError, JoinHandle};

/// The one parse of a kind that a loader has running.
///
/// A blocking task cannot be stopped. A pass that is dropped (its bound, or a stop) leaves the task here: the next pass
/// waits for it and takes its result if it reads the same content, so a lane never has a second parse of a kind beside
/// it, and a parse longer than the bound of a pass still ends up served.
pub(super) struct Offload<K, T> {
    handle: Handle,
    running: Option<(K, JoinHandle<T>)>,
    started: usize,
}

impl<K: PartialEq, T: Send + 'static> Offload<K, T> {
    pub(super) fn new(handle: &Handle) -> Self {
        Self {
            handle: handle.clone(),
            running: None,
            started: 0,
        }
    }

    /// How many tasks were started: a result that is taken again starts none.
    pub(super) const fn started(&self) -> usize {
        self.started
    }

    /// The result of `job`, or of the task that already runs for `key`.
    pub(super) async fn run(&mut self, key: K, job: impl FnOnce() -> T + Send + 'static) -> T {
        if let Some((running, task)) = self.running.as_mut() {
            let same = *running == key;
            let ended = task.await;
            self.running = None;
            if same {
                return resume(ended).await;
            }
        }
        self.started = self.started.saturating_add(1);
        let task = self.handle.spawn_blocking(job);
        let (_, task) = self.running.insert((key, task));
        let ended = task.await;
        self.running = None;
        resume(ended).await
    }
}

/// Run `job` on a blocking thread and wait for it.
pub(super) async fn run_blocking<T: Send + 'static>(
    handle: &Handle,
    job: impl FnOnce() -> T + Send + 'static,
) -> T {
    resume(handle.spawn_blocking(job).await).await
}

async fn resume<T>(ended: Result<T, JoinError>) -> T {
    match ended {
        Ok(done) => done,
        // cancelled: only a runtime that shuts down does that, and it drops the caller too
        Err(_) => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sr_rt::Runtime;

    use super::Offload;

    /// A pass is dropped while its parse runs: the next pass takes that result and starts no second parse.
    #[test]
    fn the_parse_of_a_dropped_pass_is_taken_by_the_next_one() {
        let Ok(mut runtime) = Runtime::new(2) else {
            unreachable!("a runtime starts")
        };
        let handle = runtime.handle();
        runtime.block_on(async {
            let (release, held) = std::sync::mpsc::channel::<u8>();
            let mut offload: Offload<u8, u8> = Offload::new(&handle);
            sr_rt::race2(
                offload.run(1, move || held.recv().unwrap_or_default()),
                std::future::ready(()),
            )
            .await;
            assert_eq!(release.send(5), Ok(()), "the parse waits");
            assert_eq!(offload.run(1, || 7).await, 5, "the parse that was left");
            assert_eq!(offload.started(), 1, "no second parse");
            assert_eq!(offload.run(2, || 7).await, 7, "other content");
            assert_eq!(offload.started(), 2, "one parse for it");
        });
        assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
        runtime.shutdown(Duration::from_secs(30));
    }
}
