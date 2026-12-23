#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::time::Duration;

use common::Drops;
use sr_rt::{Config, JoinHandle, Runtime};

const LONG: Duration = Duration::from_secs(600);
/// Fails a test that would hang.
const PATIENCE: Duration = Duration::from_secs(60);

fn small() -> Runtime {
    Runtime::with_config(Config::new(1).blocking_threads(1).blocking_queue(1)).unwrap()
}

/// Occupies the only blocking thread until the sender is used.
fn occupy(runtime: &Runtime) -> (Sender<()>, JoinHandle<()>) {
    let (entered, running) = channel();
    let (release, resume) = channel::<()>();
    let task = runtime.handle().spawn_blocking(move || {
        entered.send(()).unwrap();
        resume.recv().unwrap();
    });
    running.recv().unwrap();
    (release, task)
}

/// Returns once the tasks that were ready before it have been polled, given one worker.
fn settle(runtime: &Runtime) {
    runtime.block_on(runtime.spawn(async {})).unwrap();
}

#[test]
fn a_blocking_job_returns_its_value_off_the_workers() {
    let runtime = Runtime::new(1).unwrap();
    let task = runtime
        .handle()
        .spawn_blocking(|| std::thread::current().name().map(str::to_string));
    assert_eq!(
        runtime.block_on(task).unwrap().as_deref(),
        Some("sr-blocking")
    );
    assert_eq!(runtime.alive_tasks(), 0);
}

#[test]
fn the_queue_is_bounded_and_the_rest_wait() {
    let runtime = small();
    let (release, first) = occupy(&runtime);
    let ran = Arc::new(AtomicUsize::new(0));
    let rest: Vec<_> = (0..5)
        .map(|_| {
            let ran = Arc::clone(&ran);
            runtime
                .handle()
                .spawn_blocking(move || ran.fetch_add(1, Ordering::SeqCst))
        })
        .collect();
    settle(&runtime);
    assert_eq!(runtime.blocking_queue_depth(), 1);
    release.send(()).unwrap();
    runtime.block_on(async {
        first.await.unwrap();
        for (order, task) in rest.into_iter().enumerate() {
            assert_eq!(task.await.unwrap(), order, "jobs run in the order given");
        }
    });
    assert_eq!(ran.load(Ordering::SeqCst), 5);
}

#[test]
fn an_aborted_job_that_has_not_started_never_runs() {
    let runtime = small();
    let (release, first) = occupy(&runtime);
    let drops = Drops::new();
    let ran = Arc::new(AtomicUsize::new(0));
    let tasks: Vec<_> = (0..3)
        .map(|_| {
            let (token, ran) = (drops.token(), Arc::clone(&ran));
            runtime.handle().spawn_blocking(move || {
                drop(token);
                ran.fetch_add(1, Ordering::SeqCst);
            })
        })
        .collect();
    settle(&runtime);
    drop(tasks);
    settle(&runtime);
    release.send(()).unwrap();
    runtime.block_on(first).unwrap();
    drops.wait(3);
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}

#[test]
fn shutdown_drops_queued_jobs_and_waits_for_the_running_one() {
    let mut runtime = small();
    let (release, first) = occupy(&runtime);
    let drops = Drops::new();
    let tasks: Vec<_> = (0..3)
        .map(|_| {
            let token = drops.token();
            runtime.handle().spawn_blocking(move || drop(token))
        })
        .collect();
    settle(&runtime);
    // with no time to wait, the aborted tasks may still be on their way out
    let report = runtime.shutdown(Duration::ZERO);
    assert!(report.stuck_threads >= 1);
    release.send(()).unwrap();
    assert!(runtime.shutdown(LONG).is_clean());
    assert_eq!(drops.live(), 0);
    drop((first, tasks));
}

#[test]
fn a_job_with_a_free_place_starts_while_every_worker_is_busy() {
    let runtime = Runtime::new(1).unwrap();
    let handle = runtime.handle();
    let value = runtime.spawn(async move {
        let (entered, running) = channel();
        let job = handle.spawn_blocking(move || entered.send(6).unwrap());
        // the one worker is held here, so the job cannot depend on it to start
        let value = running.recv_timeout(PATIENCE).unwrap();
        job.await.unwrap();
        value
    });
    assert_eq!(runtime.block_on(value).unwrap(), 6);
}
