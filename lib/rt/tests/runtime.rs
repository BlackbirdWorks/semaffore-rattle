#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::{pending, poll_fn};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::task::Poll;
use std::time::Duration;

use common::Drops;
use sr_rt::{block_on, yield_now, Config, Runtime};

const LONG: Duration = Duration::from_secs(600);

#[test]
fn block_on_returns_the_output() {
    assert_eq!(block_on(async { 7 }), 7);
    let runtime = Runtime::new(2).unwrap();
    assert_eq!(runtime.block_on(async { 8 }), 8);
}

#[test]
fn block_on_sleeps_until_woken_from_another_thread() {
    let mut threads = Vec::new();
    let value = block_on(poll_fn(|cx| {
        if threads.is_empty() {
            let waker = cx.waker().clone();
            threads.push(std::thread::spawn(move || waker.wake()));
            Poll::Pending
        } else {
            Poll::Ready(3)
        }
    }));
    assert_eq!(value, 3);
    for thread in threads {
        thread.join().unwrap();
    }
}

#[test]
fn spawned_tasks_return_their_output() {
    let runtime = Runtime::new(4).unwrap();
    assert_eq!(runtime.workers(), 4);
    let handle = runtime.handle();
    let total = runtime.block_on(async {
        let tasks: Vec<_> = (0..1000_u64)
            .map(|n| handle.spawn(async move { n }))
            .collect();
        let mut total = 0;
        for task in tasks {
            total += task.await.unwrap();
        }
        total
    });
    assert_eq!(total, 499_500);
    assert_eq!(runtime.alive_tasks(), 0);
    assert_eq!(runtime.queue_depth(), 0);
}

#[test]
fn a_task_can_spawn_and_await_a_task() {
    let runtime = Runtime::new(1).unwrap();
    let handle = runtime.handle();
    let inner = handle.clone();
    let outer = handle.spawn(async move { inner.spawn(async { 5 }).await.unwrap() + 1 });
    assert_eq!(runtime.block_on(outer).unwrap(), 6);
}

#[test]
fn yields_do_not_lose_wakes_under_contention() {
    let runtime = Runtime::new(4).unwrap();
    let handle = runtime.handle();
    let count = Arc::new(AtomicUsize::new(0));
    let tasks: Vec<_> = (0..64)
        .map(|_| {
            let count = Arc::clone(&count);
            handle.spawn(async move {
                for _ in 0..500 {
                    count.fetch_add(1, Ordering::SeqCst);
                    yield_now().await;
                }
            })
        })
        .collect();
    runtime.block_on(async {
        for task in tasks {
            task.await.unwrap();
        }
    });
    assert_eq!(count.load(Ordering::SeqCst), 32_000);
}

#[test]
fn a_wake_from_outside_resumes_a_parked_task() {
    let runtime = Runtime::new(2).unwrap();
    let (send, receive) = mpsc::channel();
    let woken = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&woken);
    let task = runtime.spawn(poll_fn(move |cx| {
        if flag.load(Ordering::SeqCst) == 1 {
            Poll::Ready(())
        } else {
            send.send(cx.waker().clone()).unwrap();
            Poll::Pending
        }
    }));
    let waker = receive.recv().unwrap();
    assert!(!task.is_finished());
    woken.store(1, Ordering::SeqCst);
    waker.wake();
    runtime.block_on(task).unwrap();
}

/// A task that parks forever and tells when it has.
fn parked(runtime: &Runtime, drops: &Drops) -> sr_rt::JoinHandle<()> {
    let (send, receive) = mpsc::channel();
    let token = drops.token();
    let task = runtime.spawn(async move {
        let _token = token;
        send.send(()).unwrap();
        pending::<()>().await;
    });
    receive.recv().unwrap();
    task
}

#[test]
fn abort_drops_the_future_and_the_handle_reports_cancelled() {
    let runtime = Runtime::new(2).unwrap();
    let drops = Drops::new();
    let task = parked(&runtime, &drops);
    task.abort();
    let id = task.id();
    let error = runtime.block_on(task).unwrap_err();
    assert_eq!(error.id(), id);
    assert_eq!(drops.live(), 0);
    assert_eq!(runtime.alive_tasks(), 0);
}

#[test]
fn an_abort_handle_aborts() {
    let runtime = Runtime::new(1).unwrap();
    let drops = Drops::new();
    let task = parked(&runtime, &drops);
    let abort = task.abort_handle();
    assert_eq!(abort.id(), task.id());
    abort.clone().abort();
    assert!(runtime.block_on(task).is_err());
}

#[test]
fn dropping_the_handle_aborts_the_task() {
    let runtime = Runtime::new(2).unwrap();
    let drops = Drops::new();
    drop(parked(&runtime, &drops));
    drops.wait(1);
    assert_eq!(drops.live(), 0);
}

#[test]
fn a_task_aborted_while_running_is_not_polled_again() {
    let runtime = Runtime::new(1).unwrap();
    let drops = Drops::new();
    let token = drops.token();
    let polls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&polls);
    let (entered, in_poll) = mpsc::channel();
    let (release, resume) = mpsc::channel::<()>();
    let task = runtime.spawn(poll_fn(move |cx| -> Poll<()> {
        let _keep = &token;
        counted.fetch_add(1, Ordering::SeqCst);
        cx.waker().wake_by_ref();
        entered.send(()).unwrap();
        resume.recv().unwrap();
        Poll::Pending
    }));
    in_poll.recv().unwrap();
    task.abort();
    release.send(()).unwrap();
    assert!(runtime.block_on(task).is_err());
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(drops.live(), 0);
}

#[test]
fn an_abort_after_the_end_keeps_the_output() {
    let runtime = Runtime::new(1).unwrap();
    let task = runtime.spawn(async { 9 });
    let watch = runtime.spawn(async {});
    runtime.block_on(watch).unwrap();
    task.abort();
    assert!(task.is_finished());
    assert_eq!(runtime.block_on(task).unwrap(), 9);
}

#[test]
fn metrics_count_waiting_and_queued_tasks() {
    let runtime = Runtime::new(1).unwrap();
    let (entered, running) = mpsc::channel();
    let (release, resume) = mpsc::channel::<()>();
    let busy = runtime.spawn(async move {
        entered.send(()).unwrap();
        resume.recv().unwrap();
    });
    running.recv().unwrap();
    let queued: Vec<_> = (0..3).map(|_| runtime.spawn(async {})).collect();
    assert_eq!(runtime.queue_depth(), 3);
    assert_eq!(runtime.alive_tasks(), 4);
    release.send(()).unwrap();
    runtime.block_on(async {
        busy.await.unwrap();
        for task in queued {
            task.await.unwrap();
        }
    });
    assert_eq!(runtime.alive_tasks(), 0);
}

#[test]
fn shutdown_drops_every_task_and_joins_the_threads() {
    let mut runtime = Runtime::new(4).unwrap();
    let drops = Drops::new();
    let tasks: Vec<_> = (0..200).map(|_| parked(&runtime, &drops)).collect();
    let report = runtime.shutdown(LONG);
    assert_eq!(report.alive_tasks, 0);
    assert_eq!(report.stuck_threads, 0);
    assert!(report.is_clean());
    assert_eq!(drops.live(), 0);
    for task in tasks {
        assert!(block_on(task).is_err());
    }
}

#[test]
fn a_spawn_after_shutdown_is_cancelled_at_once() {
    let mut runtime = Runtime::new(1).unwrap();
    let handle = runtime.handle();
    assert!(runtime.shutdown(LONG).is_clean());
    let drops = Drops::new();
    let token = drops.token();
    let task = handle.spawn(async move { drop(token) });
    assert!(task.is_finished());
    assert_eq!(drops.live(), 0);
    assert!(block_on(task).is_err());
}

#[test]
fn shutdown_reports_a_stuck_thread_and_a_later_call_joins_it() {
    let mut runtime = Runtime::new(2).unwrap();
    let (entered, running) = mpsc::channel();
    let (release, resume) = mpsc::channel::<()>();
    let task = runtime.spawn(async move {
        entered.send(()).unwrap();
        resume.recv().unwrap();
    });
    running.recv().unwrap();
    let report = runtime.shutdown(Duration::ZERO);
    assert_eq!(report.alive_tasks, 1);
    assert!(report.stuck_threads >= 1);
    assert!(!report.is_clean());
    release.send(()).unwrap();
    assert!(runtime.shutdown(LONG).is_clean());
    drop(task);
}

#[test]
fn a_task_holding_the_runtime_handle_is_freed_by_drop_of_the_runtime() {
    let drops = Drops::new();
    {
        let runtime = Runtime::with_config(Config::new(2)).unwrap();
        let handle = runtime.handle();
        let token = drops.token();
        let _task = runtime.spawn(async move {
            let _keep = (token, handle);
            pending::<()>().await;
        });
    }
    assert_eq!(drops.live(), 0);
}

#[test]
fn a_runtime_with_no_workers_gets_one() {
    let runtime = Runtime::new(0).unwrap();
    assert_eq!(runtime.workers(), 1);
}
