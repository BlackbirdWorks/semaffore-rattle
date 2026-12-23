#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::{pending, ready};
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;

use common::Manual;
use sr_rt::{
    block_on, now_or_never, oneshot, task, watch, Barrier, FuturesUnordered, OnceCell, Runtime,
};

const LONG: Duration = Duration::from_secs(60);

#[test]
fn a_task_knows_its_id_and_others_know_none() {
    let runtime = Runtime::new(2).unwrap();
    assert_eq!(task::try_id(), None, "outside a runtime");
    assert_eq!(runtime.block_on(async { task::try_id() }), None, "block_on");

    let first = runtime.spawn(async { task::try_id() });
    let second = runtime.spawn(async { task::try_id() });
    let ids = (first.id(), second.id());
    assert_eq!(block_on(first), Ok(Some(ids.0)), "first task");
    assert_eq!(block_on(second), Ok(Some(ids.1)), "second task");
    assert_ne!(ids.0, ids.1);

    let job = runtime.handle().spawn_blocking(task::try_id);
    let id = job.id();
    assert_eq!(block_on(job), Ok(Some(id)), "blocking job");
}

struct TellsId(mpsc::Sender<Option<task::TaskId>>);

impl Drop for TellsId {
    fn drop(&mut self) {
        self.0.send(task::try_id()).unwrap();
    }
}

#[test]
fn the_destructors_of_an_aborted_task_see_its_id() {
    let runtime = Runtime::new(1).unwrap();
    let (tell, told) = mpsc::channel();
    let guard = TellsId(tell);
    let handle = runtime.spawn(async move {
        let _guard = guard;
        pending::<()>().await;
    });
    let id = handle.id();
    handle.abort();
    assert_eq!(told.recv_timeout(LONG), Ok(Some(id)));
    let ended = block_on(handle);
    assert!(ended.is_err_and(|error| error.is_cancelled()));
}

#[test]
fn channels_of_the_same_origin_are_told_apart() {
    let (send, receive) = watch::channel(0);
    let (other_send, other_receive) = watch::channel(0);
    assert!(send.same_channel(&send.clone()));
    assert!(!send.same_channel(&other_send));
    assert!(receive.same_channel(&send.subscribe()));
    assert!(!receive.same_channel(&other_receive));
}

#[test]
fn a_value_marked_unchanged_is_not_waited_for_again() {
    let (send, mut receive) = watch::channel(0);
    send.send(1).unwrap();
    assert_eq!(receive.has_changed(), Ok(true));
    receive.mark_unchanged();
    assert_eq!(receive.has_changed(), Ok(false));
    assert!(Manual::new(receive.changed()).poll().is_pending());
}

#[test]
fn a_barrier_releases_all_at_once_with_one_leader_in_every_round() {
    for (size, waiters) in [(0, 1), (1, 1), (3, 3)] {
        let barrier = Barrier::new(size);
        for round in 0..2 {
            let mut waits: Vec<_> = (0..waiters).map(|_| Manual::new(barrier.wait())).collect();
            let last = waits.pop().map(|mut wait| wait.poll());
            let Some(last) = last else {
                panic!("size {size}")
            };
            if waiters == 1 {
                assert!(matches!(last, Poll::Ready(result) if result.is_leader()));
                continue;
            }
            // the one polled first is not the last to arrive
            assert!(last.is_pending(), "size {size} round {round}");
            let arrived: Vec<bool> = waits
                .iter_mut()
                .map(|wait| wait.poll().is_ready())
                .collect();
            assert_eq!(arrived, [false, true], "size {size} round {round}");
        }
    }
}

#[test]
fn a_barrier_wakes_those_that_wait_and_names_the_last_the_leader() {
    let barrier = Barrier::new(2);
    let mut first = Manual::new(barrier.wait());
    assert!(first.poll().is_pending());
    let mut second = Manual::new(barrier.wait());
    assert!(matches!(second.poll(), Poll::Ready(result) if result.is_leader()));
    assert_eq!(first.wakes(), 1);
    assert!(matches!(first.poll(), Poll::Ready(result) if !result.is_leader()));
}

#[test]
fn a_cell_is_initialised_once() {
    let cell = OnceCell::new();
    assert_eq!(cell.get(), None);
    assert_eq!(block_on(cell.get_or_init(|| async { 1 })), &1);
    assert_eq!(block_on(cell.get_or_init(|| async { 2 })), &1);
    assert_eq!(cell.get(), Some(&1));
    assert_eq!(cell.set(3), Err(3));
    let empty = OnceCell::new();
    assert_eq!(empty.set(4), Ok(()));
    assert_eq!(empty.get(), Some(&4));
}

#[test]
fn a_failed_or_dropped_initialiser_leaves_the_cell_to_the_next() {
    let cell: OnceCell<u8> = OnceCell::new();
    let failed = block_on(cell.get_or_try_init(|| async { Err("no") }));
    assert_eq!(failed, Err("no"));

    let (send, receive) = oneshot::channel::<u8>();
    let mut first = Manual::new(cell.get_or_init(|| async { receive.await.unwrap_or(0) }));
    assert!(first.poll().is_pending());
    let mut second = Manual::new(cell.get_or_init(|| async { 9 }));
    assert!(second.poll().is_pending(), "one initialiser at a time");
    drop(first);
    drop(send);
    assert_eq!(second.wakes(), 1);
    assert_eq!(second.poll(), Poll::Ready(&9));
}

#[test]
fn now_or_never_polls_once() {
    assert_eq!(now_or_never(ready(1)), Some(1));
    assert_eq!(now_or_never(pending::<u8>()), None);
}

#[test]
fn futures_unordered_gives_outputs_as_they_end() {
    let (send_first, first) = oneshot::channel::<u8>();
    let (send_second, second) = oneshot::channel::<u8>();
    let mut running = FuturesUnordered::new();
    assert!(running.is_empty());
    assert_eq!(block_on(running.next()), None);
    running.push(first);
    running.push(second);
    assert_eq!(running.len(), 2);

    let mut next = Manual::new(running.next());
    assert!(next.poll().is_pending());
    send_second.send(2).unwrap();
    assert_eq!(next.wakes(), 1);
    assert_eq!(next.poll(), Poll::Ready(Some(Ok(2))));
    drop(next);
    send_first.send(1).unwrap();
    assert_eq!(block_on(running.next()), Some(Ok(1)));
    assert!(running.is_empty());
}

#[test]
fn a_runtime_dropped_or_shut_down_by_its_own_thread_does_not_hang() {
    #[derive(Clone, Copy, Debug)]
    enum How {
        Drop,
        Shutdown,
        DropInBlockingJob,
    }
    for (how, workers) in [
        (How::Drop, 1),
        (How::Drop, 4),
        (How::Shutdown, 2),
        (How::DropInBlockingJob, 2),
    ] {
        let runtime = Runtime::new(workers).unwrap();
        let handle = runtime.handle();
        let (give, take) = mpsc::channel::<Runtime>();
        let (tell, told) = mpsc::channel();
        let end = move || {
            let mut runtime = take.recv_timeout(LONG).unwrap();
            if matches!(how, How::Shutdown) {
                let report = runtime.shutdown(LONG);
                assert!(report.on_own_thread, "{how:?} {workers}");
                assert!(!report.is_clean(), "{how:?} {workers}");
            }
            drop(runtime);
            tell.send(()).unwrap();
        };
        let task = if matches!(how, How::DropInBlockingJob) {
            runtime.handle().spawn_blocking(end)
        } else {
            runtime.spawn(async move { end() })
        };
        give.send(runtime).unwrap();
        assert_eq!(told.recv_timeout(LONG), Ok(()), "{how:?} {workers}");
        let _ended = block_on(task);
        assert_eq!(handle.alive_tasks(), 0, "{how:?} {workers}");
    }
}
