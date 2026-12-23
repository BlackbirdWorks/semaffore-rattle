#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::sync::Arc;
use std::task::Poll;

use common::{Drops, Manual};
use sr_rt::{block_on, watch, Runtime};

#[test]
fn a_new_value_is_seen_once() {
    let (send, mut receive) = watch::channel(1);
    assert_eq!(*receive.borrow(), 1);
    let mut changed = Manual::new(receive.changed());
    assert!(changed.poll().is_pending());
    send.send(2).unwrap();
    assert_eq!(changed.wakes(), 1);
    assert_eq!(changed.poll(), Poll::Ready(Ok(())));
    drop(changed);
    assert_eq!(*receive.borrow(), 2);
    assert!(Manual::new(receive.changed()).poll().is_pending());
}

#[test]
fn borrow_and_update_marks_the_value_seen() {
    let (send, mut receive) = watch::channel(1);
    send.send_replace(2);
    assert_eq!(*receive.borrow(), 2);
    assert_eq!(receive.has_changed(), Ok(true));
    assert_eq!(*receive.borrow_and_update(), 2);
    assert_eq!(receive.has_changed(), Ok(false));
}

#[test]
fn every_clone_is_woken_and_keeps_its_own_mark() {
    let (send, mut first) = watch::channel(0);
    let mut second = first.clone();
    let mut late = send.subscribe();
    assert_eq!(send.receiver_count(), 3);
    let mut a = Manual::new(first.changed());
    let mut b = Manual::new(second.changed());
    assert!(a.poll().is_pending());
    assert!(b.poll().is_pending());
    send.send_modify(|old| old + 5);
    assert_eq!((a.wakes(), b.wakes()), (1, 1));
    assert!(a.poll().is_ready());
    assert!(b.poll().is_ready());
    assert!(Manual::new(late.changed()).poll().is_ready());
    assert_eq!(*late.borrow(), 5);
}

#[test]
fn an_unseen_value_is_told_before_the_sender_is_missed() {
    let (send, mut receive) = watch::channel(0);
    send.send_replace(1);
    drop(send);
    assert_eq!(block_on(receive.changed()), Ok(()));
    assert_eq!(block_on(receive.changed()), Err(watch::RecvError));
    assert_eq!(receive.has_changed(), Err(watch::RecvError));
}

#[test]
fn a_dropped_sender_wakes_the_waiting_receiver() {
    let (send, mut receive) = watch::channel(0);
    let other = send.clone();
    let mut changed = Manual::new(receive.changed());
    assert!(changed.poll().is_pending());
    drop(send);
    assert!(changed.poll().is_pending());
    drop(other);
    assert!(changed.wakes() >= 1);
    assert_eq!(changed.poll(), Poll::Ready(Err(watch::RecvError)));
}

#[test]
fn send_without_receivers_fails_and_send_replace_does_not() {
    let (send, receive) = watch::channel(1);
    drop(receive);
    assert_eq!(send.send(2), Err(watch::SendError(2)));
    assert_eq!(*send.borrow(), 1);
    assert_eq!(*send.send_replace(3), 1);
    assert_eq!(*send.borrow(), 3);
}

#[test]
fn closed_waits_for_the_last_receiver() {
    let (send, first) = watch::channel(0);
    let second = first.clone();
    let mut closed = Manual::new(send.closed());
    assert!(closed.poll().is_pending());
    drop(first);
    assert!(closed.poll().is_pending());
    drop(second);
    assert!(closed.wakes() >= 1);
    assert!(closed.poll().is_ready());
}

#[test]
fn wait_for_checks_the_current_value_then_each_change() {
    let (send, mut receive) = watch::channel(5);
    drop(Manual::new(receive.wait_for(|n| *n == 7)));
    assert_eq!(*block_on(receive.wait_for(|n| *n == 5)).unwrap(), 5);
    let mut wait = Manual::new(receive.wait_for(|n| *n == 7));
    assert!(wait.poll().is_pending());
    send.send_replace(6);
    assert!(wait.poll().is_pending());
    send.send_replace(7);
    assert!(matches!(wait.poll(), Poll::Ready(Ok(value)) if *value == 7));
    drop(wait);
    drop(send);
    assert!(block_on(receive.wait_for(|n| *n == 8)).is_err());
}

#[test]
fn a_replaced_value_is_dropped_once_nobody_reads_it() {
    let drops = Drops::new();
    let (send, receive) = watch::channel(Arc::new(drops.token()));
    let held = receive.borrow();
    send.send_replace(Arc::new(drops.token()));
    assert_eq!(drops.live(), 2);
    drop(held);
    assert_eq!(drops.live(), 1);
    drop((send, receive));
    assert_eq!(drops.live(), 0);
}

#[test]
fn a_stop_signal_reaches_every_task() {
    let runtime = Runtime::new(4).unwrap();
    let (stop, stopped) = watch::channel(false);
    let tasks: Vec<_> = (0..500)
        .map(|_| {
            let mut stopped = stopped.clone();
            runtime.spawn(async move { stopped.wait_for(|stop| *stop).await.is_ok() })
        })
        .collect();
    drop(stopped);
    stop.send_replace(true);
    runtime.block_on(async {
        for task in tasks {
            assert!(task.await.unwrap());
        }
        stop.closed().await;
    });
    assert_eq!(stop.receiver_count(), 0);
}
