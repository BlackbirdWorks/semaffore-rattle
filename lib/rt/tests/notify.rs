#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use common::Manual;
use sr_rt::{Notify, Runtime};

#[test]
fn notify_one_with_no_waiter_leaves_one_permit() {
    let notify = Notify::new();
    notify.notify_one();
    notify.notify_one();
    assert!(Manual::new(notify.notified()).poll().is_ready());
    assert!(Manual::new(notify.notified()).poll().is_pending());
}

#[test]
fn notify_one_wakes_the_oldest_waiter_only() {
    let notify = Notify::new();
    let mut first = Manual::new(notify.notified());
    let mut second = Manual::new(notify.notified());
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    notify.notify_one();
    assert_eq!((first.wakes(), second.wakes()), (1, 0));
    assert!(second.poll().is_pending());
    assert!(first.poll().is_ready());
}

#[test]
fn a_dropped_chosen_waiter_passes_the_notice_on() {
    let notify = Notify::new();
    let mut first = Manual::new(notify.notified());
    let mut second = Manual::new(notify.notified());
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    notify.notify_one();
    drop(first);
    assert_eq!(second.wakes(), 1);
    assert!(second.poll().is_ready());
}

#[test]
fn a_dropped_chosen_waiter_with_no_other_keeps_the_permit() {
    let notify = Notify::new();
    let mut first = Manual::new(notify.notified());
    assert!(first.poll().is_pending());
    notify.notify_one();
    drop(first);
    assert!(Manual::new(notify.notified()).poll().is_ready());
}

#[test]
fn notify_waiters_wakes_all_that_exist_and_stores_nothing() {
    let notify = Notify::new();
    let mut polled = Manual::new(notify.notified());
    let mut unpolled = Manual::new(notify.notified());
    assert!(polled.poll().is_pending());
    notify.notify_waiters();
    assert_eq!(polled.wakes(), 1);
    assert!(polled.poll().is_ready());
    assert!(unpolled.poll().is_ready());
    assert!(Manual::new(notify.notified()).poll().is_pending());
}

#[test]
fn a_dropped_waiter_is_not_notified() {
    let notify = Notify::new();
    let mut gone = Manual::new(notify.notified());
    assert!(gone.poll().is_pending());
    drop(gone);
    notify.notify_one();
    assert!(Manual::new(notify.notified()).poll().is_ready());
}

#[test]
fn no_notice_is_lost_between_two_tasks() {
    let runtime = Runtime::new(4).unwrap();
    let ping = Arc::new(Notify::new());
    let pong = Arc::new(Notify::new());
    let rounds = Arc::new(AtomicUsize::new(0));
    let pairs = {
        let (ping, pong, rounds) = (Arc::clone(&ping), Arc::clone(&pong), Arc::clone(&rounds));
        runtime.spawn(async move {
            for _ in 0..3000 {
                ping.notify_one();
                pong.notified().await;
                rounds.fetch_add(1, Ordering::SeqCst);
            }
        })
    };
    let answers = runtime.spawn(async move {
        for _ in 0..3000 {
            ping.notified().await;
            pong.notify_one();
        }
    });
    runtime.block_on(async {
        pairs.await.unwrap();
        answers.await.unwrap();
    });
    assert_eq!(rounds.load(Ordering::SeqCst), 3000);
}
