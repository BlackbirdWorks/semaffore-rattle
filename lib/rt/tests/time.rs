#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::{pending, ready};
use std::sync::{mpsc, Arc};
use std::task::Poll;
use std::time::Duration;

use common::{Drops, Manual};
use sr_rt::{
    block_on, sleep, timeout, timeout_at, Elapsed, ManualTimer, Runtime, ThreadTimer, Timer,
};

const SECOND: Duration = Duration::from_secs(1);

#[test]
fn manual_time_moves_only_when_advanced() {
    let timer = ManualTimer::new();
    let start = timer.now();
    let mut sleeping = Manual::new(sleep(&timer, 2 * SECOND));
    assert!(sleeping.poll().is_pending());
    timer.advance(SECOND);
    assert_eq!(timer.now(), start + SECOND);
    assert_eq!(sleeping.wakes(), 0);
    assert!(sleeping.poll().is_pending());
    timer.advance(SECOND);
    assert_eq!(sleeping.wakes(), 1);
    assert!(sleeping.poll().is_ready());
    assert_eq!(timer.sleepers(), 0);
}

#[test]
fn a_deadline_that_passed_is_ready_at_once() {
    let timer = ManualTimer::new();
    assert!(Manual::new(sleep(&timer, Duration::ZERO)).poll().is_ready());
    let past = timer.now();
    timer.advance(SECOND);
    assert!(Manual::new(timer.sleep_until(past)).poll().is_ready());
}

#[test]
fn a_dropped_sleep_leaves_nothing_behind() {
    let timer = ManualTimer::new();
    let mut sleeping = Manual::new(sleep(&timer, SECOND));
    assert!(sleeping.poll().is_pending());
    assert_eq!(timer.sleepers(), 1);
    drop(sleeping);
    assert_eq!(timer.sleepers(), 0);
}

#[test]
fn a_very_long_sleep_does_not_overflow() {
    let timer = ManualTimer::new();
    let mut sleeping = Manual::new(sleep(&timer, Duration::MAX));
    assert!(sleeping.poll().is_pending());
    timer.advance(SECOND);
    assert!(sleeping.poll().is_pending());
}

#[test]
fn due_sleepers_wake_in_deadline_order() {
    let runtime = Runtime::new(1).unwrap();
    let timer = Arc::new(ManualTimer::new());
    let (order, woke) = mpsc::channel();
    let tasks: Vec<_> = [3_u32, 1, 2]
        .into_iter()
        .map(|n| {
            let sleeping = sleep(timer.as_ref(), n * SECOND);
            let order = order.clone();
            runtime.spawn(async move {
                sleeping.await;
                order.send(n).unwrap();
            })
        })
        .collect();
    timer.wait_for_sleepers(3);
    // a sleep is registered while its task still runs; the one worker takes this task only after those polls end
    block_on(runtime.spawn(async {})).unwrap();
    timer.advance(10 * SECOND);
    let seen: Vec<_> = (0..3).map(|_| woke.recv().unwrap()).collect();
    assert_eq!(seen, [1, 2, 3]);
    drop(tasks);
}

#[test]
fn timeout_gives_the_output_or_elapses_and_drops_the_future() {
    let timer = ManualTimer::new();
    assert_eq!(block_on(timeout(&timer, SECOND, ready(1))), Ok(1));
    let drops = Drops::new();
    let token = drops.token();
    let mut slow = Manual::new(timeout(&timer, SECOND, async move {
        let _token = token;
        pending::<()>().await;
    }));
    assert!(slow.poll().is_pending());
    timer.advance(SECOND);
    assert_eq!(slow.wakes(), 1);
    assert_eq!(slow.poll(), Poll::Ready(Err(Elapsed)));
    assert_eq!(drops.live(), 0);
    assert_eq!(timer.sleepers(), 0);
}

#[test]
fn a_future_that_is_ready_at_the_deadline_wins() {
    let timer = ManualTimer::new();
    let deadline = timer.now();
    assert_eq!(block_on(timeout_at(&timer, deadline, ready(2))), Ok(2));
}

#[test]
fn the_deadline_of_a_timeout_is_set_at_the_call() {
    let timer = ManualTimer::new();
    let mut late = Manual::new(timeout(&timer, SECOND, pending::<()>()));
    timer.advance(SECOND);
    assert_eq!(late.poll(), Poll::Ready(Err(Elapsed)));
}

#[test]
fn an_aborted_sleeper_is_freed() {
    let drops = Drops::new();
    let runtime = Runtime::new(2).unwrap();
    let timer = Arc::new(ManualTimer::new());
    let tasks: Vec<_> = (0..50)
        .map(|_| {
            let token = drops.token();
            let sleeping = sleep(timer.as_ref(), SECOND);
            runtime.spawn(async move {
                let _token = token;
                sleeping.await;
            })
        })
        .collect();
    timer.wait_for_sleepers(50);
    drop(tasks);
    drops.wait(50);
    assert_eq!(timer.sleepers(), 0);
}

#[test]
fn the_thread_timer_wakes_sleepers_that_come_in_any_order() {
    let timer = Arc::new(ThreadTimer::new().unwrap());
    let runtime = Runtime::new(2).unwrap();
    let start = timer.now();
    let far = sleep(timer.as_ref(), Duration::from_secs(3600));
    let far = runtime.spawn(far);
    let near: Vec<_> = [20_u64, 1, 10]
        .into_iter()
        .map(|ms| runtime.spawn(sleep(timer.as_ref(), Duration::from_millis(ms))))
        .collect();
    runtime.block_on(async {
        for task in near {
            task.await.unwrap();
        }
    });
    // only a lower bound: a loaded machine may be later
    assert!(timer.now().duration_since(start) >= Duration::from_millis(20));
    assert!(!far.is_finished());
}

#[test]
fn a_dropped_thread_timer_ends_every_sleep() {
    let timer = ThreadTimer::new().unwrap();
    let mut sleeping = Manual::new(sleep(&timer, Duration::from_secs(3600)));
    assert!(sleeping.poll().is_pending());
    drop(timer);
    assert_eq!(sleeping.wakes(), 1);
    assert!(sleeping.poll().is_ready());
}

#[test]
fn a_timer_is_usable_as_a_trait_object() {
    let timer: Arc<dyn Timer> = Arc::new(ManualTimer::default());
    let mut sleeping = Manual::new(sleep(timer.as_ref(), SECOND));
    assert!(sleeping.poll().is_pending());
}
