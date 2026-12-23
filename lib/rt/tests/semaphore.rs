#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;

use common::Manual;
use sr_rt::{yield_now, AcquireError, Runtime, Semaphore, TryAcquireError};

#[test]
fn permits_are_taken_and_given_back() {
    let semaphore = Arc::new(Semaphore::new(2));
    let first = Arc::clone(&semaphore).try_acquire_owned().unwrap();
    let mut second = Manual::new(semaphore.acquire());
    let Poll::Ready(Ok(held)) = second.poll() else {
        panic!("a permit was free");
    };
    assert_eq!(semaphore.available_permits(), 0);
    drop(first);
    assert_eq!(semaphore.available_permits(), 1);
    drop(held);
    semaphore.add_permits(1);
    assert_eq!(semaphore.available_permits(), 3);
}

#[test]
fn waiters_are_served_in_the_order_they_came() {
    let semaphore = Arc::new(Semaphore::new(0));
    let mut first = Manual::new(Arc::clone(&semaphore).acquire_owned());
    let mut second = Manual::new(Arc::clone(&semaphore).acquire_owned());
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    semaphore.add_permits(1);
    assert_eq!((first.wakes(), second.wakes()), (1, 0));
    assert!(second.poll().is_pending());
    // a newcomer does not overtake
    assert_eq!(
        Arc::clone(&semaphore).try_acquire_owned().unwrap_err(),
        TryAcquireError::NoPermits
    );
    let Poll::Ready(Ok(permit)) = first.poll() else {
        panic!("first was not served");
    };
    drop(permit);
    assert_eq!(second.wakes(), 1);
    assert!(second.poll().is_ready());
}

#[test]
fn a_dropped_waiter_passes_its_turn_on() {
    let semaphore = Semaphore::new(0);
    let mut first = Manual::new(semaphore.acquire());
    let mut second = Manual::new(semaphore.acquire());
    let mut third = Manual::new(semaphore.acquire());
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    assert!(third.poll().is_pending());
    drop(second);
    semaphore.add_permits(1);
    // granted and dropped before it was polled again
    drop(first);
    assert!(third.poll().is_ready());
}

#[test]
fn close_fails_the_waiters_and_later_calls() {
    let semaphore = Arc::new(Semaphore::new(0));
    let mut waiter = Manual::new(semaphore.acquire());
    assert!(waiter.poll().is_pending());
    semaphore.close();
    assert_eq!(waiter.wakes(), 1);
    assert!(matches!(waiter.poll(), Poll::Ready(Err(AcquireError))));
    assert!(semaphore.is_closed());
    assert_eq!(
        Arc::clone(&semaphore).try_acquire_owned().unwrap_err(),
        TryAcquireError::Closed
    );
}

#[test]
fn a_forgotten_permit_is_not_given_back() {
    let semaphore = Arc::new(Semaphore::new(1));
    Arc::clone(&semaphore).try_acquire_owned().unwrap().forget();
    assert_eq!(semaphore.available_permits(), 0);
}

#[test]
fn never_more_holders_than_permits_under_contention() {
    let runtime = Runtime::new(4).unwrap();
    let semaphore = Arc::new(Semaphore::new(3));
    let held = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let (semaphore, held, done) =
                (Arc::clone(&semaphore), Arc::clone(&held), Arc::clone(&done));
            runtime.spawn(async move {
                for _ in 0..200 {
                    let permit = semaphore.acquire().await.unwrap();
                    assert!(held.fetch_add(1, Ordering::SeqCst) < 3);
                    yield_now().await;
                    held.fetch_sub(1, Ordering::SeqCst);
                    drop(permit);
                    done.fetch_add(1, Ordering::SeqCst);
                }
            })
        })
        .collect();
    runtime.block_on(async {
        for task in tasks {
            task.await.unwrap();
        }
    });
    assert_eq!(done.load(Ordering::SeqCst), 6400);
    assert_eq!(semaphore.available_permits(), 3);
}
