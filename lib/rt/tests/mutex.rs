#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::sync::Arc;
use std::task::Poll;

use common::{Drops, Manual};
use sr_rt::{yield_now, Mutex, Runtime};

fn assert_send<T: Send>(_: &T) {}

#[test]
fn the_guard_reads_writes_and_is_send() {
    let mutex = Mutex::new(1);
    let mut guard = mutex.try_lock().unwrap();
    assert_send(&guard);
    *guard += 1;
    assert!(mutex.try_lock().is_err());
    drop(guard);
    assert_eq!(*mutex.try_lock().unwrap(), 2);
}

#[test]
fn lockers_get_the_lock_in_order() {
    let mutex = Mutex::new(Vec::new());
    let held = mutex.try_lock().unwrap();
    let mut first = Manual::new(mutex.lock());
    let mut second = Manual::new(mutex.lock());
    assert!(first.poll().is_pending());
    assert!(second.poll().is_pending());
    drop(held);
    assert!(mutex.try_lock().is_err());
    assert!(second.poll().is_pending());
    let Poll::Ready(mut guard) = first.poll() else {
        panic!("first was not served");
    };
    guard.push(1);
    drop(guard);
    let Poll::Ready(guard) = second.poll() else {
        panic!("second was not served");
    };
    assert_eq!(*guard, vec![1]);
}

#[test]
fn an_aborted_holder_unlocks_and_the_value_is_dropped_with_the_mutex() {
    let drops = Drops::new();
    let runtime = Runtime::new(2).unwrap();
    let mutex = Arc::new(Mutex::new(drops.token()));
    let (send, receive) = std::sync::mpsc::channel();
    let task = {
        let mutex = Arc::clone(&mutex);
        runtime.spawn(async move {
            let _guard = mutex.lock().await;
            send.send(()).unwrap();
            std::future::pending::<()>().await;
        })
    };
    receive.recv().unwrap();
    task.abort();
    assert!(runtime.block_on(task).is_err());
    runtime.block_on(async { drop(mutex.lock().await) });
    assert_eq!(drops.live(), 1);
    drop(mutex);
    assert_eq!(drops.live(), 0);
}

#[test]
fn no_update_is_lost_under_contention() {
    let runtime = Runtime::new(4).unwrap();
    let mutex = Arc::new(Mutex::new(0_u32));
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let mutex = Arc::clone(&mutex);
            runtime.spawn(async move {
                for _ in 0..200 {
                    let mut guard = mutex.lock().await;
                    let seen = *guard;
                    yield_now().await;
                    *guard = seen + 1;
                }
            })
        })
        .collect();
    runtime.block_on(async {
        for task in tasks {
            task.await.unwrap();
        }
    });
    assert_eq!(*mutex.try_lock().unwrap(), 6400);
}
