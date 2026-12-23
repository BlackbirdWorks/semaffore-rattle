#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::collections::BTreeSet;
use std::future::pending;

use common::{Drops, Manual};
use sr_rt::{oneshot, JoinSet, Runtime};

#[test]
fn every_task_is_joined_once() {
    let runtime = Runtime::new(4).unwrap();
    let mut set = JoinSet::new(&runtime.handle());
    for n in 0..2000_u32 {
        set.spawn(async move { n });
    }
    assert_eq!(set.len(), 2000);
    let seen = runtime.block_on(async {
        let mut seen = BTreeSet::new();
        while let Some(ended) = set.join_next().await {
            assert!(seen.insert(ended.unwrap()));
        }
        seen
    });
    assert_eq!(seen.len(), 2000);
    assert!(set.is_empty());
}

#[test]
fn join_next_waits_and_names_the_task() {
    let runtime = Runtime::new(2).unwrap();
    let mut set = JoinSet::new(&runtime.handle());
    let (send, receive) = oneshot::channel::<u8>();
    let abort = set.spawn(async move { receive.await.unwrap() });
    let mut next = Manual::new(set.join_next_with_id());
    assert!(next.poll().is_pending());
    drop(next);
    send.send(3).unwrap();
    let ended = runtime.block_on(set.join_next_with_id()).unwrap();
    assert_eq!(ended.unwrap(), (abort.id(), 3));
    assert!(runtime.block_on(set.join_next()).is_none());
}

#[test]
fn abort_all_cancels_and_each_is_still_joined() {
    let runtime = Runtime::new(2).unwrap();
    let drops = Drops::new();
    let mut set = JoinSet::new(&runtime.handle());
    for _ in 0..100 {
        let token = drops.token();
        set.spawn(async move {
            let _token = token;
            pending::<()>().await;
        });
    }
    set.abort_all();
    assert_eq!(set.len(), 100);
    let cancelled = runtime.block_on(async {
        let mut cancelled = 0;
        while let Some(ended) = set.join_next().await {
            assert!(ended.is_err());
            cancelled += 1;
        }
        cancelled
    });
    assert_eq!(cancelled, 100);
    assert_eq!(drops.live(), 0);
}

#[test]
fn an_aborted_parent_takes_its_set_with_it() {
    let runtime = Runtime::new(2).unwrap();
    let drops = Drops::new();
    let handle = runtime.handle();
    let (started, has_started) = std::sync::mpsc::channel();
    let tokens: Vec<_> = (0..10).map(|_| drops.token()).collect();
    let parent = runtime.spawn(async move {
        let mut set = JoinSet::new(&handle);
        for token in tokens {
            set.spawn(async move {
                let _token = token;
                pending::<()>().await;
            });
        }
        started.send(()).unwrap();
        set.join_next().await
    });
    has_started.recv().unwrap();
    drop(parent);
    drops.wait(10);
    assert_eq!(drops.live(), 0);
}

#[test]
fn a_set_on_a_shut_down_runtime_reports_cancelled() {
    let mut runtime = Runtime::new(1).unwrap();
    let mut set = JoinSet::new(&runtime.handle());
    runtime.shutdown(std::time::Duration::MAX);
    set.spawn(async {});
    assert!(sr_rt::block_on(set.join_next()).unwrap().is_err());
}
