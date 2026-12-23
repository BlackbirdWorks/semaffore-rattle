#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

mod common;

use std::future::pending;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::Drops;
use sr_rt::{yield_now, JoinSet, Runtime};

#[test]
fn a_hundred_thousand_spawned_and_aborted_tasks_leave_nothing() {
    let mut runtime = Runtime::new(4).unwrap();
    let drops = Drops::new();
    let done = Arc::new(AtomicUsize::new(0));
    for round in 0..100 {
        let mut set = JoinSet::new(&runtime.handle());
        let mut handles = Vec::new();
        for n in 0..1000 {
            let token = drops.token();
            let done = Arc::clone(&done);
            let task = async move {
                let _token = token;
                match n % 4 {
                    0 => pending::<()>().await,
                    1 => loop {
                        yield_now().await;
                    },
                    2 => yield_now().await,
                    _ => {}
                }
                done.fetch_add(1, Ordering::SeqCst);
            };
            if n % 2 == 0 {
                set.spawn(task);
            } else {
                handles.push(runtime.spawn(task));
            }
        }
        if round % 2 == 0 {
            set.abort_all();
        }
        drop(set);
        drop(handles);
    }
    drops.wait(100_000);
    assert_eq!(drops.live(), 0);
    assert_eq!(runtime.alive_tasks(), 0);
    assert_eq!(runtime.queue_depth(), 0);
    assert!(done.load(Ordering::SeqCst) <= 50_000);
    assert!(runtime.shutdown(Duration::from_secs(600)).is_clean());
}
