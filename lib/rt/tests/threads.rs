#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects, clippy::panic)]

//! Alone in its binary: it counts the threads of the process.

use std::time::{Duration, Instant};

use sr_rt::{Runtime, ThreadTimer};

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

/// The kernel takes a joined thread out of `/proc` a moment after the join returns.
fn wait_for_threads(count: usize) {
    let limit = Instant::now() + Duration::from_secs(60);
    while threads() != count {
        assert!(Instant::now() < limit, "{} threads, not {count}", threads());
        std::thread::yield_now();
    }
}

#[test]
fn every_thread_is_joined() {
    let before = threads();
    for _ in 0..20 {
        let mut runtime = Runtime::new(4).unwrap();
        let timer = ThreadTimer::new().unwrap();
        assert_eq!(threads(), before + 1 + 4 + 4 + 1);
        drop(timer);
        assert!(runtime.shutdown(Duration::from_secs(600)).is_clean());
        wait_for_threads(before);
    }
    drop(Runtime::new(2).unwrap());
    wait_for_threads(before);
}
