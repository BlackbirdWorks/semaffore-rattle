//! Many HTTP/2 connections with streams answered, reset and left open. Alone in its binary, for the descriptor count.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use sr_http::listen::{Limits, DEFAULT_DRAIN};
use support::server::Running;

fn open_files() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

#[test]
fn five_thousand_h2_connections_leak_no_task_and_no_descriptor() {
    let server = Running::start(Limits::api(true, DEFAULT_DRAIN));
    let before = open_files();
    let tasks = server.runtime.alive_tasks();
    for _ in 0..5_000 {
        let mut client = server.h2();
        client.get(1, "/");
        client.get(3, "/stuck");
        client.get(5, "/stuck");
        client.reset(3);
        assert_eq!(client.answers(1)[&1].body, b"ok");
    }
    server.until(|stats| stats.connections() == 0 && stats.requests() == 0);
    assert_eq!(open_files(), before);
    assert!(server.runtime.alive_tasks() <= tasks + 1);
    server.joined();
}
