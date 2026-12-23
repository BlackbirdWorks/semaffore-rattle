//! Alone in its binary: it counts the descriptors of the whole process.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::Arc;

use sr_httpclient::Config;
use support::{answer, until, Harness, Reply};

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").expect("fds").count()
}

#[test]
fn ten_thousand_requests_leave_no_descriptor_behind() {
    let harness = Harness::new();
    let server = harness.server(Arc::new(|seen, _| {
        if seen.target == "/close" {
            Reply::SendThenClose(answer("ok"))
        } else {
            Reply::Send(answer("ok"))
        }
    }));
    let client = harness.client(Config::default());
    harness.get(&client, server.url("/")).expect("answer");
    let before = descriptors();
    for round in 0..10_000 {
        let path = if round % 10 == 0 { "/close" } else { "/" };
        harness.get(&client, server.url(path)).expect("answer");
    }
    // one idle connection, both its ends, whenever the last round left the pool with one
    until("the server to close its ends", || descriptors() <= before);
    assert_eq!(server.requests(), 10_001);
    harness.finish(client, vec![server]);
}
