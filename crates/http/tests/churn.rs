//! Many connections, one after the other. Alone in its binary, so that the count of descriptors is its own.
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
fn twenty_thousand_connections_leak_no_descriptor() {
    let server = Running::start(Limits::api(false, DEFAULT_DRAIN));
    let before = open_files();
    for _ in 0..20_000 {
        let mut client = server.client();
        client.send(b"GET / HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n");
        assert!(client.rest().ends_with(b"ok"));
    }
    server.until(|stats| stats.connections() == 0);
    assert_eq!(open_files(), before);
    server.joined();
}
