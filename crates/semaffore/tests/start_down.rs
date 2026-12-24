//! A Valkey connection that is down does not hold the start (Go: `startup: skip` does not wait for the store, the
//! start-up check only reports). The clock of the start is a manual one that no row moves: a start that waited on it
//! would never end.

#![allow(clippy::unwrap_used, clippy::panic)]

#[path = "common/mod.rs"]
mod common;

use std::sync::Arc;

use semaffore::wire::from_bootstrap;
use sr_config::Bootstrap;
use sr_rt::{timeout, ManualTimer};

use common::{run, wiring};

#[test]
fn a_store_that_is_down_holds_the_start_for_no_time() {
    for (name, address) in [
        // 192.0.2.1 is a documentation address (TEST-NET-1): nothing answers there
        ("a store that is down", "192.0.2.1:6379"),
        ("a store that refuses the connection", "127.0.0.1:1"),
    ] {
        run(|handle| async move {
            let yaml = format!(
                "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"{address}\"]}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nexporters:\n  usage: {{kind: valkey, connection: v, eventType: usage}}\n"
            );
            let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
            let real = wiring(&handle);
            let mut given = wiring(&handle);
            given.timer = Arc::new(ManualTimer::new());
            let var = |_: &str| None;
            let start = from_bootstrap(&given, &bootstrap, &var, None);
            let parts = timeout(&*real.timer, common::BOUND, start).await;
            let parts = parts.unwrap_or_else(|_| panic!("{name}: the start waited"));
            let parts = parts.unwrap();
            assert!(
                parts.waits.is_empty(),
                "{name}: skip is the default, nothing is waited for"
            );
            assert!(
                parts.flusher.is_some(),
                "{name}: the exporter is there, its store is not"
            );
        });
    }
}
