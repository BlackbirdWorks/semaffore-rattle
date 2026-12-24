//! The whole relay (bootstrap, wiring, loader, routes) started while its Valkey store refuses every connection, with a
//! lookup segment in use: the relay is ready at once and answers the evaluation by the `onError` of the segment, as
//! semaphore does with `startup: skip`, the default.

#![allow(clippy::unwrap_used, clippy::panic)]

#[path = "common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/valkey.rs"]
mod valkey;

use std::time::Instant;

use common::{free_port, run, BOUND};
use valkey::{Relay, Setup, FIXTURE_AT};

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

#[test]
fn a_store_that_refuses_at_the_start_holds_neither_the_start_nor_the_first_answer() {
    run(|handle| async move {
        // nothing listens on a port that was free a moment ago
        let port = free_port();
        let began = Instant::now();
        // the connect, I/O and lookup timeouts are all longer than the bound, so a start or an answer that waited for
        // the dial or for any of them fails
        let relay = Relay::start(
            &handle,
            Setup {
                files: vec![
                    (
                        "flagsets/s.yaml",
                        "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n".to_owned(),
                    ),
                    ("flags.yaml", FLAGS.to_owned()),
                    (
                        "segs.yaml",
                        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n".to_owned(),
                    ),
                ],
                connections: format!(
                    "v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 60s, timeouts: {{connect: 60s, io: 60s}}}}"
                ),
                more: String::new(),
                at: FIXTURE_AT,
            },
        )
        .await;
        assert!(
            began.elapsed() < BOUND,
            "the start took {:?}",
            began.elapsed()
        );
        // the pass has ended: with `startup: skip` the relay is ready without the store
        let probe = relay.main.send("GET", "/readyz", "", "");
        assert_eq!(probe.status, 200, "the relay is not ready");
        let asked = Instant::now();
        let answer = relay.post(
            "/ofrep/v1/evaluate/flags/gated",
            "",
            r#"{"context":{"userId":"alice"}}"#,
        );
        assert!(
            asked.elapsed() < BOUND,
            "the first answer waited for the dial"
        );
        assert_eq!(answer.status, 200);
        // the segment answers by its onError (not a member), as semaphore does: the default rule
        assert!(
            answer.body.contains(r#""value":"B""#),
            "body: {}",
            answer.body
        );
        relay.stop().await;
    });
}
