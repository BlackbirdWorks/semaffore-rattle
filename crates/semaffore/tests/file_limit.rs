//! `maxRequestsPerSecond` on a `file` connection (semaphore accepts it there and applies it): the source that the wiring
//! builds refuses the calls over the limit, and one without the setting refuses none.
#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

mod common;

use common::{free_port, TempDir};
use sr_core::source::SourceError;

const CALLS: usize = 40;

/// How many of `CALLS` calls of the listing of the `control` connection fail. The bucket refills with real time, so
/// a run that takes a fifth of a second would let one more call through.
async fn refused(handle: &sr_rt::Handle, extra: &str) -> usize {
    let dir = TempDir::new();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    let port = free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}{extra}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
        dir.path().display()
    );
    let parts = common::parts(handle, &yaml).await;
    let source = parts.sources.get("control").unwrap();
    let mut refused = 0;
    for _ in 0..CALLS {
        match source.list("flagsets/").await {
            Ok(_) => {}
            // any other failure is a broken listing, not the limit
            Err(SourceError::Throttled) => {
                refused = usize::saturating_add(refused, 1);
            }
            Err(other) => panic!("the listing failed for another reason: {other}"),
        }
    }
    refused
}

#[test]
fn the_request_limit_of_a_file_connection_is_applied() {
    common::run(|handle| async move {
        struct Case {
            name: &'static str,
            extra: &'static str,
            want_refused: usize,
        }
        let cases = [
            Case {
                name: "no limit",
                extra: "",
                want_refused: 0,
            },
            Case {
                name: "a limit of 5 a second lets the burst of 5 through and refuses the rest",
                extra: ", maxRequestsPerSecond: 5",
                want_refused: CALLS - 5,
            },
        ];
        for case in cases {
            let failed = refused(&handle, case.extra).await;
            assert_eq!(failed, case.want_refused, "{}", case.name);
        }
    });
}
