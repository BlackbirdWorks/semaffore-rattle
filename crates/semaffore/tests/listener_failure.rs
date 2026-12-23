//! A listener that ends with an error stops the relay: the other one is drained, the error names the failed listener,
//! and a second error is logged, not dropped.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

mod common;

use std::io;
use std::sync::{Arc, Mutex};

use semaffore::app::{join_listeners, RunError};
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::watch;

fn failure(role: &'static str) -> RunError {
    RunError::Listen {
        role,
        address: "127.0.0.1:1".to_owned(),
        source: io::Error::other("accept failed"),
    }
}

/// A listener that serves until it is told to halt, and records that it drained.
async fn serves(
    mut halted: watch::Receiver<bool>,
    drained: Arc<Mutex<bool>>,
) -> Result<(), RunError> {
    let _ = halted.wait_for(|stop| *stop).await;
    if let Ok(mut flag) = drained.lock() {
        *flag = true;
    }
    Ok(())
}

#[test]
fn a_failing_listener_drains_the_other_and_names_itself() {
    common::run(|_| async move {
        for failing in ["main", "ops"] {
            let (halt, halted) = watch::channel(false);
            let drained = Arc::new(Mutex::new(false));
            let other = serves(halted, Arc::clone(&drained));
            let log = Logger::disabled();
            let result = if failing == "main" {
                join_listeners(&log, async { Err(failure("main")) }, other, &halt).await
            } else {
                join_listeners(&log, other, async { Err(failure("ops")) }, &halt).await
            };
            let text = result.map_or_else(|e| e.to_string(), |()| String::new());
            assert!(
                text.starts_with(&format!("{failing} listener 127.0.0.1:1")),
                "{failing}: {text}"
            );
            assert_eq!(drained.lock().map(|d| *d).ok(), Some(true), "{failing}");
        }
    });
}

#[test]
fn a_second_failure_is_logged_and_the_first_is_returned() {
    common::run(|_| async move {
        let logged = Capture::default();
        let log = Logger::new(Format::Text, Level::Info, Arc::new(logged.clone()));
        let (halt, _halted) = watch::channel(false);
        let result = join_listeners(
            &log,
            async { Err(failure("main")) },
            async {
                sr_rt::yield_now().await;
                Err(failure("ops"))
            },
            &halt,
        )
        .await;
        let text = result.map_or_else(|e| e.to_string(), |()| String::new());
        assert!(text.starts_with("main listener"), "{text}");
        let log = logged.text();
        assert!(log.contains("ERROR"), "{log}");
        assert!(log.contains("ops listener 127.0.0.1:1"), "{log}");
    });
}

#[test]
fn clean_ends_stay_clean() {
    common::run(|_| async move {
        let (halt, _halted) = watch::channel(false);
        let log = Logger::disabled();
        let result = join_listeners(&log, async { Ok(()) }, async { Ok(()) }, &halt).await;
        assert!(result.is_ok());
    });
}
