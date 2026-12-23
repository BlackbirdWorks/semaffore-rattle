//! A reload cannot add a connection, whichever block names it.

#![allow(clippy::unwrap_used)]

mod common;

use common::{run, TempDir};
use semaffore::app::RunError;
use semaffore::reload::{read_again, Outcome};
use sr_config::{Bootstrap, ConfigError, Overrides};

const RUNNING: &str = "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n";

#[test]
fn a_reload_that_names_a_new_connection_is_refused() {
    let cases = [
        ("the same file", RUNNING, false),
        (
            "a new connection used by the flag sources",
            "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: more, key: a.yaml}]\n",
            true,
        ),
        (
            "a new connection used only by the segments of the default flag set",
            "version: 2\nconnections:\n  fs: {type: file, path: data}\n  more: {type: file, path: other}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: more, key: s.yaml}]\n",
            true,
        ),
        (
            "segments on a connection that runs",
            "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n  segments: [{connection: fs, key: s.yaml}]\n",
            false,
        ),
    ];
    run(|handle| async move {
        for (name, next, want_refused) in cases {
            let dir = TempDir::new();
            let path = dir.path().join("bootstrap.yaml");
            std::fs::write(&path, next).unwrap();
            let running = Bootstrap::from_yaml(RUNNING).unwrap();
            let got = read_again(&handle, &path, &Overrides::default(), &running, &|_| None).await;
            let refused = matches!(
                &got,
                Err(RunError::Config(ConfigError::Invalid { path, .. })) if path == "flagSets.sources"
            );
            assert_eq!(refused, want_refused, "{name}: {got:?}");
            if !want_refused {
                assert!(
                    matches!(
                        got.as_ref().map(|read| &read.outcome),
                        Ok(Outcome::Unchanged | Outcome::NeedsRestart(_))
                    ),
                    "{name}: {got:?}"
                );
            }
        }
    });
}
