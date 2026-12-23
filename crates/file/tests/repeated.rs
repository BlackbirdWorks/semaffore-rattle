//! A flag set that names a file twice, over a save and a restore of the cache directory.

#![allow(clippy::unwrap_used, clippy::panic)]

mod support;

use std::sync::Arc;

use sr_core::cache::{set_id, ObjectRecord, SetRecord, SnapshotCache};
use sr_crypto::base64::Encoding;
use sr_file::StateDir;
use sr_time::Timestamp;
use support::{run, state_dir, At, TempDir};

#[test]
fn a_file_that_is_named_again_is_restored_where_it_is_named_last() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            segments: bool,
            saved: &'static [&'static str],
            want: &'static [&'static str],
        }
        let cases = [
            Case {
                name: "a flag file",
                segments: false,
                saved: &["a.yaml", "b.yaml", "a.yaml"],
                want: &["b.yaml", "a.yaml"],
            },
            Case {
                name: "a segments file",
                segments: true,
                saved: &["f.yaml", "a.yaml", "b.yaml", "a.yaml"],
                want: &["f.yaml", "b.yaml", "a.yaml"],
            },
        ];
        for case in cases {
            let dir = TempDir::new();
            let set = Arc::new(SetRecord {
                name: "s".to_owned(),
                connection: "c".to_owned(),
                id: set_id(Some(("c", "sets/s.yaml"))),
                api_keys: Vec::new(),
                objects: case
                    .saved
                    .iter()
                    .map(|key| ObjectRecord {
                        // a flag set is saved only with a flag file
                        segments: case.segments && *key != "f.yaml",
                        connection: "c".to_owned(),
                        key: (*key).to_owned(),
                        body: Arc::from(key.as_bytes()),
                        modified: None,
                    })
                    .collect(),
                modified: None,
            });
            let mut writer = state_dir(&handle, dir.path().join("cache"));
            assert!(writer.save(&[set]).await, "{}", case.name);
            drop(writer);
            let restored = state_dir(&handle, dir.path().join("cache")).restore().await;
            let keys: Vec<&str> = restored
                .iter()
                .flat_map(|set| &set.objects)
                .map(|object| object.key.as_str())
                .collect();
            assert_eq!(keys, case.want, "{}", case.name);
        }
    });
}

#[test]
fn a_saved_generation_is_dated_by_the_clock_it_was_given() {
    run(|handle| async move {
        let dir = TempDir::new();
        let at: Timestamp = "2001-02-03T04:05:06Z".parse().unwrap();
        let mut state = StateDir::new(&handle, dir.path().join("cache"), Arc::new(At(at)));
        let set = Arc::new(SetRecord {
            name: "s".to_owned(),
            connection: "c".to_owned(),
            id: set_id(Some(("c", "sets/s.yaml"))),
            api_keys: Vec::new(),
            objects: Vec::new(),
            modified: None,
        });
        assert!(state.save(&[set]).await);
        let saved = std::fs::read(dir.path().join("cache/snapshot.json")).unwrap();
        let envelope = sr_json::parse(&saved).unwrap();
        let sr_json::Value::Object(envelope) = envelope else {
            panic!("not an object");
        };
        let Some(sr_json::Value::String(snapshot)) = envelope.get("snapshot") else {
            panic!("no snapshot");
        };
        let document = String::from_utf8(Encoding::Standard.decode(snapshot).unwrap()).unwrap();
        assert!(
            document.contains("createdAt: 2001-02-03T04:05:06Z"),
            "{document}"
        );
    });
}
