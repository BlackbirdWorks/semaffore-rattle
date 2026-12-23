//! A cache directory written by semaffore is restored here, and what is saved here is the same bytes, so semaffore
//! restores it too. `data/semaffore.*.part` joined holds (path to base64) what what semaffore's `StateDir` saved for one flag set per text of
//! `data/texts.json`, the text being an object key, a connection and an API key.

#![allow(clippy::unwrap_used, clippy::panic)]

mod support;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use sr_config::ApiKey;
use sr_core::cache::{ObjectRecord, SetRecord, SnapshotCache};
use sr_crypto::base64::Encoding;
use sr_file::StateDir;
use sr_json::Value;
use sr_time::Timestamp;
use support::{run, state_dir, At, TempDir};

const TEXTS: &str = include_str!("data/texts.json");

/// `data/semaffore.json`, in parts: one string of 64 KiB or more is refused by the Rattle compiler.
fn saved() -> String {
    let mut text = include_str!("data/semaffore.0.part").to_owned();
    text.push_str(include_str!("data/semaffore.1.part"));
    text.push_str(include_str!("data/semaffore.2.part"));
    text
}

fn texts() -> Vec<String> {
    let Value::Array(texts) = sr_json::parse(TEXTS.as_bytes()).unwrap() else {
        panic!("not a list");
    };
    texts
        .into_iter()
        .map(|text| match text {
            Value::String(text) => text,
            other => panic!("not a text: {other:?}"),
        })
        .collect()
}

fn record(at: usize, text: &str) -> Arc<SetRecord> {
    Arc::new(SetRecord {
        name: format!("n{at}"),
        connection: text.to_owned(),
        id: format!("s-{at:012x}"),
        api_keys: vec![ApiKey::from(text.to_owned())],
        objects: vec![
            ObjectRecord {
                segments: false,
                connection: text.to_owned(),
                key: text.to_owned(),
                body: Arc::from(format!("flag{at}").as_bytes()),
                modified: Some("2024-05-06T07:08:09.120Z".parse().unwrap()),
            },
            ObjectRecord {
                segments: true,
                connection: "c".to_owned(),
                key: "seg.json".to_owned(),
                body: Arc::from(&b"{}"[..]),
                modified: None,
            },
        ],
        modified: None,
    })
}

fn records() -> Vec<Arc<SetRecord>> {
    texts()
        .iter()
        .enumerate()
        .map(|(at, text)| record(at, text))
        .collect()
}

/// Every file of a cache directory, the lock aside.
fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut found = BTreeMap::new();
    for below in ["", "objects"] {
        for entry in std::fs::read_dir(dir.join(below)).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            if entry.file_type().unwrap().is_file() && name != "LOCK" {
                found.insert(
                    format!("{below}/{name}"),
                    std::fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    found
}

/// The directory that semaffore wrote, as [`files`] gives one.
fn written() -> BTreeMap<String, Vec<u8>> {
    let Value::Object(files) = sr_json::parse(saved().as_bytes()).unwrap() else {
        panic!("not an object");
    };
    files
        .into_iter()
        .map(|(name, body)| match body {
            Value::String(body) => (name, Encoding::Standard.decode(&body).unwrap()),
            other => panic!("not a text: {other:?}"),
        })
        .collect()
}

/// That directory on disk, since a restore writes the lock into it.
fn unpack(to: &Path) {
    std::fs::create_dir_all(to.join("objects")).unwrap();
    for (name, body) in written() {
        std::fs::write(to.join(name.trim_start_matches('/')), body).unwrap();
    }
}

#[test]
fn a_directory_that_semaffore_wrote_is_restored() {
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        unpack(&cache);
        let mut restored = state_dir(&handle, &cache).restore().await;
        restored.sort_by(|a, b| a.id.cmp(&b.id));
        let want = records();
        assert_eq!(restored.len(), want.len());
        for (got, want) in restored.iter().zip(&want) {
            assert_eq!(got, want, "{:?}", want.connection);
        }
    });
}

#[test]
fn what_is_saved_here_is_what_semaffore_saves() {
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        let at: Timestamp = "2001-02-03T04:05:06Z".parse().unwrap();
        let mut state = StateDir::new(&handle, &cache, Arc::new(At(at)));
        assert!(state.save(&records()).await);
        let (got, want) = (files(&cache), written());
        assert_eq!(
            got.keys().collect::<Vec<_>>(),
            want.keys().collect::<Vec<_>>()
        );
        for (name, body) in &want {
            assert_eq!(
                got.get(name).map(|b| String::from_utf8_lossy(b)),
                Some(String::from_utf8_lossy(body)),
                "{name}"
            );
        }
    });
}

#[test]
fn an_empty_save_is_what_semaffore_saves() {
    // `snapshot.json` as semaffore wrote it for no flag set
    const WANT: &str = concat!(
        r#"{"etag":"\"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"","#,
        r#""digest":"6d178c1f39690b542f92b51504309388b5cb92647b6a92fcceafbdef878bb874","objects":[],"#,
        r#""snapshot":"YXBpVmVyc2lvbjogc2VtYXBob3JlL3YxCmtpbmQ6IE1hbmlmZXN0CmNoYW5uZWw6IGNvbXB1"#,
        r#"dGVkCmdlbmVyYXRpb246IDEKY3JlYXRlZEF0OiAyMDAxLTAyLTAzVDA0OjA1OjA2WgpvYmplY3RzOiBbXQo=","#,
        r#""version":1}"#
    );
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        let at: Timestamp = "2001-02-03T04:05:06Z".parse().unwrap();
        let mut state = StateDir::new(&handle, &cache, Arc::new(At(at)));
        assert!(state.save(&[]).await);
        let saved = std::fs::read_to_string(cache.join("snapshot.json")).unwrap();
        assert_eq!(saved, WANT);
    });
}
