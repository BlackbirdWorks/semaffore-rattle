//! What is refused and the line that says why, and the parts of the source that the ported rows do not reach.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod support;

use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use sr_core::cache::{set_id, ObjectRecord, SetRecord, SnapshotCache};
use sr_core::source::{Source, SourceError};
use sr_crypto::sha256::sha256;
use sr_file::{FileSource, StateDir};
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::Handle;
use support::{run, state_dir, TempDir, RESOLUTIONS};

fn logged(handle: &Handle, dir: &Path) -> (StateDir, Capture) {
    let capture = Capture::default();
    let log = Logger::new(Format::Text, Level::Debug, Arc::new(capture.clone()));
    (state_dir(handle, dir).with_logger(log), capture)
}

fn one_set() -> Arc<SetRecord> {
    Arc::new(SetRecord {
        name: "s".to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", "sets/s.yaml"))),
        api_keys: Vec::new(),
        objects: vec![ObjectRecord {
            segments: false,
            connection: "c".to_owned(),
            key: "a.toml".to_owned(),
            body: Arc::from(&b"body"[..]),
            modified: None,
        }],
        modified: None,
    })
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn a_refused_directory_is_logged_once_with_its_reason() {
    struct Case {
        name: &'static str,
        make: fn(&Path),
        reason: &'static str,
    }
    let cases = [
        Case {
            name: "another version",
            make: |dir| std::fs::write(dir.join("VERSION"), "other\n").unwrap(),
            reason: "foreign-version",
        },
        Case {
            name: "files of someone else",
            make: |dir| std::fs::write(dir.join("x"), "").unwrap(),
            reason: "unsafe",
        },
        Case {
            name: "open to everyone",
            make: |dir| mode(dir, 0o777),
            reason: "unsafe",
        },
        Case {
            name: "a link at LOCK",
            make: |dir| std::os::unix::fs::symlink("x", dir.join("LOCK")).unwrap(),
            reason: "unsafe",
        },
    ];
    run(|handle| async move {
        for case in cases {
            let base = TempDir::new();
            let cache = base.path().join("cache");
            std::fs::create_dir(&cache).unwrap();
            mode(&cache, 0o700);
            (case.make)(&cache);
            let (mut state, log) = logged(&handle, &cache);
            assert!(state.restore().await.is_empty(), "{}", case.name);
            assert!(!state.save(&[]).await, "{}", case.name);
            assert!(state.refused(), "{}", case.name);
            assert_eq!(
                log.lines_with("cache directory refused: the relay runs without one"),
                1,
                "{}",
                case.name
            );
            assert!(
                log.text().contains(case.reason),
                "{}: {}",
                case.name,
                log.text()
            );
        }
    });
}

#[test]
fn a_directory_that_another_holds_is_refused_as_locked() {
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        let mut first = state_dir(&handle, &cache);
        assert!(first.save(&[]).await);
        let (mut second, log) = logged(&handle, &cache);
        assert!(!second.save(&[]).await);
        assert!(log.text().contains("locked"), "{}", log.text());
        assert!(format!("{second:?}").contains("cache"));
    });
}

#[test]
fn a_saved_state_that_cannot_be_used_says_so() {
    struct Case {
        name: &'static str,
        change: fn(&Path),
        line: &'static str,
        restored: usize,
    }
    let cases = [
        Case {
            name: "as saved",
            change: |_| {},
            line: "",
            restored: 1,
        },
        Case {
            name: "a directory in the place of the envelope",
            change: |dir| {
                std::fs::remove_file(dir.join("snapshot.json")).unwrap();
                std::fs::create_dir(dir.join("snapshot.json")).unwrap();
            },
            line: "cache directory: the saved state is not usable, starting empty",
            restored: 0,
        },
        Case {
            name: "an envelope that names a field twice",
            change: |dir| {
                let path = dir.join("snapshot.json");
                let text = std::fs::read_to_string(&path).unwrap();
                std::fs::write(path, text.replacen('{', "{\"version\":1,", 1)).unwrap();
            },
            line: "cache directory: the cached copy of the flag data is corrupt, starting empty",
            restored: 0,
        },
        Case {
            name: "an envelope with a field that nobody knows",
            change: |dir| {
                let path = dir.join("snapshot.json");
                let text = std::fs::read_to_string(&path).unwrap();
                let more = "{\"more\":[{\"a\":[1]}],";
                std::fs::write(path, text.replacen('{', more, 1)).unwrap();
            },
            line: "",
            restored: 1,
        },
        Case {
            name: "objects gone",
            change: |dir| {
                std::fs::remove_dir_all(dir.join("objects")).unwrap();
            },
            line: "cache directory: objects discarded, they are fetched again",
            restored: 0,
        },
    ];
    run(|handle| async move {
        for case in cases {
            let base = TempDir::new();
            let cache = base.path().join("cache");
            assert!(state_dir(&handle, &cache).save(&[one_set()]).await);
            (case.change)(&cache);
            let (mut state, log) = logged(&handle, &cache);
            assert_eq!(state.restore().await.len(), case.restored, "{}", case.name);
            if case.line.is_empty() {
                assert_eq!(log.text(), "", "{}", case.name);
            } else {
                assert_eq!(
                    log.lines_with(case.line),
                    1,
                    "{}: {}",
                    case.name,
                    log.text()
                );
            }
        }
    });
}

#[test]
fn a_save_that_fails_says_why() {
    struct Case {
        name: &'static str,
        change: fn(&Path),
        reason: &'static str,
    }
    let cases = [
        Case {
            name: "another version since",
            change: |dir| std::fs::write(dir.join("VERSION"), "other\n").unwrap(),
            reason: "denied",
        },
        Case {
            name: "a full directory in the way",
            change: |dir| {
                std::fs::remove_file(dir.join("snapshot.json")).unwrap();
                std::fs::create_dir(dir.join("snapshot.json")).unwrap();
                std::fs::write(dir.join("snapshot.json/x"), "").unwrap();
            },
            reason: "unsafe",
        },
    ];
    run(|handle| async move {
        for case in cases {
            let base = TempDir::new();
            let cache = base.path().join("cache");
            let (mut state, log) = logged(&handle, &cache);
            assert!(state.save(&[]).await, "{}", case.name);
            (case.change)(&cache);
            assert!(!state.save(&[]).await, "{}", case.name);
            let line = "cache directory: save failed, polling goes on";
            assert_eq!(log.lines_with(line), 1, "{}: {}", case.name, log.text());
            assert!(
                log.text().contains(case.reason),
                "{}: {}",
                case.name,
                log.text()
            );
        }
    });
}

#[test]
fn keys_and_sizes_are_refused_by_name() {
    run(|handle| async move {
        let root = TempDir::new();
        std::fs::write(root.path().join("a"), "a").unwrap();
        File::create(root.path().join("big"))
            .unwrap()
            .set_len((16 << 20) + 1)
            .unwrap();
        for how in RESOLUTIONS {
            let source = FileSource::new(&handle, root.path()).with_resolution(how);
            assert_eq!(source.check_root().await, Ok(()));
            let gone = FileSource::new(&handle, root.path().join("a"));
            assert_eq!(gone.check_root().await, Err(SourceError::RootUnavailable));
            let cases = [
                ("", SourceError::BadKey),
                ("../a", SourceError::BadKey),
                ("/a", SourceError::BadKey),
                ("./a", SourceError::BadKey),
                ("a/", SourceError::NotFound),
                ("a/b", SourceError::NotFound),
                ("big", SourceError::TooLarge),
            ];
            for (key, want) in cases {
                let got = source.read(key).await.map(|o| o.key);
                assert_eq!(got, Err(want), "{key} {how:?}");
            }
            assert_eq!(source.head("..").await.0, Err(SourceError::BadKey));
            assert_eq!(source.list("../x").await, Err(SourceError::BadKey));
            assert_eq!(
                source.list_folder("../", None).await.map(|p| p.next),
                Err(SourceError::BadKey)
            );
        }
    });
}

#[test]
fn a_folder_is_listed_a_thousand_entries_at_a_time() {
    run(|handle| async move {
        let root = TempDir::new();
        for at in 0..1001 {
            std::fs::write(root.path().join(format!("f{at:04}")), "").unwrap();
        }
        for how in RESOLUTIONS {
            let source = FileSource::new(&handle, root.path()).with_resolution(how);
            let first = source.list_folder("", None).await.unwrap();
            assert_eq!(first.entries.len(), 1000);
            assert_eq!(first.next.as_deref(), Some("f0999"));
            let rest = source.list_folder("", first.next.as_deref()).await.unwrap();
            let keys: Vec<_> = rest.entries.iter().map(|o| o.key.as_str()).collect();
            assert_eq!((keys, rest.next), (vec!["f1000"], None), "{how:?}");
        }
    });
}

/// semaphore lists the objects it kept from an older document under `stale`, and they are part of the digest.
#[test]
fn an_envelope_with_stale_entries_holds_with_their_digest() {
    const STALE: &str = concat!(
        r#""stale":[{"name":"n","kind":"flags","format":"yaml","#,
        r#""algorithm":"sha256","sum":"s","more":1}],"#
    );
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        assert!(state_dir(&handle, &cache).save(&[]).await);
        let manifest =
            "apiVersion: semaphore/v1\nchannel: computed\nkind: Manifest\ngeneration: 1\n";
        let mut hashed = Vec::new();
        for part in ["\"e\"", manifest, "stale", "n\0flags\0yaml\0sha256\0s"] {
            hashed.extend_from_slice(format!("{}:{part}", part.len()).as_bytes());
        }
        let digest = sr_core::text::hex(&sha256(&hashed));
        let envelope = format!(
            r#"{{"etag":"\"e\"","digest":"{digest}","objects":[],{STALE}"snapshot":"{}","version":1}}"#,
            sr_crypto::base64::Encoding::Standard.encode(manifest.as_bytes())
        );
        std::fs::write(cache.join("snapshot.json"), envelope).unwrap();
        let (mut state, log) = logged(&handle, &cache);
        assert!(state.restore().await.is_empty());
        assert_eq!(log.text(), "");
    });
}
