//! What the file source says about a root, a set prefix and a link (semaphore `filestore`, each row run there): a
//! failure keeps what was read, an empty listing removes it.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

mod support;

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::Path;
use std::sync::Arc;

use sr_core::cache::{ObjectRecord, SetRecord, SnapshotCache};
use sr_core::source::{Source, SourceError};
use sr_file::FileSource;
use support::{run, state_dir, TempDir, RESOLUTIONS};

#[derive(Debug, PartialEq, Eq)]
enum Want {
    Listed(&'static [&'static str]),
    Failed(SourceError),
}

struct Case {
    name: &'static str,
    change: fn(&Path),
    want: Want,
    needs_permissions: bool,
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn replace_prefix(base: &Path, make: fn(&Path)) {
    std::fs::rename(base.join("root/sets"), base.join("real")).unwrap();
    make(base);
}

fn cases() -> Vec<Case> {
    let case = |name, change, want| Case {
        name,
        change,
        want,
        needs_permissions: false,
    };
    let denied = |name, change, want| Case {
        needs_permissions: true,
        ..case(name, change, want)
    };
    vec![
        case("as made", |_| {}, Want::Listed(&["sets/a.yaml"])),
        case(
            "root missing",
            |base| std::fs::rename(base.join("root"), base.join("away")).unwrap(),
            Want::Failed(SourceError::RootUnavailable),
        ),
        case(
            "root is a file",
            |base| {
                std::fs::rename(base.join("root"), base.join("away")).unwrap();
                std::fs::write(base.join("root"), "").unwrap();
            },
            Want::Failed(SourceError::RootUnavailable),
        ),
        denied(
            "root mode 000",
            |base| mode(&base.join("root"), 0o000),
            Want::Failed(SourceError::RootUnavailable),
        ),
        denied(
            "root without the read bit",
            |base| mode(&base.join("root"), 0o100),
            Want::Failed(SourceError::RootUnavailable),
        ),
        denied(
            "prefix without the read bit",
            |base| mode(&base.join("root/sets"), 0o100),
            Want::Failed(SourceError::Denied),
        ),
        case(
            "prefix removed",
            |base| std::fs::remove_dir_all(base.join("root/sets")).unwrap(),
            Want::Listed(&[]),
        ),
        case(
            "prefix is a file",
            |base| {
                replace_prefix(base, |base| {
                    std::fs::write(base.join("root/sets"), "").unwrap();
                });
            },
            Want::Listed(&[]),
        ),
        case(
            "prefix is a looping link",
            |base| {
                replace_prefix(base, |base| {
                    symlink("sets", base.join("root/sets")).unwrap();
                });
            },
            Want::Failed(SourceError::Denied),
        ),
        case(
            "prefix is a relative link inside the root",
            |base| {
                std::fs::rename(base.join("root/sets"), base.join("root/real")).unwrap();
                symlink("real", base.join("root/sets")).unwrap();
            },
            Want::Listed(&["sets/a.yaml"]),
        ),
        case(
            "prefix is an absolute link",
            |base| {
                replace_prefix(base, |base| {
                    symlink(base.join("real"), base.join("root/sets")).unwrap();
                });
            },
            Want::Failed(SourceError::Denied),
        ),
        case(
            "prefix is a link out of the root",
            |base| {
                replace_prefix(base, |base| {
                    symlink("../real", base.join("root/sets")).unwrap();
                });
            },
            Want::Failed(SourceError::Denied),
        ),
    ]
}

#[test]
fn a_listing_fails_or_is_empty_as_semaphores() {
    run(|handle| async move {
        for (how, case) in RESOLUTIONS
            .iter()
            .flat_map(|how| cases().into_iter().map(move |case| (*how, case)))
        {
            let base = TempDir::new();
            std::fs::create_dir_all(base.path().join("root/sets")).unwrap();
            std::fs::write(base.path().join("root/sets/a.yaml"), "a").unwrap();
            (case.change)(base.path());
            // root reads any directory: there is nothing to show then
            let probe = base.path().join("probe");
            std::fs::write(&probe, "").unwrap();
            mode(&probe, 0o000);
            let privileged = std::fs::read(&probe).is_ok();
            let got = if case.needs_permissions && privileged {
                None
            } else {
                let source =
                    FileSource::new(&handle, base.path().join("root")).with_resolution(how);
                Some(match source.list("sets/").await {
                    Ok(found) => Ok(found.into_iter().map(|o| o.key).collect::<Vec<_>>()),
                    Err(err) => Err(err),
                })
            };
            for dir in ["root", "root/sets"] {
                let path = base.path().join(dir);
                if path.is_dir() {
                    mode(&path, 0o700);
                }
            }
            let want = match case.want {
                Want::Listed(keys) => Ok(keys.iter().map(|k| (*k).to_owned()).collect()),
                Want::Failed(err) => Err(err),
            };
            if let Some(got) = got {
                assert_eq!(got, want, "{} {how:?}", case.name);
            }
        }
    });
}

#[test]
fn a_file_link_is_read_only_inside_the_root() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            target: &'static str,
            want: Result<&'static str, SourceError>,
        }
        let cases = [
            Case {
                name: "a relative link inside",
                target: "in.yaml",
                want: Ok("in"),
            },
            Case {
                name: "a relative link out",
                target: "../out.yaml",
                want: Err(SourceError::Denied),
            },
        ];
        for (how, case) in RESOLUTIONS
            .iter()
            .flat_map(|how| cases.iter().map(move |case| (*how, case)))
        {
            let base = TempDir::new();
            std::fs::create_dir(base.path().join("root")).unwrap();
            std::fs::write(base.path().join("root/in.yaml"), "in").unwrap();
            std::fs::write(base.path().join("out.yaml"), "out").unwrap();
            symlink(case.target, base.path().join("root/a.yaml")).unwrap();
            let source = FileSource::new(&handle, base.path().join("root")).with_resolution(how);
            let got = source.read("a.yaml").await.map(|object| object.body);
            assert_eq!(
                got,
                case.want.clone().map(|s| s.as_bytes().to_vec()),
                "{} {how:?}",
                case.name
            );
        }
    });
}

#[test]
fn a_link_planted_at_objects_is_neither_written_nor_cleared() {
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        let outside = base.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        // the name of an object that no snapshot names: a save removes such a file from its own directory
        let other = "0".repeat(64);
        std::fs::write(outside.join(&other), "theirs").unwrap();
        let mut state = state_dir(&handle, &cache);
        assert!(state.save(&[]).await, "the first save");
        std::fs::remove_dir(cache.join("objects")).unwrap();
        symlink(&outside, cache.join("objects")).unwrap();
        assert!(!state.save(&[]).await, "the save through the link");
        let left: Vec<String> = std::fs::read_dir(&outside)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(left, [other]);
    });
}

/// Semaphore `statedir` over `os.Root`: the directory that was locked is the one that is written and cleared, also
/// when a link to another cache directory takes its path.
#[test]
fn a_link_that_takes_the_place_of_the_held_directory_is_not_followed() {
    run(|handle| async move {
        let base = TempDir::new();
        let (cache, moved, theirs) = (
            base.path().join("cache"),
            base.path().join("moved"),
            base.path().join("theirs"),
        );
        // another cache directory, with an object that its snapshot does not name
        let other = "0".repeat(64);
        assert!(state_dir(&handle, &theirs).save(&[]).await, "their save");
        std::fs::write(theirs.join("objects").join(&other), "theirs").unwrap();
        let mut state = state_dir(&handle, &cache);
        assert!(state.save(&[]).await, "the first save");
        std::fs::rename(&cache, &moved).unwrap();
        symlink(&theirs, &cache).unwrap();
        std::fs::remove_file(moved.join("snapshot.json")).unwrap();
        assert!(state.save(&[]).await, "the save after the swap");
        let got = (
            theirs.join("objects").join(&other).exists(),
            moved.join("snapshot.json").exists(),
        );
        assert_eq!(got, (true, true), "theirs is left, ours is written");
    });
}

fn record(key: String, body: usize) -> Arc<SetRecord> {
    Arc::new(SetRecord {
        name: "a".to_owned(),
        connection: "c".to_owned(),
        id: "s-000000000000".to_owned(),
        api_keys: Vec::new(),
        objects: vec![ObjectRecord {
            segments: false,
            connection: "c".to_owned(),
            key,
            body: vec![b'a'; body].into(),
            modified: None,
        }],
        modified: None,
    })
}

#[test]
fn a_copy_that_could_not_be_restored_does_not_replace_the_saved_one() {
    run(|handle| async move {
        const OVER: usize = (16 << 20) + 1;
        struct Case {
            name: &'static str,
            key: usize,
            body: usize,
        }
        let cases = [
            Case {
                name: "the snapshot is over its bound",
                key: OVER,
                body: 1,
            },
            Case {
                name: "an object is over its bound",
                key: 1,
                body: OVER,
            },
        ];
        for case in cases {
            let base = TempDir::new();
            let cache = base.path().join("cache");
            let mut state = state_dir(&handle, &cache);
            assert!(state.save(&[]).await, "{}: the first save", case.name);
            let before = std::fs::read(cache.join("snapshot.json")).unwrap();
            let large = record("k".repeat(case.key), case.body);
            assert!(!state.save(&[large]).await, "{}", case.name);
            let after = std::fs::read(cache.join("snapshot.json")).unwrap();
            assert_eq!(after, before, "{}", case.name);
        }
    });
}

/// Semaphore `filestore.List` over `os.Root`: a file that goes between the read of the directory and the look at it is
/// no failure of the listing. The files around it are listed, however often it comes and goes.
#[test]
fn a_file_that_vanishes_during_a_listing_does_not_empty_the_source() {
    run(|handle| async move {
        use std::sync::atomic::{AtomicBool, Ordering};

        let base = TempDir::new();
        // enough files that the look at one of them often comes after it has gone
        let coming: Vec<_> = (0..64)
            .map(|i| base.path().join(format!("b{i}.yaml")))
            .collect();
        for name in ["a.yaml", "c.yaml"] {
            std::fs::write(base.path().join(name), "x").unwrap();
        }
        let done = Arc::new(AtomicBool::new(false));
        let churn = std::thread::spawn({
            let done = Arc::clone(&done);
            move || {
                while !done.load(Ordering::Relaxed) {
                    for path in &coming {
                        std::fs::write(path, "x").unwrap();
                    }
                    for path in &coming {
                        std::fs::remove_file(path).unwrap();
                    }
                }
            }
        });
        let mut wrong = None;
        for round in 0..4000 {
            let how = RESOLUTIONS[round % 2];
            let source = FileSource::new(&handle, base.path()).with_resolution(how);
            match source.list("").await {
                Ok(found) => {
                    let kept = found
                        .iter()
                        .filter(|o| o.key == "a.yaml" || o.key == "c.yaml");
                    if kept.count() != 2 {
                        wrong = Some(format!("{how:?}: a file that stayed is not listed"));
                    }
                }
                Err(err) => wrong = Some(format!("{how:?}: {err}")),
            }
            if wrong.is_some() {
                break;
            }
        }
        done.store(true, Ordering::Relaxed);
        churn.join().unwrap();
        assert_eq!(wrong, None);
    });
}

#[test]
fn a_directory_of_thousands_of_entries_is_listed_whole() {
    run(|handle| async move {
        let root = TempDir::new();
        let want: Vec<String> = (0..5000).map(|at| format!("entry-{at:05}")).collect();
        for name in &want {
            std::fs::write(root.path().join(name), "").unwrap();
        }
        for how in RESOLUTIONS {
            let source = FileSource::new(&handle, root.path()).with_resolution(how);
            let found = source.list("").await.unwrap();
            let keys: Vec<String> = found.into_iter().map(|o| o.key).collect();
            assert_eq!(keys, want, "{how:?}");
        }
    });
}

/// A key is text: a name that is not UTF-8 is listed with U+FFFD for what is not (semaffore `to_string_lossy`).
#[test]
fn a_name_that_is_not_text_is_listed_with_replacement_characters() {
    run(|handle| async move {
        let root = TempDir::new();
        let dir = root.path().join(OsStr::from_bytes(b"d\xff"));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join(OsStr::from_bytes(b"a\xfe.yaml")), "a").unwrap();
        for how in RESOLUTIONS {
            let source = FileSource::new(&handle, root.path()).with_resolution(how);
            let found = source.list("").await.unwrap();
            let keys: Vec<(String, Option<u64>)> =
                found.into_iter().map(|o| (o.key, o.size)).collect();
            assert_eq!(
                keys,
                [("d\u{fffd}/a\u{fffd}.yaml".to_owned(), Some(1))],
                "{how:?}"
            );
        }
    });
}

/// The entries of a folder are looked at one by one, directories too: one that can be read and not searched refuses.
#[test]
fn a_folder_that_cannot_be_searched_is_refused_with_only_directories_in_it() {
    run(|handle| async move {
        let root = TempDir::new();
        let folder = root.path().join("sets");
        std::fs::create_dir_all(folder.join("sub")).unwrap();
        mode(&folder, 0o400);
        // the super user searches it all the same
        let privileged = std::fs::metadata(folder.join("sub")).is_ok();
        for how in RESOLUTIONS {
            let source = FileSource::new(&handle, root.path()).with_resolution(how);
            let got = source.list_folder("sets/", None).await;
            if !privileged {
                let got = got.map(|page| page.entries.len());
                assert_eq!(got, Err(SourceError::Denied), "{how:?}");
            }
        }
        mode(&folder, 0o700);
    });
}

/// A directory that goes while the listing walks it is one that is not there.
#[test]
fn a_directory_removed_while_it_is_listed_is_no_failure() {
    run(|handle| async move {
        use std::sync::atomic::{AtomicBool, Ordering};

        let base = TempDir::new();
        std::fs::write(base.path().join("a.yaml"), "x").unwrap();
        let done = Arc::new(AtomicBool::new(false));
        let churn = std::thread::spawn({
            let (done, dir) = (Arc::clone(&done), base.path().join("sub"));
            move || {
                while !done.load(Ordering::Relaxed) {
                    std::fs::create_dir(&dir).unwrap();
                    for at in 0..64 {
                        std::fs::write(dir.join(format!("{at}.yaml")), "x").unwrap();
                    }
                    std::fs::remove_dir_all(&dir).unwrap();
                }
            }
        });
        let mut wrong = None;
        for round in 0..2000 {
            let how = RESOLUTIONS[round % 2];
            let source = FileSource::new(&handle, base.path()).with_resolution(how);
            match source.list("").await {
                Ok(found) if found.iter().any(|o| o.key == "a.yaml") => {}
                Ok(_) => wrong = Some(format!("{how:?}: the file that stayed is not listed")),
                Err(err) => wrong = Some(format!("{how:?}: {err}")),
            }
            if wrong.is_some() {
                break;
            }
        }
        done.store(true, Ordering::Relaxed);
        churn.join().unwrap();
        assert_eq!(wrong, None);
    });
}
