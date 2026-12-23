//! What is not a regular file where a file is expected never makes a read or a save wait (semaphore `filestore`,
//! which opens without blocking and judges what it opened, and `statedir`).

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::panic,
    clippy::indexing_slicing
)]

mod support;

use std::future::Future;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_core::cache::SnapshotCache;
use sr_core::source::{Source, SourceError};
use sr_file::FileSource;
use sr_rt::{Handle, Runtime, ThreadTimer};
use support::{state_dir, TempDir, RESOLUTIONS};

/// The longest a row waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(20);

/// `work` on a runtime of its own, bounded. A call that hangs in a blocking thread is left behind, not waited for.
fn bounded<T, F: Future<Output = T>>(name: &str, work: impl FnOnce(Handle) -> F) -> T {
    let mut runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    let timer = ThreadTimer::new().unwrap();
    let done = runtime.block_on(sr_rt::timeout(&timer, GUARD, work(handle)));
    runtime.shutdown(Duration::from_secs(1));
    let Ok(done) = done else {
        // the drop of the runtime would wait for the thread that hangs
        std::mem::forget(runtime);
        panic!("{name}: it waited past the bound");
    };
    done
}

/// Whether `mkfifo` made one; false when the machine has no such command.
fn fifo(path: &Path) -> bool {
    Command::new("mkfifo")
        .arg(path)
        .status()
        .is_ok_and(|status| status.success())
}

fn socket(path: &Path) -> bool {
    std::os::unix::net::UnixListener::bind(path).is_ok()
}

#[test]
fn a_flag_file_that_is_not_a_regular_file_is_refused_without_waiting() {
    struct Case {
        name: &'static str,
        make: fn(&Path) -> bool,
    }
    let cases = [
        Case {
            name: "a fifo",
            make: fifo,
        },
        Case {
            name: "a directory",
            make: |path| std::fs::create_dir(path).is_ok(),
        },
        Case {
            name: "a socket",
            make: socket,
        },
        Case {
            name: "a link to a device",
            make: |path| std::os::unix::fs::symlink("/dev/zero", path).is_ok(),
        },
    ];
    for (how, case) in RESOLUTIONS
        .iter()
        .flat_map(|how| cases.iter().map(move |case| (*how, case)))
    {
        let root = TempDir::new();
        if !(case.make)(&root.path().join("a.yaml")) {
            continue;
        }
        let path = root.path().to_owned();
        let got = bounded(case.name, |handle| async move {
            FileSource::new(&handle, path)
                .with_resolution(how)
                .read("a.yaml")
                .await
        });
        assert_eq!(
            got.map(|o| o.body),
            Err(SourceError::Denied),
            "{} {how:?}",
            case.name
        );
    }
}

/// A look before the open could be of the file that was there a moment ago: the open itself must not wait.
#[test]
fn a_flag_file_swapped_with_a_fifo_while_it_is_read_never_hangs_the_read() {
    const READS: usize = 2000;
    let root = TempDir::new();
    let (path, next) = (root.path().join("a.yaml"), root.path().join("next"));
    std::fs::write(&path, "a").unwrap();
    if !fifo(&root.path().join("pipe")) {
        return;
    }
    let done = Arc::new(AtomicBool::new(false));
    let swapper = std::thread::spawn({
        let (done, pipe) = (Arc::clone(&done), root.path().join("pipe"));
        move || {
            while !done.load(Ordering::Relaxed) {
                // a second name of the one fifo, then a regular file, each renamed over the flag file
                let _ = std::fs::hard_link(&pipe, &next);
                let _ = std::fs::rename(&next, &path);
                let _ = std::fs::write(&next, "a");
                let _ = std::fs::rename(&next, &path);
            }
        }
    });
    let under = root.path().to_owned();
    let odd = bounded("swapped", |handle| async move {
        let mut odd = Vec::new();
        for round in 0..READS * 2 {
            let how = RESOLUTIONS[round % 2];
            let source = FileSource::new(&handle, &under).with_resolution(how);
            match source.read("a.yaml").await {
                Ok(_) | Err(SourceError::Denied) => {}
                Err(other) => odd.push((how, other)),
            }
        }
        odd
    });
    done.store(true, Ordering::Relaxed);
    swapper.join().unwrap();
    assert_eq!(odd, [], "swapped");
}

#[test]
fn a_cache_path_that_is_not_what_it_should_be_never_holds_a_save() {
    struct Case {
        name: &'static str,
        /// Replace a path of a saved cache directory.
        at: &'static str,
        make: fn(&Path) -> bool,
        saved: bool,
    }
    let dir: fn(&Path) -> bool = |path| std::fs::create_dir(path).is_ok();
    let full: fn(&Path) -> bool =
        |path| std::fs::create_dir(path).is_ok() && std::fs::write(path.join("x"), "").is_ok();
    let case = |name, at, make, saved| Case {
        name,
        at,
        make,
        saved,
    };
    let cases = [
        case("a fifo at LOCK holds the lock", "LOCK", fifo, true),
        case("a directory at LOCK", "LOCK", dir, false),
        case("a socket at LOCK", "LOCK", socket, false),
        case("a fifo at VERSION", "VERSION", fifo, false),
        case("a directory at VERSION", "VERSION", dir, false),
        case(
            "a fifo at snapshot.json is replaced",
            "snapshot.json",
            fifo,
            true,
        ),
        case(
            "an empty directory at snapshot.json is removed",
            "snapshot.json",
            dir,
            true,
        ),
        case(
            "a full directory at snapshot.json stays",
            "snapshot.json",
            full,
            false,
        ),
        case("a fifo at objects", "objects", fifo, false),
    ];
    for case in cases {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        let under = cache.clone();
        let first = bounded(case.name, |handle| async move {
            state_dir(&handle, under).save(&[]).await
        });
        assert!(first, "{}: first", case.name);
        let path = cache.join(case.at);
        if path.is_dir() {
            std::fs::remove_dir_all(&path).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        if !(case.make)(&path) {
            continue;
        }
        let under = cache.clone();
        let got = bounded(case.name, |handle| async move {
            let mut state = state_dir(&handle, under);
            let _ = state.restore().await;
            state.save(&[]).await
        });
        assert_eq!(got, case.saved, "{}", case.name);
    }
}
