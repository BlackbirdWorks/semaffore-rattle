#![allow(clippy::unwrap_used, clippy::panic, clippy::arithmetic_side_effects)]

use std::fs::File;
use std::io::{ErrorKind, Read};
use std::os::fd::AsFd;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use sr_sys::{flags, lock_exclusive, open_at, open_beneath, read_link};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("sr-sys-{name}-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_path_is_opened_only_below_its_directory() {
    let base = Scratch::new("beneath");
    let root = base.0.join("root");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::write(root.join("in"), "in").unwrap();
    std::fs::write(base.0.join("out"), "out").unwrap();
    symlink("../in", root.join("sub/up")).unwrap();
    symlink("../out", root.join("escape")).unwrap();
    symlink(root.join("in"), root.join("absolute")).unwrap();
    symlink("loop", root.join("loop")).unwrap();
    let directory = File::open(&root).unwrap();
    let cases: [(&str, &str, u32, Result<&str, i32>); 9] = [
        ("a file", "in", flags::READ_ONLY, Ok("in")),
        (
            "a relative link inside",
            "sub/up",
            flags::READ_ONLY,
            Ok("in"),
        ),
        ("two dots inside", "sub/../in", flags::READ_ONLY, Ok("in")),
        ("two dots out", "../out", flags::READ_ONLY, Err(18)),
        ("a link out", "escape", flags::READ_ONLY, Err(18)),
        ("an absolute link", "absolute", flags::READ_ONLY, Err(18)),
        (
            "an absolute path",
            "/etc/hostname",
            flags::READ_ONLY,
            Err(18),
        ),
        ("a link loop", "loop", flags::READ_ONLY, Err(40)),
        ("a link not followed", "sub/up", flags::NOFOLLOW, Err(40)),
    ];
    for (name, path, flags, want) in cases {
        let got = open_beneath(directory.as_fd(), Path::new(path), flags)
            .map(|descriptor| {
                let mut text = String::new();
                File::from(descriptor).read_to_string(&mut text).unwrap();
                text
            })
            .map_err(|error| error.raw_os_error().unwrap_or(0));
        assert_eq!(got, want.map(str::to_owned), "{name}");
    }
    let link = open_beneath(
        directory.as_fd(),
        Path::new("escape"),
        flags::PATH | flags::NOFOLLOW,
    )
    .unwrap();
    assert!(File::from(link).metadata().unwrap().is_symlink());
}

#[test]
fn a_lock_is_held_by_one_open_file() {
    let base = Scratch::new("lock");
    let path = base.0.join("LOCK");
    let first = File::create(&path).unwrap();
    let second = File::open(&path).unwrap();
    lock_exclusive(first.as_fd()).unwrap();
    assert_eq!(
        lock_exclusive(second.as_fd()).map_err(|e| e.kind()),
        Err(ErrorKind::WouldBlock)
    );
    drop(first);
    lock_exclusive(second.as_fd()).unwrap();
}

#[test]
fn an_entry_is_opened_by_name_and_a_link_is_read_from_its_descriptor() {
    let base = Scratch::new("at");
    std::fs::write(base.0.join("file"), "in").unwrap();
    symlink("../some/where", base.0.join("link")).unwrap();
    let directory = File::open(&base.0).unwrap();
    let open = |name: &str, flags: u32| {
        open_at(directory.as_fd(), Path::new(name), flags, 0)
            .map_err(|error| error.raw_os_error().unwrap_or(0))
    };
    let cases: [(&str, &str, u32, Result<(), i32>); 4] = [
        ("a file", "file", flags::READ_ONLY, Ok(())),
        ("nothing", "gone", flags::READ_ONLY, Err(2)),
        ("a link not followed", "link", flags::NOFOLLOW, Err(40)),
        (
            "the link itself",
            "link",
            flags::PATH | flags::NOFOLLOW,
            Ok(()),
        ),
    ];
    for (name, entry, flags, want) in cases {
        assert_eq!(open(entry, flags).map(drop), want, "{name}");
    }
    let link = open("link", flags::PATH | flags::NOFOLLOW).unwrap();
    assert_eq!(
        read_link(link.as_fd()).unwrap(),
        PathBuf::from("../some/where")
    );
    let file = open("file", flags::PATH).unwrap();
    assert_eq!(
        read_link(file.as_fd()).map_err(|error| error.raw_os_error()),
        Err(Some(2)),
        "not a link"
    );
    let new = flags::WRITE_ONLY | flags::CREATE | flags::EXCLUSIVE;
    drop(open_at(directory.as_fd(), Path::new("new"), new, 0o600).unwrap());
    let meta = std::fs::metadata(base.0.join("new")).unwrap();
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o777,
        0o600
    );
}
