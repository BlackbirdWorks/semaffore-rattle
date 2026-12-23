#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use sr_sys::{
    flags, lock_exclusive, make_dir_at, names, next_names, nul_terminated, open_at, open_beneath,
    read_link, remove_dir_at, remove_file_at, rename_at,
};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("sr-sys-{name}-{}", std::process::id()));
        // A test that panics under Rattle aborts and leaves its directory, and a sandbox gives process ids again.
        let _ = std::fs::remove_dir_all(&path);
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

/// One `linux_dirent64` as the kernel writes it, padded to 8 bytes.
fn dirent(name: &[u8]) -> Vec<u8> {
    let length = (19 + name.len() + 1).next_multiple_of(8);
    let mut record = vec![0; length];
    record[16..18].copy_from_slice(&u16::try_from(length).unwrap().to_ne_bytes());
    record[19..19 + name.len()].copy_from_slice(name);
    record
}

#[test]
fn the_records_of_a_directory_are_read_within_their_bounds() {
    let two = [dirent(b"."), dirent(b"a"), dirent(b".."), dirent(b"\xff b")].concat();
    let mut long = dirent(b"a");
    long[16..18].copy_from_slice(&200_u16.to_ne_bytes());
    let mut short = dirent(b"a");
    short[16..18].copy_from_slice(&4_u16.to_ne_bytes());
    let mut endless = dirent(b"abcd");
    endless[19..].fill(b'x');
    type Want<'a> = Option<Vec<&'a [u8]>>;
    let cases: [(&str, &[u8], Want); 6] = [
        ("nothing", b"", Some(vec![])),
        ("two names and the dots", &two, Some(vec![b"a", b"\xff b"])),
        ("a cut off header", &two[..10], None),
        ("a length past the end", &long, None),
        ("a length under the header", &short, None),
        ("a name without its end", &endless, None),
    ];
    for (name, records, want) in cases {
        let got = names(records).map_err(|error| error.kind());
        let want = want
            .map(|names| {
                names
                    .iter()
                    .map(|n| OsStr::from_bytes(n).to_owned())
                    .collect::<Vec<_>>()
            })
            .ok_or(ErrorKind::InvalidData);
        assert_eq!(got, want, "{name}");
    }
}

fn all_names(directory: &File) -> (usize, Vec<OsString>) {
    let (mut reads, mut found) = (0, Vec::new());
    while let Some(names) = next_names(directory.as_fd()).unwrap() {
        reads += 1;
        found.extend(names);
    }
    found.sort();
    (reads, found)
}

#[test]
fn a_directory_is_read_over_as_many_buffers_as_it_needs() {
    let base = Scratch::new("many");
    assert_eq!(
        all_names(&File::open(&base.0).unwrap()).1,
        Vec::<OsString>::new(),
        "empty"
    );
    let want: Vec<OsString> = (0..5000)
        .map(|at| format!("entry-{at:05}").into())
        .collect();
    for name in &want {
        std::fs::write(base.0.join(name), "").unwrap();
    }
    let (reads, got) = all_names(&File::open(&base.0).unwrap());
    assert!(reads > 1, "one buffer held 5000 names");
    assert_eq!(got, want);
}

#[test]
fn a_directory_removed_while_it_is_read_ends() {
    let base = Scratch::new("removed");
    let gone = base.0.join("gone");
    std::fs::create_dir(&gone).unwrap();
    for at in 0..5000 {
        std::fs::write(gone.join(format!("entry-{at:05}")), "").unwrap();
    }
    let directory = File::open(&gone).unwrap();
    assert!(
        next_names(directory.as_fd()).unwrap().is_some(),
        "the first read"
    );
    std::fs::remove_dir_all(&gone).unwrap();
    assert_eq!(next_names(directory.as_fd()).unwrap(), None);
}

#[test]
fn entries_are_made_renamed_and_removed_below_a_held_directory() {
    let base = Scratch::new("entries");
    let held = File::open(&base.0).unwrap();
    let at = held.as_fd();
    let number = |done: std::io::Result<()>| done.map_err(|e| e.raw_os_error().unwrap_or(0));
    assert_eq!(
        number(make_dir_at(at, Path::new("d"), 0o700)),
        Ok(()),
        "made"
    );
    assert_eq!(
        number(make_dir_at(at, Path::new("d"), 0o700)),
        Err(17),
        "twice"
    );
    std::fs::write(base.0.join("d/a"), "a").unwrap();
    assert_eq!(
        number(rename_at(at, Path::new("d/a"), Path::new("b"))),
        Ok(()),
        "moved"
    );
    assert_eq!(std::fs::read(base.0.join("b")).unwrap(), b"a");
    assert_eq!(
        number(remove_dir_at(at, Path::new("b"))),
        Err(20),
        "not a directory"
    );
    assert_eq!(
        number(remove_file_at(at, Path::new("d"))),
        Err(21),
        "a directory"
    );
    assert_eq!(
        number(remove_file_at(at, Path::new("b"))),
        Ok(()),
        "file removed"
    );
    assert_eq!(
        number(remove_dir_at(at, Path::new("d"))),
        Ok(()),
        "directory removed"
    );
    assert_eq!(
        std::fs::read_dir(&base.0).unwrap().count(),
        0,
        "nothing is left"
    );
}

#[test]
fn a_path_is_terminated_for_the_kernel_and_one_with_a_nul_inside_is_refused() {
    type Want<'a> = Result<&'a [u8], ErrorKind>;
    let cases: [(&str, &[u8], Want); 4] = [
        ("a name", b"a", Ok(b"a\0")),
        ("nothing", b"", Ok(b"\0")),
        ("a nul inside", b"a\0b", Err(ErrorKind::InvalidInput)),
        ("a nul at the end", b"a\0", Err(ErrorKind::InvalidInput)),
    ];
    for (name, path, want) in cases {
        let got = nul_terminated(Path::new(OsStr::from_bytes(path)));
        assert_eq!(
            got.map(|path| path.as_bytes_with_nul().to_vec())
                .map_err(|e| e.kind()),
            want.map(<[u8]>::to_vec),
            "{name}"
        );
    }
    let base = Scratch::new("nul");
    let held = File::open(&base.0).unwrap();
    let (at, bad, good) = (held.as_fd(), Path::new("a\0b"), Path::new("a"));
    let kind = |done: std::io::Result<()>| done.map_err(|e| e.kind());
    let calls = [
        (
            "open_beneath",
            kind(open_beneath(at, bad, flags::PATH).map(drop)),
        ),
        ("open_at", kind(open_at(at, bad, flags::PATH, 0).map(drop))),
        ("make_dir_at", kind(make_dir_at(at, bad, 0o700))),
        ("rename_at from", kind(rename_at(at, bad, good))),
        ("rename_at to", kind(rename_at(at, good, bad))),
        ("remove_file_at", kind(remove_file_at(at, bad))),
        ("remove_dir_at", kind(remove_dir_at(at, bad))),
    ];
    for (name, got) in calls {
        assert_eq!(got, Err(ErrorKind::InvalidInput), "{name}");
    }
}
