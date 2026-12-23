//! The walk that holds a path below a directory where the kernel cannot (`cap-std`, `fs/manually/open.rs`): one
//! component at a time, each from a held descriptor, links resolved here. It answers with the errors of `openat2`
//! under `RESOLVE_BENEATH`, so that a caller sees no difference.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use sr_sys::{flags, open_at, read_link};

const ENOENT: i32 = 2;
const EAGAIN: i32 = 11;
const EXDEV: i32 = 18;
const ENOTDIR: i32 = 20;
const ENAMETOOLONG: i32 = 36;
const ELOOP: i32 = 40;
/// The links of one open (`MAXSYMLINKS`, `cap-std` `MAX_SYMLINK_EXPANSIONS`).
const LINKS: u32 = 40;
/// The longest path that the kernel takes, its NUL included.
const PATH_MAX: usize = 4096;
/// The looks at one entry that a rename may disturb before it is a failure.
const DISTURBED: u32 = 128;

enum Part {
    Current,
    Parent,
    Name(OsString),
}

fn errno(number: i32) -> io::Error {
    io::Error::from_raw_os_error(number)
}

struct Walk<'a> {
    root: BorrowedFd<'a>,
    /// The directories below the root that were walked into, the current one last. `..` goes back to a held one,
    /// never to what a rename has put above.
    below: Vec<File>,
    /// What is left to walk, the next part last.
    work: Vec<Part>,
    links: u32,
    /// The end has to be a directory (a trailing `/`).
    directory: bool,
}

impl Walk<'_> {
    fn current(&self) -> BorrowedFd<'_> {
        self.below.last().map_or(self.root, AsFd::as_fd)
    }

    fn open(&self, name: &OsStr, flags: u32) -> io::Result<File> {
        open_at(self.current(), Path::new(name), flags, 0).map(File::from)
    }

    /// Puts the parts of `path`, the walked one or the target of a link, before what is left.
    fn push(&mut self, path: &[u8]) -> io::Result<()> {
        if path.first() == Some(&b'/') {
            return Err(errno(EXDEV));
        }
        if self.work.is_empty() && path.last() == Some(&b'/') {
            self.directory = true;
        }
        let parts = path.split(|b| *b == b'/').rev().filter(|p| !p.is_empty());
        self.work.extend(parts.map(|part| match part {
            b"." => Part::Current,
            b".." => Part::Parent,
            name => Part::Name(OsStr::from_bytes(name).to_owned()),
        }));
        Ok(())
    }

    /// `.` and `..` are looked up in the current directory, which needs the right to search it.
    fn search(&self) -> io::Result<()> {
        self.open(OsStr::new("."), flags::PATH).map(drop)
    }

    /// Walks over the entry `name`: the opened file when it is the end.
    fn step(&mut self, name: &OsStr, flags: u32) -> io::Result<Option<File>> {
        let directory = self.directory || flags & flags::DIRECTORY != 0;
        for _ in 0..DISTURBED {
            let entry = self.open(name, flags::PATH | flags::NOFOLLOW)?;
            let meta = entry.metadata()?;
            let last = self.work.is_empty();
            if meta.is_symlink() {
                if last && !self.directory && flags & flags::NOFOLLOW != 0 {
                    return match (flags & flags::DIRECTORY != 0, flags & flags::PATH != 0) {
                        (true, _) => Err(errno(ENOTDIR)),
                        (false, true) => Ok(Some(entry)),
                        (false, false) => Err(errno(ELOOP)),
                    };
                }
                if self.links == LINKS {
                    return Err(errno(ELOOP));
                }
                self.links = self.links.saturating_add(1);
                // read from the descriptor: the link that was judged, whatever has the name now
                let target = read_link(entry.as_fd())?;
                self.push(target.as_os_str().as_bytes())?;
                return Ok(None);
            }
            if !meta.is_dir() && (!last || directory) {
                return Err(errno(ENOTDIR));
            }
            if !last {
                self.below.push(entry);
                return Ok(None);
            }
            if flags & flags::PATH != 0 {
                return Ok(Some(entry));
            }
            match self.open(name, flags | flags::NOFOLLOW) {
                // a link took its place since the look
                Err(error) if matches!(error.raw_os_error(), Some(ELOOP | ENOTDIR)) => {}
                opened => return opened.map(Some),
            }
        }
        Err(errno(EAGAIN))
    }
}

/// What `path` below `root` leads to, opened with `flags`.
pub(crate) fn open(root: BorrowedFd<'_>, path: &Path, flags: u32) -> io::Result<File> {
    let bytes = path.as_os_str().as_bytes();
    if bytes.contains(&0) {
        return Err(io::Error::from(ErrorKind::InvalidInput));
    }
    if bytes.len() >= PATH_MAX {
        return Err(errno(ENAMETOOLONG));
    }
    if bytes.is_empty() {
        return Err(errno(ENOENT));
    }
    let mut walk = Walk {
        root,
        below: Vec::new(),
        work: Vec::new(),
        links: 0,
        directory: false,
    };
    walk.push(bytes)?;
    while let Some(part) = walk.work.pop() {
        match part {
            Part::Current => walk.search()?,
            Part::Parent => {
                walk.search()?;
                if walk.below.pop().is_none() {
                    return Err(errno(EXDEV));
                }
            }
            Part::Name(name) => {
                if let Some(file) = walk.step(&name, flags)? {
                    return Ok(file);
                }
            }
        }
    }
    // the path ended in `.` or `..`
    walk.open(OsStr::new("."), flags)
}
