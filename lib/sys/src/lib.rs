//! The system calls under the reactor that `std` does not have, each behind an owning type.
//!
//! There are two implementations of one API: [`cargo`](self) over `libc` (feature `host`) and `rattle/` over
//! `std::os::linux`. Reads, writes, accepts and socket options stay on `std::net`, which both worlds have.

#[cfg(feature = "host")]
#[path = "cargo.rs"]
mod imp;
#[cfg(not(feature = "host"))]
#[path = "rattle/mod.rs"]
mod imp;

pub use imp::{
    connect, lock_exclusive, make_dir_at, open_at, open_beneath, random, read_link, remove_dir_at,
    remove_file_at, rename_at, set_backlog, EventFd, Poller, Signals,
};

use std::ffi::{CString, OsStr, OsString};
use std::io;
use std::os::fd::BorrowedFd;
use std::os::unix::ffi::OsStrExt;

/// The `open` flags of x86-64 Linux, which `std` does not name. No caller may pass `O_ASYNC` or `O_DIRECT`: the Rattle
/// build refuses them, and adds `O_NOCTTY`, because the contracts of its `open` calls ask for both.
pub mod flags {
    /// `O_RDONLY`
    pub const READ_ONLY: u32 = 0;
    /// `O_WRONLY`
    pub const WRITE_ONLY: u32 = 1;
    /// `O_RDWR`
    pub const READ_WRITE: u32 = 2;
    /// `O_CREAT`
    pub const CREATE: u32 = 0o100;
    /// `O_EXCL`
    pub const EXCLUSIVE: u32 = 0o200;
    /// `O_NONBLOCK`: an open never waits, not even for the writer of a FIFO.
    pub const NONBLOCK: u32 = 0o4_000;
    /// `O_DIRECTORY`
    pub const DIRECTORY: u32 = 0o200_000;
    /// `O_NOFOLLOW`
    pub const NOFOLLOW: u32 = 0o400_000;
    /// `O_PATH`: the entry is named, not opened.
    pub const PATH: u32 = 0o10_000_000;
}

/// The longest path of Linux, its NUL included.
const PATH_MAX: usize = 4096;
const O_CLOEXEC: u64 = 0o2_000_000;
/// `RESOLVE_NO_MAGICLINKS | RESOLVE_BENEATH`
const BENEATH: u64 = 0x02 | 0x08;

/// What a descriptor is ready for. A hang up or an error makes it ready for both, so that the next call reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    /// The token that the descriptor was added with.
    pub token: u64,
    /// A read, or an accept, will not block.
    pub readable: bool,
    /// A write will not block, or a connect has ended.
    pub writable: bool,
}

/// The signals that the relay listens to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    /// `SIGHUP`
    Hangup,
    /// `SIGINT`
    Interrupt,
    /// `SIGTERM`
    Terminate,
}

const EPOLLIN: u32 = 0x1;
const EPOLLOUT: u32 = 0x4;
const EPOLLERR: u32 = 0x8;
const EPOLLHUP: u32 = 0x10;
const EPOLLRDHUP: u32 = 0x2000;
const EPOLLET: u32 = 1 << 31;
/// Both directions, once per change.
const INTEREST: u32 = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
/// The events taken by one wait.
const BATCH: u32 = 256;

fn event(flags: u32, token: u64) -> Event {
    Event {
        token,
        readable: flags & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR) != 0,
        writable: flags & (EPOLLOUT | EPOLLHUP | EPOLLERR) != 0,
    }
}

/// Linux counts whole milliseconds and takes -1 for no limit. A wait is never cut short.
fn milliseconds(timeout: Option<std::time::Duration>) -> i32 {
    timeout.map_or(-1, |timeout| {
        i32::try_from(timeout.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX)
    })
}

/// The bytes of one read of a directory.
const RECORDS: usize = 32 * 1024;
/// Where `d_reclen` and the name of a `linux_dirent64` start, after the inode, the offset and the type.
const LENGTH_AT: usize = 16;
const NAME_AT: usize = 19;

/// The next names of the open directory `directory`, without `.` and `..` (`getdents64`); none at its end, which a
/// directory that has been removed has reached.
///
/// # Errors
///
/// What the read says, and `InvalidData` for records that do not hold.
pub fn next_names(directory: BorrowedFd<'_>) -> io::Result<Option<Vec<OsString>>> {
    let mut records = vec![0; RECORDS];
    match imp::read_records(directory, &mut records) {
        Ok(0) => Ok(None),
        Ok(length) => names(records.get(..length).ok_or(io::ErrorKind::InvalidData)?).map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// The names in a buffer of `linux_dirent64` records, without `.` and `..`.
///
/// # Errors
///
/// `InvalidData` when a record is cut off, too short or holds no NUL.
pub fn names(mut records: &[u8]) -> io::Result<Vec<OsString>> {
    let mut found = Vec::new();
    while !records.is_empty() {
        let (name, rest) = record(records).ok_or(io::ErrorKind::InvalidData)?;
        if name != b"." && name != b".." {
            found.push(OsStr::from_bytes(name).to_owned());
        }
        records = rest;
    }
    Ok(found)
}

/// The name of the first record and what follows it.
fn record(records: &[u8]) -> Option<(&[u8], &[u8])> {
    let length = records.get(LENGTH_AT..)?.first_chunk::<2>()?;
    let length = usize::from(u16::from_ne_bytes(*length));
    let name = records.get(NAME_AT..length)?;
    let end = name.iter().position(|byte| *byte == 0)?;
    Some((name.get(..end)?, records.get(length..)?))
}

/// `path` as the kernel takes it, up to a NUL at its end.
///
/// # Errors
///
/// `InvalidInput` for a path with a NUL inside, which the kernel would read as a shorter path.
pub fn nul_terminated(path: &std::path::Path) -> io::Result<CString> {
    match CString::new(path.as_os_str().as_bytes()) {
        Ok(terminated) => Ok(terminated),
        Err(_) => Err(io::ErrorKind::InvalidInput.into()),
    }
}
