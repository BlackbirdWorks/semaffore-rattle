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
    connect, lock_exclusive, open_at, open_beneath, random, read_link, set_backlog, EventFd,
    Poller, Signals,
};

/// The `open` flags of x86-64 Linux, which `std` does not name.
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
