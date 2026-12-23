//! The implementation that Rattle builds, over `std::os::linux`, `std::net` and `std::signal`.
//!
//! The `unsafe` blocks take ownership of a descriptor that a raw call has just opened: `std::os::linux` returns
//! numbers, and `OwnedFd::from_raw_fd` is the only public way to own one.

mod files;
mod poll;
mod signals;
mod sockets;

pub(crate) use files::read_records;
pub use files::{
    lock_exclusive, make_dir_at, open_at, open_beneath, read_link, remove_dir_at, remove_file_at,
    rename_at,
};
pub use poll::{EventFd, Poller};
pub use signals::Signals;
pub use sockets::{connect, random, set_backlog};

use std::io;
use std::os::fd::{FromRawFd, OwnedFd};

/// A system call answers from -4095 to -1 with minus an error's number.
fn checked(answer: isize) -> io::Result<usize> {
    if (-4095..0).contains(&answer) {
        return Err(io::Error::from_raw_os_error(-answer as i32));
    }
    Ok(answer as usize)
}

/// Takes the answer of a call that opens a descriptor.
fn owned(answer: isize) -> io::Result<OwnedFd> {
    let descriptor = checked(answer)? as i32;
    // SAFETY: the call has just opened the descriptor, so nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(descriptor) })
}
