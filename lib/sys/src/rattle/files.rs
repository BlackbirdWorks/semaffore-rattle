use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::os::linux;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use super::{checked, owned};
use crate::{BENEATH, O_CLOEXEC};

/// `LOCK_EX | LOCK_NB`
const EXCLUSIVE: u32 = 2 | 4;

pub fn open_beneath(directory: BorrowedFd<'_>, path: &Path, flags: u32) -> io::Result<OwnedFd> {
    let path = path.as_os_str().as_bytes();
    if path.contains(&0) {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    // `struct open_how`: flags, mode, resolve
    let mut how = (u64::from(flags) | O_CLOEXEC).to_le_bytes().to_vec();
    how.extend_from_slice(&0_u64.to_le_bytes());
    how.extend_from_slice(&BENEATH.to_le_bytes());
    owned(linux::openat2(
        directory.as_raw_fd() as u32,
        path,
        &how,
        how.len(),
    ))
}

pub fn lock_exclusive(file: BorrowedFd<'_>) -> io::Result<()> {
    checked(linux::flock(file.as_raw_fd() as u32, EXCLUSIVE)).map(drop)
}
