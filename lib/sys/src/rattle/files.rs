use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::os::linux;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

use super::{checked, owned};
use crate::{BENEATH, O_CLOEXEC, PATH_MAX};

/// `ENAMETOOLONG`
const TOO_LONG: i32 = 36;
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

/// The bytes of a name that a call takes.
fn name_of(path: &Path) -> io::Result<&[u8]> {
    let name = path.as_os_str().as_bytes();
    if name.contains(&0) {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    Ok(name)
}

pub fn open_at(
    directory: BorrowedFd<'_>,
    name: &Path,
    flags: u32,
    mode: u32,
) -> io::Result<OwnedFd> {
    let flags = u32::try_from(u64::from(flags) | O_CLOEXEC).map_err(io::Error::other)?;
    owned(linux::openat(
        directory.as_raw_fd() as u32,
        name_of(name)?,
        flags,
        mode,
    ))
}

pub fn read_link(link: BorrowedFd<'_>) -> io::Result<PathBuf> {
    let mut target = vec![0; PATH_MAX];
    let length = checked(linux::readlinkat(
        link.as_raw_fd() as u32,
        b"",
        &mut target,
        PATH_MAX as u32,
    ))?;
    if length >= target.len() {
        return Err(io::Error::from_raw_os_error(TOO_LONG));
    }
    target.truncate(length);
    Ok(PathBuf::from(OsString::from_vec(target)))
}

pub fn make_dir_at(directory: BorrowedFd<'_>, name: &Path, mode: u32) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    checked(linux::mkdirat(directory, name_of(name)?, mode)).map(drop)
}

pub fn rename_at(directory: BorrowedFd<'_>, from: &Path, to: &Path) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    let answer = linux::renameat(directory, name_of(from)?, directory, name_of(to)?);
    checked(answer).map(drop)
}

/// `AT_REMOVEDIR`
const REMOVE_DIRECTORY: u32 = 0x200;

pub fn remove_file_at(directory: BorrowedFd<'_>, name: &Path) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    checked(linux::unlinkat(directory, name_of(name)?, 0)).map(drop)
}

pub fn remove_dir_at(directory: BorrowedFd<'_>, name: &Path) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    checked(linux::unlinkat(directory, name_of(name)?, REMOVE_DIRECTORY)).map(drop)
}

pub(crate) fn read_records(directory: BorrowedFd<'_>, records: &mut [u8]) -> io::Result<usize> {
    let length = u32::try_from(records.len()).map_err(io::Error::other)?;
    checked(linux::getdents64(
        directory.as_raw_fd() as u32,
        records,
        length,
    ))
}

pub fn lock_exclusive(file: BorrowedFd<'_>) -> io::Result<()> {
    checked(linux::flock(file.as_raw_fd() as u32, EXCLUSIVE)).map(drop)
}
