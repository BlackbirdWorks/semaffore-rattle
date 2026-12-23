use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::os::linux;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};

use super::{checked, owned};
use crate::{flags, nul_terminated, BENEATH, PATH_MAX};

/// `ENAMETOOLONG`
const TOO_LONG: i32 = 36;
/// `LOCK_EX | LOCK_NB`
const EXCLUSIVE: u32 = 2 | 4;
/// `O_NOCTTY`
const NO_TERMINAL: u32 = 0o400;
/// `O_ASYNC`
const ASYNC: u32 = 0o20_000;
/// `O_DIRECT`
const DIRECT: u32 = 0o40_000;
/// `__O_TMPFILE`
const TEMPORARY: u32 = 0o20_000_000;
/// `O_CLOEXEC`
const CLOSE_ON_EXEC: u32 = 0o2_000_000;
/// The flags that `openat2` takes with `O_PATH`: itself, `O_DIRECTORY`, `O_NOFOLLOW` and `O_CLOEXEC`.
const PATH_FLAGS: u32 = 0o10_000_000 | 0o200_000 | 0o400_000 | 0o2_000_000;
/// The bytes of a `struct open_how`.
const HOW_BYTES: usize = 24;

/// The bytes of a `CString`, its NUL included, if Linux takes a path of that length. A macro, so that the prover sees
/// both facts where the call is.
macro_rules! terminated {
    ($path:ident) => {{
        let bytes = $path.as_bytes_with_nul();
        if bytes.len() > PATH_MAX {
            return Err(io::Error::from_raw_os_error(TOO_LONG));
        }
        bytes
    }};
}

pub fn open_beneath(directory: BorrowedFd<'_>, path: &Path, flags: u32) -> io::Result<OwnedFd> {
    let path = nul_terminated(path)?;
    let path = terminated!(path);
    // `openat2` takes no terminal flag with `O_PATH`, and every other open must not take a terminal.
    let flags = if flags / flags::PATH % 2 == 1 {
        flags | CLOSE_ON_EXEC
    } else {
        flags | CLOSE_ON_EXEC | NO_TERMINAL
    };
    let names_only = flags / flags::PATH % 2 == 1 && flags & (u32::MAX - PATH_FLAGS) == 0;
    let reads = flags / NO_TERMINAL % 2 == 1 && flags / ASYNC % 2 != 1 && flags / DIRECT % 2 != 1;
    if !(names_only || reads) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    // `struct open_how`: flags, mode, resolve
    let mut how = u64::from(flags).to_le_bytes().to_vec();
    how.extend_from_slice(&0_u64.to_le_bytes());
    how.extend_from_slice(&BENEATH.to_le_bytes());
    if how.len() != HOW_BYTES {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    owned(linux::openat2(directory.as_raw_fd() as u32, path, &how, 24))
}

pub fn open_at(
    directory: BorrowedFd<'_>,
    name: &Path,
    flags: u32,
    mode: u32,
) -> io::Result<OwnedFd> {
    let name = nul_terminated(name)?;
    let name = terminated!(name);
    // The kernel reads a mode only for a file that it may create, and no open here may take a terminal.
    let flags = flags | CLOSE_ON_EXEC | NO_TERMINAL;
    let mode = if flags / flags::CREATE % 2 == 1 || flags / TEMPORARY % 2 == 1 {
        mode
    } else {
        0
    };
    if flags / NO_TERMINAL % 2 != 1 || flags / ASYNC % 2 == 1 || flags / DIRECT % 2 == 1 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    owned(linux::openat(
        directory.as_raw_fd() as u32,
        name,
        flags,
        mode,
    ))
}

pub fn read_link(link: BorrowedFd<'_>) -> io::Result<PathBuf> {
    let mut target = vec![0; PATH_MAX];
    let length = checked(linux::readlinkat(
        link.as_raw_fd() as u32,
        b"\0",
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
    let name = nul_terminated(name)?;
    let name = terminated!(name);
    checked(linux::mkdirat(directory, name, mode)).map(drop)
}

pub fn rename_at(directory: BorrowedFd<'_>, from: &Path, to: &Path) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    let (from, to) = (nul_terminated(from)?, nul_terminated(to)?);
    let from = terminated!(from);
    let to = terminated!(to);
    let answer = linux::renameat(directory, from, directory, to);
    checked(answer).map(drop)
}

/// `AT_REMOVEDIR`
const REMOVE_DIRECTORY: u32 = 0x200;

pub fn remove_file_at(directory: BorrowedFd<'_>, name: &Path) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    let name = nul_terminated(name)?;
    let name = terminated!(name);
    checked(linux::unlinkat(directory, name, 0)).map(drop)
}

pub fn remove_dir_at(directory: BorrowedFd<'_>, name: &Path) -> io::Result<()> {
    let directory = directory.as_raw_fd() as u32;
    let name = nul_terminated(name)?;
    let name = terminated!(name);
    checked(linux::unlinkat(directory, name, REMOVE_DIRECTORY)).map(drop)
}

pub(crate) fn read_records(directory: BorrowedFd<'_>, records: &mut [u8]) -> io::Result<usize> {
    let length = u32::try_from(records.len()).map_err(io::Error::other)?;
    // The kernel refuses a buffer that holds no record.
    if length == 0 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    checked(linux::getdents64(
        directory.as_raw_fd() as u32,
        records,
        length,
    ))
}

pub fn lock_exclusive(file: BorrowedFd<'_>) -> io::Result<()> {
    checked(linux::flock(file.as_raw_fd() as u32, EXCLUSIVE)).map(drop)
}
