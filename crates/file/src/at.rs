//! The entries of a held directory, by their path below it: nothing here goes back to where the directory was
//! configured, or through the process file system.

use std::ffi::OsString;
use std::fs::{File, Metadata};
use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, BorrowedFd};
use std::path::Path;

use sr_sys::{flags, next_names, open_at};

/// The entry at `path`, a link included (`lstat`).
pub(crate) fn metadata(directory: BorrowedFd<'_>, path: &Path) -> io::Result<Metadata> {
    open(directory, path, flags::PATH | flags::NOFOLLOW)?.metadata()
}

/// The file at `path` opened with `flags`.
pub(crate) fn open(directory: BorrowedFd<'_>, path: &Path, flags: u32) -> io::Result<File> {
    open_at(directory, path, flags, 0).map(File::from)
}

/// The names in the directory at `path`, `.` for `directory` itself.
pub(crate) fn names(directory: BorrowedFd<'_>, path: &Path) -> io::Result<Vec<OsString>> {
    // an open of its own: a read of a directory goes on from where the last one ended
    let listed = open(
        directory,
        path,
        flags::READ_ONLY | flags::DIRECTORY | flags::NONBLOCK,
    )?;
    let mut found = Vec::new();
    while let Some(names) = next_names(listed.as_fd())? {
        found.extend(names);
    }
    Ok(found)
}

/// Makes the private directory `path` unless it is one already, or a link to one.
pub(crate) fn private_dir(directory: BorrowedFd<'_>, path: &Path) -> io::Result<()> {
    match sr_sys::make_dir_at(directory, path, 0o700) {
        Err(error)
            if error.kind() == ErrorKind::AlreadyExists
                && open(directory, path, flags::PATH)?.metadata()?.is_dir() =>
        {
            Ok(())
        }
        made => made,
    }
}
