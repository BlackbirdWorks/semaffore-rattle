//! The root directory of a source and what is opened below it, never outside of it (semaphore `os.Root`, semaffore
//! `cap-std`).

use std::fs::{File, Metadata, OpenOptions, ReadDir};
use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use sr_sys::{flags, open_beneath};

const EPERM: i32 = 1;
const EAGAIN: i32 = 11;
const ENOSYS: i32 = 38;
/// The walks of one open that a rename may disturb before it is a failure.
const DISTURBED: u32 = 128;

/// An open directory. Its files are reached through the handle and never by its configured path again.
pub(crate) struct Root(File);

/// The path of an open descriptor itself (Linux).
pub(crate) fn held(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

impl Root {
    /// The directory at `path`, which has to be readable and listable, on a kernel that can confine an open to it.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        // a fifo in its place is refused, never waited on
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(
                i32::try_from(flags::DIRECTORY | flags::NONBLOCK).map_err(io::Error::other)?,
            )
            .open(path)?;
        std::fs::read_dir(held(&directory))?;
        let root = Self(directory);
        match root.at(Path::new("."), flags::PATH) {
            // no `openat2`, or one that a filter forbids: nothing can be read with the confinement
            Err(error) if matches!(error.raw_os_error(), Some(EPERM | ENOSYS)) => Err(error),
            Ok(_) | Err(_) => Ok(root),
        }
    }

    /// What `path` below the root leads to, opened with `flags`.
    pub(crate) fn at(&self, path: &Path, flags: u32) -> io::Result<File> {
        let mut disturbed = 0;
        loop {
            match open_beneath(self.0.as_fd(), path, flags) {
                Err(error) if error.raw_os_error() == Some(EAGAIN) && disturbed < DISTURBED => {
                    disturbed = disturbed.saturating_add(1);
                }
                opened => return opened.map(File::from),
            }
        }
    }

    /// The metadata of what `path` leads to.
    pub(crate) fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.at(path, flags::PATH)?.metadata()
    }

    /// The metadata of the entry `path` itself, a link included.
    pub(crate) fn symlink_metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.at(path, flags::PATH | flags::NOFOLLOW)?.metadata()
    }

    /// The directory at `path`, open for reading.
    pub(crate) fn directory(&self, path: &Path) -> io::Result<File> {
        self.at(path, flags::READ_ONLY | flags::DIRECTORY | flags::NONBLOCK)
    }

    /// The entries of the directory at `path`, the root for an empty one. The handle has to outlive the entries.
    pub(crate) fn entries(&self, path: &Path) -> io::Result<(File, ReadDir)> {
        let here = if path.as_os_str().is_empty() {
            Path::new(".")
        } else {
            path
        };
        let directory = self.directory(here)?;
        // the directory is open: a `/proc` that is not there must not read as a directory that has gone
        let entries = std::fs::read_dir(held(&directory)).map_err(|error| match error.kind() {
            ErrorKind::NotFound => io::Error::other(error),
            _ => error,
        })?;
        Ok((directory, entries))
    }
}
