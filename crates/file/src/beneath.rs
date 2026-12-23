//! The root directory of a source and what is opened below it, never outside of it (semaphore `os.Root`, semaffore
//! `cap-std`).

use std::fs::{File, Metadata, OpenOptions, ReadDir};
use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};

use sr_sys::{flags, open_beneath};

use crate::walk;

const EPERM: i32 = 1;
const EAGAIN: i32 = 11;
const ENOSYS: i32 = 38;
/// The walks of one open that a rename may disturb before it is a failure.
const DISTURBED: u32 = 128;

const AVAILABLE: u8 = 1;
const MISSING: u8 = 2;
/// What the first look found about `openat2`, for the life of the process.
static OPENAT2: AtomicU8 = AtomicU8::new(0);

/// Whether `openat2` can be used, asked of `probe` once. A kernel without it says `ENOSYS`, a seccomp filter that
/// forbids it `ENOSYS` or `EPERM` (`cap-std`). Every other answer is about the path, and the call is there.
fn available<T>(state: &AtomicU8, probe: impl FnOnce() -> io::Result<T>) -> bool {
    match state.load(Ordering::Relaxed) {
        AVAILABLE => true,
        MISSING => false,
        _ => {
            let missing = matches!(probe(), Err(error) if matches!(error.raw_os_error(), Some(EPERM | ENOSYS)));
            state.store(if missing { MISSING } else { AVAILABLE }, Ordering::Relaxed);
            !missing
        }
    }
}

/// How a path is held below its root: by `openat2` where the kernel has it, else by a walk. Only tests choose.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Resolution {
    /// `openat2` unless the first call finds that the process cannot use it.
    #[default]
    Detect,
    /// The component by component walk.
    Walk,
}

/// An open directory. Its files are reached through the handle and never by its configured path again.
pub(crate) struct Root {
    dir: File,
    walk: bool,
}

/// The path of an open descriptor itself (Linux).
pub(crate) fn held(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

impl Root {
    /// The directory at `path`, which has to be readable and listable, on a kernel that can confine an open to it.
    pub(crate) fn open(path: &Path, resolution: Resolution) -> io::Result<Self> {
        // a fifo in its place is refused, never waited on
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(
                i32::try_from(flags::DIRECTORY | flags::NONBLOCK).map_err(io::Error::other)?,
            )
            .open(path)?;
        std::fs::read_dir(held(&directory))?;
        let walk = resolution == Resolution::Walk
            || !available(&OPENAT2, || {
                open_beneath(directory.as_fd(), Path::new("."), flags::PATH)
            });
        let root = Self {
            dir: directory,
            walk,
        };
        Ok(root)
    }

    /// What `path` below the root leads to, opened with `flags`.
    pub(crate) fn at(&self, path: &Path, flags: u32) -> io::Result<File> {
        if !self.walk {
            let mut disturbed = 0;
            loop {
                match open_beneath(self.dir.as_fd(), path, flags) {
                    Err(error) if error.raw_os_error() == Some(EAGAIN) => {
                        if disturbed == DISTURBED {
                            break;
                        }
                        disturbed = disturbed.saturating_add(1);
                    }
                    opened => return opened.map(File::from),
                }
            }
        }
        // also the end of an open that renames kept disturbing (`cap-std`)
        walk::open(self.dir.as_fd(), path, flags)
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

#[cfg(test)]
mod tests {
    #![allow(clippy::arithmetic_side_effects, clippy::unwrap_used)]

    use std::io;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::path::Path;
    use std::sync::atomic::AtomicU8;

    use sr_sys::flags;

    use super::{available, Resolution, Root};

    /// Each path is answered by both ways as written here: what was opened, or the error number.
    #[test]
    fn the_walk_answers_as_openat2_does() {
        const R: u32 = flags::READ_ONLY | flags::NONBLOCK;
        const P: u32 = flags::PATH;
        const L: u32 = flags::PATH | flags::NOFOLLOW;
        const D: u32 = flags::READ_ONLY | flags::DIRECTORY | flags::NONBLOCK;
        let base = std::env::temp_dir().join(format!("sr-file-walk-{}", std::process::id()));
        let root = base.join("root");
        std::fs::create_dir_all(root.join("d/e")).unwrap();
        std::fs::create_dir(root.join("closed")).unwrap();
        std::fs::write(root.join("f"), "f").unwrap();
        std::fs::write(root.join("d/g"), "g").unwrap();
        std::fs::write(base.join("out"), "out").unwrap();
        let links = [
            ("d/up", "../f"),
            ("d/e/up", "../../d/e/../g"),
            ("out", "../out"),
            ("climb", "d/../.."),
            ("absolute", "/etc"),
            ("loop", "loop"),
            ("ld", "d"),
            ("lds", "d/"),
            ("lfs", "f/"),
            ("lfd", "f/."),
            ("dot", "."),
            ("dangling", "gone"),
            ("c0", "f"),
        ];
        for (name, target) in links {
            symlink(target, root.join(name)).unwrap();
        }
        // `c39` takes 40 links to the file, `c40` one more
        for at in 1..=40 {
            symlink(format!("c{}", at - 1), root.join(format!("c{at}"))).unwrap();
        }
        std::fs::set_permissions(root.join("closed"), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        // the super user searches it all the same
        let privileged = std::fs::metadata(root.join("closed/.")).is_ok();
        let long = "a/".repeat(2048);
        let name = "n".repeat(256);
        type Want = Result<&'static str, i32>;
        let cases: &[(&str, u32, Want)] = &[
            ("f", R, Ok("f")),
            (".", D, Ok("dir")),
            ("d/g", R, Ok("g")),
            ("d//./g", R, Ok("g")),
            ("d/up", R, Ok("f")),
            ("d/e/up", R, Ok("g")),
            ("d/e/../g", R, Ok("g")),
            ("d/e/..", D, Ok("dir")),
            ("d/..", D, Ok("dir")),
            ("ld/g", R, Ok("g")),
            ("lds", D, Ok("dir")),
            ("dot/f", R, Ok("f")),
            ("c39", R, Ok("f")),
            ("c40", R, Err(40)),
            ("loop", R, Err(40)),
            ("loop", L, Ok("link")),
            ("ld", L, Ok("link")),
            ("ld/", L, Ok("dir")),
            ("ld", L | flags::DIRECTORY, Err(20)),
            ("ld", flags::NOFOLLOW, Err(40)),
            ("ld", P, Ok("dir")),
            ("d", P, Ok("dir")),
            ("f", D, Err(20)),
            ("f/", R, Err(20)),
            ("f/.", R, Err(20)),
            ("f/..", R, Err(20)),
            ("f/x", R, Err(20)),
            ("lfs", R, Err(20)),
            ("lfd", R, Err(20)),
            ("gone", R, Err(2)),
            ("dangling", R, Err(2)),
            ("", R, Err(2)),
            ("..", P, Err(18)),
            ("../out", R, Err(18)),
            ("d/../../out", R, Err(18)),
            ("out", R, Err(18)),
            ("climb", D, Err(18)),
            ("absolute", D, Err(18)),
            ("/etc", D, Err(18)),
            (&long, R, Err(36)),
            (&name, R, Err(36)),
            ("closed/x", R, Err(13)),
            ("closed/.", P, Err(13)),
            ("closed/..", P, Err(13)),
            ("closed", P, Ok("dir")),
        ];
        for how in [Resolution::Detect, Resolution::Walk] {
            let held = Root::open(&root, how).unwrap();
            for (path, flags, want) in cases {
                if privileged && *want == Err(13) {
                    continue;
                }
                let got = held
                    .at(Path::new(path), *flags)
                    .map(|mut file| {
                        let meta = file.metadata().unwrap();
                        if meta.is_dir() {
                            "dir".to_owned()
                        } else if meta.is_symlink() {
                            "link".to_owned()
                        } else {
                            let mut text = String::new();
                            io::Read::read_to_string(&mut file, &mut text).unwrap();
                            text
                        }
                    })
                    .map_err(|error| error.raw_os_error().unwrap_or(0));
                let want = want.map(str::to_owned);
                assert_eq!(got, want, "{how:?} {path:?} {flags:o}");
            }
        }
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn only_an_openat2_that_is_not_there_is_replaced_and_stays_replaced() {
        struct Case {
            name: &'static str,
            errno: Option<i32>,
            want: bool,
        }
        let case = |name, errno, want| Case { name, errno, want };
        let cases = [
            case("it works", None, true),
            case("no such call", Some(38), false),
            case("forbidden by a filter", Some(1), false),
            case("a path that leaves the root", Some(18), true),
            case("a link loop", Some(40), true),
            case("a directory that is closed to us", Some(13), true),
            case("disturbed by a rename", Some(11), true),
        ];
        for case in cases {
            let state = AtomicU8::new(0);
            let mut asked = 0;
            let mut ask = |errno: Option<i32>| {
                available(&state, || {
                    asked += 1;
                    errno.map_or(Ok(()), |n| Err(io::Error::from_raw_os_error(n)))
                })
            };
            // the second answer is that of the first look, whatever would be said now
            let got = (ask(case.errno), ask(Some(38)), ask(None));
            assert_eq!(got, (case.want, case.want, case.want), "{}", case.name);
            assert_eq!(asked, 1, "{}", case.name);
        }
    }
}
