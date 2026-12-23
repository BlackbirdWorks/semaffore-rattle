//! The blocking work of the cache directory, one bounded step at a time. A step owns what it works on and hands it
//! back: when the caller's future is dropped, the step in hand ends, what it would have handed back is dropped, and no
//! other step starts. That drop removes a temporary file and only then gives up the turn, so the next call finds the
//! directory at rest.

use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sr_crypto::sha256::sha256;
use sr_rt::{Handle, OwnedPermit};
use sr_sys::{flags, lock_exclusive, open_at, remove_file_at, rename_at};

use crate::at;

/// The bytes of one read or write step.
const CHUNK: usize = 1 << 20;
const TMP_PREFIX: &str = ".tmp-";

/// One step of a restore or a save on the blocking threads, as the tests see it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// The directory is opened and locked.
    Open,
    /// The snapshot is made, or the manifest encoded.
    Encode,
    /// The directory is looked at.
    Check,
    /// A file is opened for reading.
    ReadOpen,
    /// One chunk is read.
    ReadChunk,
    /// What was read is verified.
    Verify,
    /// A temporary file is created.
    Create,
    /// One chunk is written.
    Write,
    /// A file is flushed.
    Sync,
    /// A temporary file takes its name.
    Rename,
    /// A directory is made, cleared of an entry in the way, or flushed.
    Directory,
    /// What no snapshot names is listed or removed.
    Sweep,
}

impl Step {
    /// Whether the step changes what is on disk or makes what will.
    #[must_use]
    pub const fn writes(self) -> bool {
        matches!(
            self,
            Self::Create | Self::Write | Self::Sync | Self::Rename | Self::Directory | Self::Sweep
        )
    }
}

/// Called on the blocking thread before each step.
pub(crate) type StepHook = Arc<dyn Fn(Step) + Send + Sync>;

/// The directory as it was opened. Its files are reached through the open handle and never by the configured path
/// again, so what takes the place of that path later is neither written nor cleared (semaphore `os.Root`).
pub(crate) struct Owned {
    handle: File,
    /// Held while the directory is ours; dropping it releases the lock.
    _lock: File,
}

impl Owned {
    /// Takes the lock of the directory open as `handle`; none while another holds it. `Err` when the lock file cannot
    /// be opened.
    pub(crate) fn lock(handle: File, name: &str) -> io::Result<Option<Self>> {
        // read and write, as semaphore: such an open never waits for a FIFO, which holds a lock like a file
        let wanted = flags::READ_WRITE | flags::CREATE | flags::NOFOLLOW | flags::NONBLOCK;
        let lock = File::from(open_at(handle.as_fd(), Path::new(name), wanted, 0o600)?);
        // does not wait: a directory that another process holds is refused
        let taken = lock_exclusive(lock.as_fd()).is_ok();
        Ok(taken.then_some(Self {
            handle,
            _lock: lock,
        }))
    }

    pub(crate) fn dir(&self) -> BorrowedFd<'_> {
        self.handle.as_fd()
    }
}

/// A temporary file that goes with the value unless it has taken its name.
struct Temporary {
    owned: Arc<Owned>,
    path: PathBuf,
    file: File,
    renamed: bool,
}

impl Temporary {
    /// Beside `path`. One writer holds the lock, so the process id and the name make one that is free.
    fn create(owned: Arc<Owned>, path: &Path) -> io::Result<Self> {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let unique =
            sr_core::text::hex(&sha256(format!("{}/{name}", std::process::id()).as_bytes()));
        let path = path.with_file_name(format!(
            "{TMP_PREFIX}{}",
            unique.get(..16).unwrap_or_default()
        ));
        // there is usually nothing to remove
        drop(remove_file_at(owned.dir(), &path));
        let new = flags::WRITE_ONLY | flags::CREATE | flags::EXCLUSIVE;
        let file = File::from(open_at(owned.dir(), &path, new, 0o600)?);
        Ok(Self {
            owned,
            path,
            file,
            renamed: false,
        })
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if !self.renamed {
            // the next save removes what stays behind
            drop(remove_file_at(self.owned.dir(), &self.path));
        }
    }
}

/// The name of a temporary file of this module.
pub(crate) fn is_temporary(name: &str) -> bool {
    name.strip_prefix(TMP_PREFIX).is_some_and(|rest| {
        rest.len() == 16 && rest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// The regular file at `path` of at most `limit` bytes. The open never waits, and what it opened is what is judged.
fn open_regular(dir: BorrowedFd<'_>, path: &Path, limit: u64) -> io::Result<File> {
    let file = at::open(dir, path, flags::NOFOLLOW | flags::NONBLOCK)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a regular file",
        ));
    }
    if meta.len() > limit {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    Ok(file)
}

/// The content of such a file, read in one go: for the small ones that a step looks at.
pub(crate) fn read_small(dir: BorrowedFd<'_>, path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    open_regular(dir, path, limit)?
        .take(limit)
        .read_to_end(&mut out)?;
    Ok(out)
}

/// What a restore or a save holds from step to step. The fields are dropped in this order: the temporary file goes
/// before the turn is given up.
pub(crate) struct Held {
    temporary: Option<Temporary>,
    owned: Arc<Owned>,
    handle: Handle,
    hook: Option<StepHook>,
    _turn: OwnedPermit,
}

impl Held {
    pub(crate) fn new(
        handle: &Handle,
        hook: Option<StepHook>,
        owned: Arc<Owned>,
        turn: OwnedPermit,
    ) -> Self {
        Self {
            temporary: None,
            owned,
            handle: handle.clone(),
            hook,
            _turn: turn,
        }
    }

    pub(crate) fn dir(&self) -> BorrowedFd<'_> {
        self.owned.dir()
    }

    /// Runs `job` on a blocking thread.
    ///
    /// # Errors
    /// What `job` says, after it has dropped what was held, or that the thread did not answer.
    pub(crate) async fn step<T: Send + 'static>(
        self,
        step: Step,
        job: impl FnOnce(&mut Self) -> io::Result<T> + Send + 'static,
    ) -> io::Result<(Self, T)> {
        let handle = self.handle.clone();
        handle
            .spawn_blocking(move || {
                let mut held = self;
                if let Some(hook) = &held.hook {
                    hook(step);
                }
                job(&mut held).map(|done| (held, done))
            })
            .await
            .map_err(io::Error::other)?
    }

    /// The content of a regular file of at most `limit` bytes, read a chunk a step. The inner result is that of the
    /// file, the outer one that of the steps.
    ///
    /// # Errors
    /// A step did not answer.
    pub(crate) async fn read(
        self,
        path: PathBuf,
        limit: u64,
    ) -> io::Result<(Self, io::Result<Vec<u8>>)> {
        let (mut held, opened) = self
            .step(Step::ReadOpen, move |held| {
                Ok(open_regular(held.dir(), &path, limit))
            })
            .await?;
        let mut file = match opened {
            Ok(file) => file,
            Err(error) => return Ok((held, Err(error))),
        };
        let mut out = Vec::new();
        loop {
            let (next, (same, grown, read)) = held
                .step(Step::ReadChunk, move |_| {
                    let room = limit.saturating_sub(u64::try_from(out.len()).unwrap_or(u64::MAX));
                    let most = room.min(u64::try_from(CHUNK).unwrap_or(u64::MAX));
                    let read = (&mut file).take(most).read_to_end(&mut out);
                    Ok((file, out, read))
                })
                .await?;
            (held, file, out) = (next, same, grown);
            match read {
                Ok(0) => return Ok((held, Ok(out))),
                Ok(_) => {}
                Err(error) => return Ok((held, Err(error))),
            }
        }
    }

    /// Writes a temporary file beside `path`, flushes it and renames it over `path`, a step each.
    ///
    /// # Errors
    /// What the file system says; the temporary file is removed.
    pub(crate) async fn write_atomic(self, path: PathBuf, content: Arc<[u8]>) -> io::Result<Self> {
        let beside = path.clone();
        let (mut held, ()) = self
            .step(Step::Create, move |held| {
                held.temporary = Some(Temporary::create(Arc::clone(&held.owned), &beside)?);
                Ok(())
            })
            .await?;
        let mut from = 0;
        while from < content.len() {
            let to = from.saturating_add(CHUNK).min(content.len());
            let chunk = Arc::clone(&content);
            (held, ()) = held
                .step(Step::Write, move |held| {
                    let part = chunk.get(from..to).unwrap_or_default();
                    held.temporary()?.file.write_all(part)
                })
                .await?;
            from = to;
        }
        let (held, ()) = held
            .step(Step::Sync, |held| held.temporary()?.file.sync_all())
            .await?;
        let (held, ()) = held
            .step(Step::Rename, move |held| {
                let temporary = held.temporary()?;
                rename_at(temporary.owned.dir(), &temporary.path, &path)?;
                temporary.renamed = true;
                held.temporary = None;
                Ok(())
            })
            .await?;
        Ok(held)
    }

    fn temporary(&mut self) -> io::Result<&mut Temporary> {
        self.temporary
            .as_mut()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}
