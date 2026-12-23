//! File calls on the blocking pool. A call that has started runs to its end even if its future is dropped.

use std::fs::Metadata;
use std::io;
use std::path::Path;

use crate::executor::Handle;
use crate::task::JoinHandle;

/// What a blocking job gave. It errs if the runtime stopped before the job ran.
///
/// A caller starts the job itself and awaits this, so that its future holds no closure: Rattle's typing step refuses
/// another crate that awaits a future with a closure in it (a compiler bug).
pub(crate) async fn finished<T: Send + 'static>(job: JoinHandle<io::Result<T>>) -> io::Result<T> {
    job.await
        .unwrap_or_else(|error| Err(io::Error::other(error)))
}

/// The whole of a file. It is not bounded: check the length first where the file is not trusted.
///
/// # Errors
///
/// The file cannot be read, or the runtime has stopped.
pub async fn read(handle: &Handle, path: &Path) -> io::Result<Vec<u8>> {
    let path = path.to_path_buf();
    finished(handle.spawn_blocking(move || std::fs::read(path))).await
}

/// Creates or replaces a file. It is not atomic: write beside it and [`rename`].
///
/// # Errors
///
/// The file cannot be written, or the runtime has stopped.
pub async fn write(handle: &Handle, path: &Path, contents: Vec<u8>) -> io::Result<()> {
    let path = path.to_path_buf();
    finished(handle.spawn_blocking(move || std::fs::write(path, contents))).await
}

/// # Errors
///
/// The system refused, or the runtime has stopped.
pub async fn rename(handle: &Handle, from: &Path, to: &Path) -> io::Result<()> {
    let (from, to) = (from.to_path_buf(), to.to_path_buf());
    finished(handle.spawn_blocking(move || std::fs::rename(from, to))).await
}

/// The metadata of what `path` leads to.
///
/// # Errors
///
/// There is nothing to read, or the runtime has stopped.
pub async fn metadata(handle: &Handle, path: &Path) -> io::Result<Metadata> {
    let path = path.to_path_buf();
    finished(handle.spawn_blocking(move || std::fs::metadata(path))).await
}

/// The metadata of `path` itself, a link included.
///
/// # Errors
///
/// There is nothing to read, or the runtime has stopped.
pub async fn symlink_metadata(handle: &Handle, path: &Path) -> io::Result<Metadata> {
    let path = path.to_path_buf();
    finished(handle.spawn_blocking(move || std::fs::symlink_metadata(path))).await
}

/// # Errors
///
/// The system refused, or the runtime has stopped.
pub async fn create_dir_all(handle: &Handle, path: &Path) -> io::Result<()> {
    let path = path.to_path_buf();
    finished(handle.spawn_blocking(move || std::fs::create_dir_all(path))).await
}

/// # Errors
///
/// The system refused, or the runtime has stopped.
pub async fn remove_file(handle: &Handle, path: &Path) -> io::Result<()> {
    let path = path.to_path_buf();
    finished(handle.spawn_blocking(move || std::fs::remove_file(path))).await
}
