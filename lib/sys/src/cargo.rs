//! The implementation that cargo builds. It is the only unsafe code outside the TLS boundary: each block is one call
//! into libc.

#![allow(unsafe_code)]

use std::ffi::{CString, OsString};
use std::fs::File;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use crate::{event, milliseconds, Event, Signal, BATCH, BENEATH, INTEREST, O_CLOEXEC, PATH_MAX};

fn checked(answer: libc::c_int) -> io::Result<libc::c_int> {
    if answer < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(answer)
    }
}

/// Takes the answer of a call that opens a descriptor.
fn owned(answer: libc::c_int) -> io::Result<OwnedFd> {
    let descriptor = checked(answer)?;
    // SAFETY: the call has just opened the descriptor, so nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(descriptor) })
}

/// Opens `path` below `directory` (`openat2`): neither `..`, a link nor an absolute target leads out of it, which the
/// kernel holds against renames that race with the walk.
///
/// # Errors
///
/// `EXDEV` for a path that leaves the directory, `EAGAIN` for a walk that a rename disturbed, else what `open` says.
pub fn open_beneath(directory: BorrowedFd<'_>, path: &Path, flags: u32) -> io::Result<OwnedFd> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    // `struct open_how`: flags, mode, resolve
    let how: [u64; 3] = [u64::from(flags) | O_CLOEXEC, 0, BENEATH];
    // SAFETY: the path and `how` live for the call, which only reads them, and the size is that of `how`.
    let answer = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            directory.as_raw_fd(),
            path.as_ptr(),
            how.as_ptr(),
            std::mem::size_of_val(&how),
        )
    };
    let descriptor = libc::c_int::try_from(answer).map_err(io::Error::other)?;
    owned(descriptor)
}

/// Opens the entry `name` of `directory` (`openat`), one step with nothing held back: the caller refuses what leads
/// out. `mode` is that of a file that the flags create.
///
/// # Errors
///
/// What `open` says; a name with a NUL is `InvalidInput`.
pub fn open_at(
    directory: BorrowedFd<'_>,
    name: &Path,
    flags: u32,
    mode: u32,
) -> io::Result<OwnedFd> {
    let name = CString::new(name.as_os_str().as_bytes())?;
    let flags = libc::c_int::try_from(u64::from(flags) | O_CLOEXEC).map_err(io::Error::other)?;
    // SAFETY: the name lives for the call, which only reads it.
    let answer = unsafe { libc::openat(directory.as_raw_fd(), name.as_ptr(), flags, mode) };
    owned(answer)
}

/// The target of the link that `link` names: a descriptor opened with `O_PATH | O_NOFOLLOW`.
///
/// # Errors
///
/// `ENOENT` when it is not a link, `ENAMETOOLONG` for a target over 4095 bytes.
pub fn read_link(link: BorrowedFd<'_>) -> io::Result<PathBuf> {
    let mut target = vec![0; PATH_MAX];
    // SAFETY: the empty name is a constant, and the pointer and the length are those of one buffer.
    let answer = unsafe {
        libc::readlinkat(
            link.as_raw_fd(),
            c"".as_ptr(),
            target.as_mut_ptr().cast(),
            target.len(),
        )
    };
    let length = usize::try_from(answer).map_err(|_| io::Error::last_os_error())?;
    // a full buffer may have cut the target
    if length >= target.len() {
        return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
    }
    target.truncate(length);
    Ok(PathBuf::from(OsString::from_vec(target)))
}

/// Makes the directory `name` below `directory` (`mkdirat`).
///
/// # Errors
///
/// What `mkdir` says.
pub fn make_dir_at(directory: BorrowedFd<'_>, name: &Path, mode: u32) -> io::Result<()> {
    let name = CString::new(name.as_os_str().as_bytes())?;
    // SAFETY: the name lives for the call, which only reads it.
    let answer = unsafe { libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), mode) };
    checked(answer).map(drop)
}

/// Renames `from` over `to`, both below `directory` (`renameat`).
///
/// # Errors
///
/// What `rename` says.
pub fn rename_at(directory: BorrowedFd<'_>, from: &Path, to: &Path) -> io::Result<()> {
    let from = CString::new(from.as_os_str().as_bytes())?;
    let to = CString::new(to.as_os_str().as_bytes())?;
    let directory = directory.as_raw_fd();
    // SAFETY: both names live for the call, which only reads them.
    let answer = unsafe { libc::renameat(directory, from.as_ptr(), directory, to.as_ptr()) };
    checked(answer).map(drop)
}

/// Removes the file `name` below `directory` (`unlinkat`).
///
/// # Errors
///
/// What `unlink` says.
pub fn remove_file_at(directory: BorrowedFd<'_>, name: &Path) -> io::Result<()> {
    unlink_at(directory, name, 0)
}

/// Removes the empty directory `name` below `directory` (`unlinkat`).
///
/// # Errors
///
/// What `rmdir` says.
pub fn remove_dir_at(directory: BorrowedFd<'_>, name: &Path) -> io::Result<()> {
    unlink_at(directory, name, libc::AT_REMOVEDIR)
}

/// Fills `records` with the next `linux_dirent64` of a directory: the bytes filled, 0 at the end.
pub(crate) fn read_records(directory: BorrowedFd<'_>, records: &mut [u8]) -> io::Result<usize> {
    // SAFETY: the pointer and the length are those of one slice, which is the most the call writes.
    let answer = unsafe {
        libc::syscall(
            libc::SYS_getdents64,
            directory.as_raw_fd(),
            records.as_mut_ptr(),
            records.len(),
        )
    };
    usize::try_from(answer).map_err(|_| io::Error::last_os_error())
}

fn unlink_at(directory: BorrowedFd<'_>, name: &Path, flags: libc::c_int) -> io::Result<()> {
    let name = CString::new(name.as_os_str().as_bytes())?;
    // SAFETY: the name lives for the call, which only reads it.
    let answer = unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), flags) };
    checked(answer).map(drop)
}

/// Takes the exclusive `flock` of an open file without waiting; it is released when the file is closed.
///
/// # Errors
///
/// `WouldBlock` while another open file holds it.
pub fn lock_exclusive(file: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: the call takes no pointer.
    let answer = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    checked(answer).map(drop)
}

/// An epoll instance. Every descriptor is watched for both directions, edge triggered.
#[derive(Debug)]
pub struct Poller(OwnedFd);

impl Poller {
    /// # Errors
    ///
    /// The system refused the instance.
    pub fn new() -> io::Result<Self> {
        // SAFETY: the call takes no pointer.
        let answer = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        owned(answer).map(Self)
    }

    /// Watches `descriptor`, which is reported at once if it is already ready.
    ///
    /// # Errors
    ///
    /// The system refused the registration.
    pub fn add(&self, descriptor: RawFd, token: u64) -> io::Result<()> {
        let mut interest = libc::epoll_event {
            events: INTEREST,
            u64: token,
        };
        // SAFETY: `interest` lives for the call, which only reads it.
        let answer = unsafe {
            libc::epoll_ctl(
                self.0.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                descriptor,
                &raw mut interest,
            )
        };
        checked(answer).map(drop)
    }

    /// # Errors
    ///
    /// The descriptor was not watched.
    pub fn delete(&self, descriptor: RawFd) -> io::Result<()> {
        // SAFETY: a delete takes no event, so a null pointer is allowed.
        let answer = unsafe {
            libc::epoll_ctl(
                self.0.as_raw_fd(),
                libc::EPOLL_CTL_DEL,
                descriptor,
                std::ptr::null_mut(),
            )
        };
        checked(answer).map(drop)
    }

    /// Replaces `events` with what is ready, waiting at most `timeout`. An interrupted wait gives none.
    ///
    /// # Errors
    ///
    /// The wait failed.
    pub fn wait(&self, events: &mut Vec<Event>, timeout: Option<Duration>) -> io::Result<()> {
        events.clear();
        let mut ready = [libc::epoll_event { events: 0, u64: 0 }; BATCH as usize];
        // SAFETY: `ready` has `BATCH` places, which is the most the call writes.
        let answer = unsafe {
            libc::epoll_wait(
                self.0.as_raw_fd(),
                ready.as_mut_ptr(),
                BATCH as libc::c_int,
                milliseconds(timeout),
            )
        };
        let count = match checked(answer) {
            Ok(count) => usize::try_from(count).unwrap_or(0),
            Err(error) if error.kind() == ErrorKind::Interrupted => 0,
            Err(error) => return Err(error),
        };
        events.extend(
            ready
                .iter()
                .take(count)
                .map(|ready| event(ready.events, ready.u64)),
        );
        Ok(())
    }
}

/// A descriptor that another thread makes readable, to end a wait.
#[derive(Debug)]
pub struct EventFd(File);

impl EventFd {
    /// # Errors
    ///
    /// The system refused the descriptor.
    pub fn new() -> io::Result<Self> {
        // SAFETY: the call takes no pointer.
        let answer = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        owned(answer).map(|descriptor| Self(File::from(descriptor)))
    }

    /// # Errors
    ///
    /// The write failed.
    pub fn notify(&self) -> io::Result<()> {
        match (&self.0).write(&1_u64.to_ne_bytes()) {
            // a full counter is readable already
            Err(error) if error.kind() != ErrorKind::WouldBlock => Err(error),
            Ok(_) | Err(_) => Ok(()),
        }
    }

    /// Takes every notification, so that the next one is a new edge.
    ///
    /// # Errors
    ///
    /// The read failed.
    pub fn drain(&self) -> io::Result<()> {
        match (&self.0).read(&mut [0; 8]) {
            Err(error) if error.kind() != ErrorKind::WouldBlock => Err(error),
            Ok(_) | Err(_) => Ok(()),
        }
    }
}

impl AsRawFd for EventFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

/// Starts a connection and does not wait for it. It has ended once the stream is writable, and
/// [`TcpStream::take_error`] says how.
///
/// # Errors
///
/// The socket could not be made, or the connection was refused at once.
pub fn connect(address: SocketAddr) -> io::Result<TcpStream> {
    let family = match address {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    };
    let kind = libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;
    // SAFETY: the call takes no pointer.
    let answer = unsafe { libc::socket(family, kind, 0) };
    let stream = TcpStream::from(owned(answer)?);
    let answer = match address {
        SocketAddr::V4(address) => connect_to(
            &stream,
            &libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: address.port().to_be(),
                sin_addr: libc::in_addr {
                    s_addr: u32::from_ne_bytes(address.ip().octets()),
                },
                sin_zero: [0; 8],
            },
        ),
        SocketAddr::V6(address) => connect_to(
            &stream,
            &libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as libc::sa_family_t,
                sin6_port: address.port().to_be(),
                sin6_flowinfo: address.flowinfo(),
                sin6_addr: libc::in6_addr {
                    s6_addr: address.ip().octets(),
                },
                sin6_scope_id: address.scope_id(),
            },
        ),
    };
    match checked(answer) {
        Err(error) if error.raw_os_error() != Some(libc::EINPROGRESS) => Err(error),
        Ok(_) | Err(_) => Ok(stream),
    }
}

/// `A` is a `sockaddr` of the socket's family.
fn connect_to<A>(stream: &TcpStream, address: &A) -> libc::c_int {
    let size = libc::socklen_t::try_from(size_of::<A>()).unwrap_or(0);
    // SAFETY: `address` lives for the call, which reads `size` bytes of it.
    unsafe { libc::connect(stream.as_raw_fd(), std::ptr::from_ref(address).cast(), size) }
}

/// Changes how many connections wait to be accepted.
///
/// # Errors
///
/// The system refused.
pub fn set_backlog(listener: &TcpListener, backlog: u32) -> io::Result<()> {
    let backlog = libc::c_int::try_from(backlog).unwrap_or(libc::c_int::MAX);
    // SAFETY: the call takes no pointer.
    let answer = unsafe { libc::listen(listener.as_raw_fd(), backlog) };
    checked(answer).map(drop)
}

/// Fills `buffer` from the system's random source.
///
/// # Errors
///
/// The source failed.
pub fn random(buffer: &mut [u8]) -> io::Result<()> {
    let mut rest = buffer;
    while !rest.is_empty() {
        // SAFETY: the pointer and the length are those of one slice.
        let answer = unsafe { libc::getrandom(rest.as_mut_ptr().cast(), rest.len(), 0) };
        match usize::try_from(answer) {
            Ok(filled) => rest = rest.get_mut(filled..).unwrap_or_default(),
            Err(_) => {
                let error = io::Error::last_os_error();
                if error.kind() != ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}

const NO_PIPE: i32 = -1;
const CLAIMED: i32 = -2;

/// Where the handler writes. A handler can reach nothing but a static.
static SIGNAL_PIPE: AtomicI32 = AtomicI32::new(NO_PIPE);

const fn number(signal: Signal) -> libc::c_int {
    match signal {
        Signal::Hangup => libc::SIGHUP,
        Signal::Interrupt => libc::SIGINT,
        Signal::Terminate => libc::SIGTERM,
    }
}

const fn signal_of(number: u8) -> Option<Signal> {
    match number as libc::c_int {
        libc::SIGHUP => Some(Signal::Hangup),
        libc::SIGINT => Some(Signal::Interrupt),
        libc::SIGTERM => Some(Signal::Terminate),
        _ => None,
    }
}

extern "C" fn forward(signal: libc::c_int) {
    let byte = u8::try_from(signal).unwrap_or(0);
    // SAFETY: `write` may be called from a handler, and it reads one byte of a live local. `errno` is put back, so
    // the code that was interrupted does not see a change.
    unsafe {
        let errno = *libc::__errno_location();
        libc::write(
            SIGNAL_PIPE.load(Ordering::Acquire),
            std::ptr::from_ref(&byte).cast(),
            1,
        );
        *libc::__errno_location() = errno;
    }
}

fn handle(signal: Signal, handler: libc::sighandler_t) -> io::Result<()> {
    // SAFETY: all zeroes is a valid `sigaction`: no handler, no flags, an empty mask.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = handler;
    action.sa_flags = libc::SA_RESTART;
    // SAFETY: `action` lives for the call, and `forward` only makes calls that a handler may make.
    let answer =
        unsafe { libc::sigaction(number(signal), &raw const action, std::ptr::null_mut()) };
    checked(answer).map(drop)
}

/// The signals that the process has subscribed to. Its descriptor is readable while one waits to be taken.
///
/// Make it before any thread is started: Rattle refuses it afterwards. There is one per process at a time.
#[derive(Debug)]
pub struct Signals {
    read: File,
    /// Held so that the handler's descriptor stays open.
    _write: OwnedFd,
    subscribed: Vec<Signal>,
}

impl Signals {
    /// # Errors
    ///
    /// The process has a subscription already, or the system refused.
    pub fn new(signals: &[Signal]) -> io::Result<Self> {
        if SIGNAL_PIPE
            .compare_exchange(NO_PIPE, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(io::Error::from(ErrorKind::AlreadyExists));
        }
        let subscription = Self::open().inspect_err(|_| {
            SIGNAL_PIPE.store(NO_PIPE, Ordering::Release);
        });
        let mut subscription = subscription?;
        for &signal in signals {
            handle(
                signal,
                forward as extern "C" fn(libc::c_int) as libc::sighandler_t,
            )?;
            subscription.subscribed.push(signal);
        }
        Ok(subscription)
    }

    fn open() -> io::Result<Self> {
        let mut ends = [0; 2];
        // SAFETY: the call writes two descriptors into an array of two.
        let answer = unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
        checked(answer)?;
        let [read, write] = ends;
        let read = File::from(owned(read)?);
        let write = owned(write)?;
        SIGNAL_PIPE.store(write.as_raw_fd(), Ordering::Release);
        Ok(Self {
            read,
            _write: write,
            subscribed: Vec::new(),
        })
    }

    /// Takes a signal that has arrived, without waiting.
    ///
    /// # Errors
    ///
    /// The read failed.
    pub fn try_next(&self) -> io::Result<Option<Signal>> {
        let mut byte = [0];
        match (&self.read).read(&mut byte) {
            Ok(_) => Ok(signal_of(byte[0])),
            Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl AsRawFd for Signals {
    fn as_raw_fd(&self) -> RawFd {
        self.read.as_raw_fd()
    }
}

impl Drop for Signals {
    fn drop(&mut self) {
        for &signal in &self.subscribed {
            // nothing can be done about a failure, and the handler only writes to a pipe
            drop(handle(signal, libc::SIG_DFL));
        }
        SIGNAL_PIPE.store(NO_PIPE, Ordering::Release);
    }
}
