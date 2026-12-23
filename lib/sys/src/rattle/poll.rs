use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::linux;
use std::time::Duration;

use super::{checked, owned};
use crate::{event, milliseconds, Event, BATCH, EPOLLIN, INTEREST};

const EPOLL_CLOEXEC: u32 = 0x8_0000;
const CTL_ADD: u32 = 1;
const CTL_DELETE: u32 = 2;
/// `EFD_CLOEXEC | EFD_NONBLOCK`
const EVENTFD_FLAGS: u32 = 0x8_0800;
/// x86-64's `epoll_event` is packed: four bytes of flags and eight of data.
const EVENT_SIZE: usize = 12;

/// An epoll instance. Every descriptor is watched for both directions, edge triggered.
#[derive(Debug)]
pub struct Poller(OwnedFd);

impl Poller {
    pub fn new() -> io::Result<Self> {
        owned(linux::epoll_create1(EPOLL_CLOEXEC)).map(Self)
    }

    fn control(&self, descriptor: RawFd, flags: u32, token: u64) -> io::Result<()> {
        let mut record = [0; EVENT_SIZE];
        record[..4].copy_from_slice(&flags.to_le_bytes());
        record[4..].copy_from_slice(&token.to_le_bytes());
        let answer = linux::epoll_ctl_add(
            self.0.as_raw_fd() as u32,
            CTL_ADD,
            descriptor as u32,
            Some(&record),
        );
        checked(answer).map(drop)
    }

    pub fn add(&self, descriptor: RawFd, token: u64) -> io::Result<()> {
        self.control(descriptor, INTEREST, token)
    }

    /// Level triggered and for reads only, to ask whether a read would block.
    pub(super) fn add_probe(&self, descriptor: RawFd) -> io::Result<()> {
        self.control(descriptor, EPOLLIN, 0)
    }

    pub fn delete(&self, descriptor: RawFd) -> io::Result<()> {
        let answer = linux::epoll_ctl_del(self.0.as_raw_fd() as u32, CTL_DELETE, descriptor as u32);
        checked(answer).map(drop)
    }

    pub fn wait(&self, events: &mut Vec<Event>, timeout: Option<Duration>) -> io::Result<()> {
        events.clear();
        let mut ready = [0; BATCH as usize * EVENT_SIZE];
        let answer = linux::epoll_wait(
            self.0.as_raw_fd() as u32,
            &mut ready,
            BATCH,
            milliseconds(timeout) as u32,
        );
        let count = match checked(answer) {
            Ok(count) => count,
            Err(error) if error.kind() == ErrorKind::Interrupted => 0,
            Err(error) => return Err(error),
        };
        for record in ready.chunks_exact(EVENT_SIZE).take(count) {
            let mut flags = [0; 4];
            let mut token = [0; 8];
            flags.copy_from_slice(&record[..4]);
            token.copy_from_slice(&record[4..]);
            events.push(event(u32::from_le_bytes(flags), u64::from_le_bytes(token)));
        }
        Ok(())
    }
}

/// A descriptor that another thread makes readable, to end a wait.
#[derive(Debug)]
pub struct EventFd(OwnedFd);

impl EventFd {
    pub fn new() -> io::Result<Self> {
        owned(linux::eventfd2(0, EVENTFD_FLAGS)).map(Self)
    }

    pub fn notify(&self) -> io::Result<()> {
        let answer = linux::write(self.0.as_raw_fd() as u32, &1_u64.to_le_bytes());
        match checked(answer) {
            Err(error) if error.kind() != ErrorKind::WouldBlock => Err(error),
            Ok(_) | Err(_) => Ok(()),
        }
    }

    pub fn drain(&self) -> io::Result<()> {
        let mut count = [0; 8];
        match checked(linux::read(self.0.as_raw_fd() as u32, &mut count)) {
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
