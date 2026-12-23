//! One thread that waits on epoll and wakes the futures whose descriptors became ready.
//!
//! Registration is edge triggered, so a descriptor counts as ready until a call on it would block. Tokens are never
//! used twice: an event that was taken for a descriptor that has since gone finds nothing, even if its number is in
//! use again.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, RawFd};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use sr_sys::{Event, EventFd, Poller};

use crate::std_compat::lock;
use crate::waiters::{wake_all, Waiters};

/// The token of the descriptor that ends a wait.
const WAKE: u64 = 0;

fn stopped() -> io::Error {
    io::Error::other("the runtime has stopped")
}

#[derive(Clone, Copy)]
pub(crate) enum Direction {
    Read,
    Write,
}

#[derive(Default)]
struct Side {
    ready: bool,
    /// Counts the events, so that readiness that came during a call is not cleared by its result.
    tick: u64,
    waiters: Waiters,
}

impl Side {
    fn arrived(&mut self) -> Vec<std::task::Waker> {
        self.ready = true;
        self.tick = self.tick.wrapping_add(1);
        self.waiters.drain()
    }
}

#[derive(Default)]
struct Readiness {
    read: Side,
    write: Side,
    closed: bool,
}

impl Readiness {
    fn side(&mut self, direction: Direction) -> &mut Side {
        match direction {
            Direction::Read => &mut self.read,
            Direction::Write => &mut self.write,
        }
    }
}

#[derive(Default)]
struct Source {
    readiness: Mutex<Readiness>,
}

impl Source {
    fn report(&self, event: Event) {
        let woken = {
            let mut readiness = lock(&self.readiness);
            let mut woken = Vec::new();
            if event.readable {
                woken.append(&mut readiness.read.arrived());
            }
            if event.writable {
                woken.append(&mut readiness.write.arrived());
            }
            woken
        };
        wake_all(woken);
    }

    fn close(&self) {
        let woken = {
            let mut readiness = lock(&self.readiness);
            readiness.closed = true;
            let mut woken = readiness.read.waiters.drain();
            woken.append(&mut readiness.write.waiters.drain());
            woken
        };
        wake_all(woken);
    }
}

/// What the reactor thread waits on. Both ends close when the last holder drops them.
#[derive(Clone)]
pub(crate) struct Driver {
    poller: Arc<Poller>,
    waker: Arc<EventFd>,
}

struct Table {
    /// Gone once the reactor has stopped.
    driver: Option<Driver>,
    sources: BTreeMap<u64, Arc<Source>>,
    next: u64,
}

pub(crate) struct Reactor {
    table: Mutex<Table>,
    wakeups: AtomicU64,
}

impl Reactor {
    pub(crate) fn new() -> io::Result<(Arc<Self>, Driver)> {
        let driver = Driver {
            poller: Arc::new(Poller::new()?),
            waker: Arc::new(EventFd::new()?),
        };
        driver.poller.add(driver.waker.as_raw_fd(), WAKE)?;
        let reactor = Arc::new(Self {
            table: Mutex::new(Table {
                driver: Some(driver.clone()),
                sources: BTreeMap::new(),
                next: WAKE.wrapping_add(1),
            }),
            wakeups: AtomicU64::new(0),
        });
        Ok((reactor, driver))
    }

    /// The body of the reactor thread. A wait that fails stops the reactor, so that no future waits on it for good.
    pub(crate) fn run(&self, driver: &Driver) {
        let mut events = Vec::new();
        while driver.poller.wait(&mut events, None).is_ok() {
            self.wakeups.fetch_add(1, Ordering::Relaxed);
            for &event in &events {
                if event.token == WAKE {
                    // a failed drain leaves at most one wake-up that will not come again, and `driver` is read below
                    drop(driver.waker.drain());
                    continue;
                }
                let source = lock(&self.table).sources.get(&event.token).map(Arc::clone);
                if let Some(source) = source {
                    source.report(event);
                }
            }
            if lock(&self.table).driver.is_none() {
                return;
            }
        }
        self.stop();
    }

    /// Ends the thread and fails every wait, now and from now on.
    pub(crate) fn stop(&self) {
        let (driver, sources) = {
            let mut table = lock(&self.table);
            let sources: Vec<Arc<Source>> = table.sources.values().map(Arc::clone).collect();
            (table.driver.take(), sources)
        };
        if let Some(driver) = driver {
            // an eventfd takes a write unless its counter is full, and then it is readable already
            drop(driver.waker.notify());
        }
        for source in sources {
            source.close();
        }
    }

    pub(crate) fn registered(&self) -> usize {
        lock(&self.table).sources.len()
    }

    pub(crate) fn wakeups(&self) -> u64 {
        self.wakeups.load(Ordering::Relaxed)
    }
}

/// A descriptor and its place in the reactor. It leaves the reactor before it is closed.
pub(crate) struct Registered<T: AsRawFd> {
    // the order of the fields is the order of their drops
    registration: Registration,
    io: T,
}

impl<T: AsRawFd> Registered<T> {
    /// `io` must not block.
    pub(crate) fn new(reactor: &Arc<Reactor>, io: T) -> io::Result<Self> {
        let descriptor = io.as_raw_fd();
        let source = Arc::new(Source::default());
        let mut table = lock(&reactor.table);
        let token = table.next;
        let driver = table.driver.as_ref().ok_or_else(stopped)?;
        driver.poller.add(descriptor, token)?;
        table.next = token.wrapping_add(1);
        table.sources.insert(token, Arc::clone(&source));
        drop(table);
        Ok(Self {
            registration: Registration {
                reactor: Arc::clone(reactor),
                source,
                token,
                descriptor,
            },
            io,
        })
    }

    pub(crate) fn get(&self) -> &T {
        &self.io
    }

    pub(crate) fn reactor(&self) -> &Arc<Reactor> {
        &self.registration.reactor
    }

    /// Waits until the side of `direction` may be ready, and gives the tick to hand to [`Self::settle`].
    ///
    /// A caller loops: wait, make the call, settle. Dropping it between calls loses nothing, as a call that moved
    /// bytes returns in the same poll. There is no method that takes the call: its future would hold a function,
    /// and another crate that awaits such a future is refused by the Rattle compiler.
    pub(crate) fn ready(&self, direction: Direction) -> Ready<'_> {
        Ready {
            source: &self.registration.source,
            direction,
            key: None,
        }
    }

    /// The result of a call made after [`Self::ready`], or nothing if it has to wait and try again.
    pub(crate) fn settle<R>(
        &self,
        direction: Direction,
        tick: u64,
        result: io::Result<R>,
    ) -> Option<io::Result<R>> {
        match result {
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                let mut readiness = lock(&self.registration.source.readiness);
                let side = readiness.side(direction);
                if side.tick == tick {
                    side.ready = false;
                }
                None
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => None,
            result => Some(result),
        }
    }
}

struct Registration {
    reactor: Arc<Reactor>,
    source: Arc<Source>,
    token: u64,
    descriptor: RawFd,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut table = lock(&self.reactor.table);
        table.sources.remove(&self.token);
        if let Some(driver) = &table.driver {
            // the close that follows removes it from epoll in any case
            drop(driver.poller.delete(self.descriptor));
        }
    }
}

/// Ends with the tick of the side once it is ready.
pub(crate) struct Ready<'a> {
    source: &'a Source,
    direction: Direction,
    key: Option<u64>,
}

impl Future for Ready<'_> {
    type Output = io::Result<u64>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut readiness = lock(&this.source.readiness);
        if readiness.closed {
            return Poll::Ready(Err(stopped()));
        }
        let side = readiness.side(this.direction);
        if side.ready {
            if let Some(key) = this.key.take() {
                side.waiters.remove(key);
            }
            return Poll::Ready(Ok(side.tick));
        }
        side.waiters.register(&mut this.key, cx.waker());
        Poll::Pending
    }
}

impl Drop for Ready<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            lock(&self.source.readiness)
                .side(self.direction)
                .waiters
                .remove(key);
        }
    }
}
