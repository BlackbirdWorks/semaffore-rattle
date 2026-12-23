//! Idle connections, bounded in number and in age.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Scheme (`true`: `https`), host and port.
pub(crate) type Key = (bool, String, u16);

/// Counts a connection from its making to its drop.
pub(crate) struct Counted(Arc<AtomicUsize>);

impl Counted {
    pub(crate) fn new(open: &Arc<AtomicUsize>) -> Self {
        open.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(open))
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Idle<C> {
    connection: C,
    expires: Instant,
}

pub(crate) struct Pool<C> {
    idle: Mutex<BTreeMap<Key, VecDeque<Idle<C>>>>,
    /// Over all keys.
    max_idle: usize,
    max_idle_per_key: usize,
    lifetime: Duration,
}

impl<C> Pool<C> {
    pub(crate) fn new(max_idle: usize, max_idle_per_key: usize, lifetime: Duration) -> Self {
        Self {
            idle: Mutex::new(BTreeMap::new()),
            max_idle,
            max_idle_per_key,
            lifetime,
        }
    }

    /// The idle map, without what has expired at `now`. Expired connections are closed by the caller's thread.
    fn live(&self, now: Instant) -> MutexGuard<'_, BTreeMap<Key, VecDeque<Idle<C>>>> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        idle.retain(|_, connections| {
            connections.retain(|entry| entry.expires > now);
            !connections.is_empty()
        });
        idle
    }

    /// The connection that was idle for the shortest time.
    pub(crate) fn take(&self, key: &Key, now: Instant) -> Option<C> {
        let mut idle = self.live(now);
        let connections = idle.get_mut(key)?;
        let entry = connections.pop_back();
        if connections.is_empty() {
            idle.remove(key);
        }
        entry.map(|entry| entry.connection)
    }

    /// Keeps the connection if there is room, else drops it.
    pub(crate) fn put(&self, key: Key, connection: C, now: Instant) {
        let Some(expires) = now.checked_add(self.lifetime) else {
            return;
        };
        let mut idle = self.live(now);
        let total: usize = idle.values().map(VecDeque::len).sum();
        let same = idle.get(&key).map_or(0, VecDeque::len);
        if total < self.max_idle && same < self.max_idle_per_key {
            idle.entry(key).or_default().push_back(Idle {
                connection,
                expires,
            });
        }
    }

    pub(crate) fn len(&self, now: Instant) -> usize {
        self.live(now).values().map(VecDeque::len).sum()
    }
}
