//! Lookups of one `(segment, id)` that are in the store's hands: an evaluation that wants the same one waits for that
//! call and starts none (semaphore `resolver/inflight.go`).

use std::collections::hash_map::{Entry, RandomState};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use sr_rt::watch;
use sr_rules::SegmentState;

use super::lock;
use super::lru::{Sharded, DEFAULT_SHARDS};
use crate::poll;

/// What the call of a flight told of one lookup, before the segment's `onError`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Told {
    pub(super) state: SegmentState,
    pub(super) failed: bool,
    pub(super) timed_out: bool,
    pub(super) class: Option<poll::Class>,
}

impl Told {
    /// A healthy answer.
    pub(super) const fn answered(state: SegmentState) -> Self {
        Self {
            state,
            failed: false,
            timed_out: false,
            class: None,
        }
    }
}

pub(super) type Waiting = watch::Receiver<Option<Told>>;

/// The flights of one segment, by id. An entry lives only while its call runs, so they are bounded by the requests in
/// progress.
pub(super) struct Flights {
    /// Seeded at random: the ids come from requests.
    open: Sharded<HashMap<String, Flight, RandomState>>,
    /// Tells one flight of an id from the next.
    next: AtomicU64,
}

struct Flight {
    epoch: u64,
    serial: u64,
    waiting: Waiting,
}

impl Default for Flights {
    fn default() -> Self {
        Self {
            open: Sharded::new(DEFAULT_SHARDS, |_| sr_hashseed::map()),
            next: AtomicU64::new(0),
        }
    }
}

/// The part of the evaluation that makes the call. Dropped with nothing published (its request went away), the
/// waiters see the channel close and one of them makes the call.
pub(super) struct Lead {
    flights: Arc<Flights>,
    id: String,
    serial: u64,
    tx: watch::Sender<Option<Told>>,
}

/// What an evaluation does about a lookup the cache could not answer.
pub(super) enum Part {
    Lead(Lead),
    Wait(Waiting),
}

impl Flights {
    /// Join the flight of `id`, or open one. A flight of an older generation of the segment is not joined: its answer
    /// is older than the change.
    pub(super) fn enlist(self: &Arc<Self>, id: &str, epoch: u64) -> Part {
        let (tx, rx) = watch::channel(None);
        let serial = self.next.fetch_add(1, Ordering::Relaxed);
        let flight = Flight {
            epoch,
            serial,
            waiting: rx,
        };
        match lock(self.open.of(id)).entry(id.to_owned()) {
            Entry::Occupied(open) if open.get().epoch == epoch => {
                return Part::Wait(open.get().waiting.clone());
            }
            Entry::Occupied(mut open) => {
                open.insert(flight);
            }
            Entry::Vacant(free) => {
                free.insert(flight);
            }
        }
        Part::Lead(Lead {
            flights: Arc::clone(self),
            id: id.to_owned(),
            serial,
            tx,
        })
    }
}

impl Lead {
    fn leave(&self) {
        let mut open = lock(self.flights.open.of(&self.id));
        if open.get(&self.id).is_some_and(|f| f.serial == self.serial) {
            open.remove(&self.id);
        }
    }

    /// Give the answer to every waiter and close the flight to new ones.
    pub(super) fn publish(&self, told: Told) {
        self.leave();
        drop(self.tx.send_replace(Some(told)));
    }
}

impl Drop for Lead {
    fn drop(&mut self) {
        self.leave();
    }
}
