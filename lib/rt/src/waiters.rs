//! Wakers in the order they came, each removable by its key, so that a dropped wait leaves nothing behind.

use std::collections::BTreeMap;
use std::task::Waker;

#[derive(Default)]
pub(crate) struct Waiters {
    next: u64,
    queue: BTreeMap<u64, Waker>,
}

impl Waiters {
    pub(crate) const fn new() -> Self {
        Self {
            next: 0,
            queue: BTreeMap::new(),
        }
    }

    pub(crate) fn push(&mut self, waker: &Waker) -> u64 {
        let key = self.next;
        self.next = self.next.wrapping_add(1);
        self.queue.insert(key, waker.clone());
        key
    }

    /// Replaces the waker of `key`, if it still waits.
    pub(crate) fn update(&mut self, key: u64, waker: &Waker) {
        if let Some(held) = self.queue.get_mut(&key) {
            held.clone_from(waker);
        }
    }

    /// Adds the caller, or renews its waker if it is already in.
    pub(crate) fn register(&mut self, key: &mut Option<u64>, waker: &Waker) {
        match *key {
            Some(key) if self.queue.contains_key(&key) => self.update(key, waker),
            Some(_) | None => *key = Some(self.push(waker)),
        }
    }

    pub(crate) fn remove(&mut self, key: u64) {
        self.queue.remove(&key);
    }

    /// Takes the oldest waiter.
    pub(crate) fn pop(&mut self) -> Option<(u64, Waker)> {
        self.queue.pop_first()
    }

    /// Takes every waiter, oldest first. Wake them after the lock is given back.
    pub(crate) fn drain(&mut self) -> Vec<Waker> {
        std::mem::take(&mut self.queue).into_values().collect()
    }

    pub(crate) fn len(&self) -> usize {
        self.queue.len()
    }
}

pub(crate) fn wake_all(wakers: Vec<Waker>) {
    for waker in wakers {
        waker.wake();
    }
}
