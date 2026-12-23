//! A map behind sharded locks, with only what the config-sync check needs (semaffore uses a `DashMap`). No lock is
//! held across a wait.

use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::{Mutex, MutexGuard, PoisonError};

const SHARDS: u64 = 16;

pub(crate) struct ShardMap<V> {
    shards: Vec<Mutex<HashMap<String, V, RandomState>>>,
    hasher: RandomState,
}

fn lock<V>(
    shard: &Mutex<HashMap<String, V, RandomState>>,
) -> MutexGuard<'_, HashMap<String, V, RandomState>> {
    shard.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<V: Default> ShardMap<V> {
    pub(crate) fn new() -> Self {
        Self {
            shards: (0..SHARDS)
                .map(|_| Mutex::new(sr_hashseed::map()))
                .collect(),
            // seeded at random: the keys come from requests
            hasher: RandomState::new(),
        }
    }

    fn shard(&self, key: &str) -> Option<&Mutex<HashMap<String, V, RandomState>>> {
        let at = self.hasher.hash_one(key).checked_rem(SHARDS)?;
        self.shards.get(usize::try_from(at).ok()?)
    }

    pub(crate) fn contains_key(&self, key: &str) -> bool {
        self.shard(key)
            .is_some_and(|shard| lock(shard).contains_key(key))
    }

    /// Keep the entries `keep` holds for, one shard at a time.
    pub(crate) fn retain(&self, keep: impl Fn(&V) -> bool) {
        for shard in &self.shards {
            lock(shard).retain(|_, value| keep(value));
        }
    }

    /// Run `with` on the entry of `key`, made first when missing, under the lock of its shard. There is always a
    /// shard: a missing one would answer with the value of an entry that is not kept.
    pub(crate) fn with_entry<R>(&self, key: &str, with: impl FnOnce(&mut V) -> R) -> R {
        match self.shard(key) {
            Some(shard) => with(lock(shard).entry(key.to_owned()).or_default()),
            None => with(&mut V::default()),
        }
    }
}
