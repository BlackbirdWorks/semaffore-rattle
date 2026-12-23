//! Hash maps for keys that someone outside the relay may choose.
//!
//! Rattle's `HashMap::new()` and `HashSet::new()` hash with a fixed seed, so chosen keys can all be made to collide.
//! Every such map is made here instead.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

/// The keys of the hasher, drawn from the system at the first use and kept for the life of the process: a constant that
/// cannot be told apart from handing one value down, and in Rattle each draw is two system calls.
///
/// In Rattle drawing them is partial and unconfined, and ends the process if the system refuses.
#[must_use]
pub fn state() -> RandomState {
    static STATE: OnceLock<RandomState> = OnceLock::new();
    STATE.get_or_init(RandomState::new).clone()
}

/// An empty map with a seeded hasher.
#[must_use]
pub fn map<K, V>() -> HashMap<K, V, RandomState> {
    HashMap::with_hasher(state())
}

/// An empty set with a seeded hasher.
#[must_use]
pub fn set<K>() -> HashSet<K, RandomState> {
    HashSet::with_hasher(state())
}
