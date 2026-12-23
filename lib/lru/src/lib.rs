//! A bounded map that drops its least recently used entry: the parts of the `lru` crate that the relay calls.
//!
//! Entries live in a vector of slots, linked by index from the newest to the oldest. A freed slot is used again, so
//! the vector never grows past the most entries held at once.

use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::Hash;
use std::num::NonZeroUsize;

#[derive(Debug)]
struct Node<K, V> {
    key: K,
    value: V,
    newer: Option<usize>,
    older: Option<usize>,
}

/// A least recently used cache. Every operation but [`LruCache::clear`] takes constant time.
///
/// A key is held twice (in the index and in its slot), hence `K: Clone`.
#[derive(Debug)]
pub struct LruCache<K, V> {
    /// Keys may come from requests, so the hasher is seeded at random.
    index: HashMap<K, usize, RandomState>,
    slots: Vec<Option<Node<K, V>>>,
    free: Vec<usize>,
    newest: Option<usize>,
    oldest: Option<usize>,
    capacity: usize,
}

/// What an insertion pushed out.
enum Displaced<K, V> {
    Nothing,
    Replaced(K, V),
    Evicted(K, V),
}

// Rattle takes no `str` as an unsized type parameter, so string keys have lookups of their own.
impl<V> LruCache<String, V> {
    /// As [`LruCache::get_mut`], for a borrowed string key.
    pub fn get_mut_str(&mut self, key: &str) -> Option<&mut V> {
        let at = *self.index.get(key)?;
        self.promote(at);
        self.value_at(at)
    }

    /// As [`LruCache::pop`], for a borrowed string key.
    pub fn pop_str(&mut self, key: &str) -> Option<V> {
        let at = self.index.remove(key)?;
        self.release(at).map(|node| node.value)
    }
}

impl<K: Hash + Eq + Clone, V> LruCache<K, V> {
    /// A cache of at most `capacity` entries. Entries are allocated as they are used.
    #[must_use]
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self::bounded_by(capacity.get())
    }

    /// A cache that never drops an entry by itself; the caller holds the bound with [`LruCache::pop_lru`].
    #[must_use]
    pub fn unbounded() -> Self {
        Self::bounded_by(usize::MAX)
    }

    fn bounded_by(capacity: usize) -> Self {
        Self {
            index: sr_hashseed::map(),
            slots: Vec::new(),
            free: Vec::new(),
            newest: None,
            oldest: None,
            capacity,
        }
    }

    /// Entries held now.
    #[must_use]
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// No entry held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// Slots allocated, in use or free: the most entries held at once since the last [`LruCache::clear`].
    #[must_use]
    pub fn slots(&self) -> usize {
        self.slots.len()
    }

    /// Store `value` as the newest entry and answer the value the key had. A new key in a full cache drops the
    /// oldest entry without saying so.
    pub fn put(&mut self, key: K, value: V) -> Option<V> {
        match self.insert(key, value) {
            Displaced::Replaced(_, old) => Some(old),
            Displaced::Nothing | Displaced::Evicted(..) => None,
        }
    }

    /// As [`LruCache::put`], but answers whatever left the cache: the key with its old value, or the oldest entry
    /// that made room.
    pub fn push(&mut self, key: K, value: V) -> Option<(K, V)> {
        match self.insert(key, value) {
            Displaced::Replaced(key, old) | Displaced::Evicted(key, old) => Some((key, old)),
            Displaced::Nothing => None,
        }
    }

    /// The value of `key`, without making it any newer.
    #[must_use]
    pub fn peek<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let at = *self.index.get(key)?;
        self.slots.get(at)?.as_ref().map(|node| &node.value)
    }

    /// The value of `key` to change in place, without making it any newer.
    pub fn peek_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let at = *self.index.get(key)?;
        self.value_at(at)
    }

    /// The value of `key` to read or change, which becomes the newest entry.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let at = *self.index.get(key)?;
        self.promote(at);
        self.value_at(at)
    }

    /// Remove `key` and answer its value.
    pub fn pop<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let at = self.index.remove(key)?;
        self.release(at).map(|node| node.value)
    }

    /// Remove and answer the least recently used entry.
    pub fn pop_lru(&mut self) -> Option<(K, V)> {
        let node = self.release(self.oldest?)?;
        self.index.remove(node.key.borrow());
        Some((node.key, node.value))
    }

    /// Forget every entry.
    pub fn clear(&mut self) {
        self.index.clear();
        self.slots.clear();
        self.free.clear();
        self.newest = None;
        self.oldest = None;
    }

    fn insert(&mut self, key: K, value: V) -> Displaced<K, V> {
        if let Some(&at) = self.index.get(&key) {
            self.promote(at);
            return match self.value_at(at) {
                Some(held) => Displaced::Replaced(key, std::mem::replace(held, value)),
                None => Displaced::Nothing,
            };
        }
        let evicted = if self.index.len() >= self.capacity {
            self.pop_lru()
        } else {
            None
        };
        let node = Node {
            key: key.clone(),
            value,
            newer: None,
            older: None,
        };
        let at = match self.free.pop() {
            Some(at) => {
                if let Some(slot) = self.slots.get_mut(at) {
                    *slot = Some(node);
                }
                at
            }
            None => {
                let at = self.slots.len();
                self.slots.push(Some(node));
                at
            }
        };
        self.index.insert(key, at);
        self.link_newest(at);
        match evicted {
            Some((key, value)) => Displaced::Evicted(key, value),
            None => Displaced::Nothing,
        }
    }

    fn node_mut(&mut self, at: usize) -> Option<&mut Node<K, V>> {
        self.slots.get_mut(at)?.as_mut()
    }

    fn value_at(&mut self, at: usize) -> Option<&mut V> {
        self.node_mut(at).map(|node| &mut node.value)
    }

    fn promote(&mut self, at: usize) {
        if self.newest != Some(at) {
            self.unlink(at);
            self.link_newest(at);
        }
    }

    /// Unlink the entry of `at`, free its slot and hand it over. The index is the caller's to update.
    fn release(&mut self, at: usize) -> Option<Node<K, V>> {
        self.unlink(at);
        let node = self.slots.get_mut(at)?.take()?;
        self.free.push(at);
        Some(node)
    }

    fn unlink(&mut self, at: usize) {
        let Some(node) = self.node_mut(at) else {
            return;
        };
        let (newer, older) = (node.newer, node.older);
        match newer.and_then(|n| self.node_mut(n)) {
            Some(node) => node.older = older,
            None => self.newest = older,
        }
        match older.and_then(|o| self.node_mut(o)) {
            Some(node) => node.newer = newer,
            None => self.oldest = newer,
        }
    }

    fn link_newest(&mut self, at: usize) {
        let head = self.newest;
        if let Some(node) = self.node_mut(at) {
            node.newer = None;
            node.older = head;
        }
        match head.and_then(|h| self.node_mut(h)) {
            Some(node) => node.newer = Some(at),
            None => self.oldest = Some(at),
        }
        self.newest = Some(at);
    }
}
