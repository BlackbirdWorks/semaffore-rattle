//! Rows were cross-checked against `lru` 0.18.5, which this crate replaces.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::num::NonZeroUsize;

use sr_lru::LruCache;

#[derive(Debug, Clone, Copy)]
enum Op {
    Put(&'static str, u32),
    Push(&'static str, u32),
    Pop(&'static str),
    PopLru,
    Peek(&'static str),
    PeekSet(&'static str, u32),
    GetSet(&'static str, u32),
    Get(&'static str),
    Len,
    IsEmpty,
    Clear,
}

#[derive(Debug, PartialEq, Eq)]
enum Out {
    Unit,
    Value(Option<u32>),
    Pair(Option<(&'static str, u32)>),
    Size(usize),
    Flag(bool),
}

fn apply(cache: &mut LruCache<&'static str, u32>, op: Op) -> Out {
    match op {
        Op::Put(k, v) => Out::Value(cache.put(k, v)),
        Op::Push(k, v) => Out::Pair(cache.push(k, v)),
        Op::Pop(k) => Out::Value(cache.pop::<&str>(&k)),
        Op::PopLru => Out::Pair(cache.pop_lru()),
        Op::Peek(k) => Out::Value(cache.peek::<&str>(&k).copied()),
        Op::PeekSet(k, v) => Out::Value(
            cache
                .peek_mut::<&str>(&k)
                .map(|held| std::mem::replace(held, v)),
        ),
        Op::Get(k) => Out::Value(cache.get_mut::<&str>(&k).map(|held| *held)),
        Op::GetSet(k, v) => Out::Value(
            cache
                .get_mut::<&str>(&k)
                .map(|held| std::mem::replace(held, v)),
        ),
        Op::Len => Out::Size(cache.len()),
        Op::IsEmpty => Out::Flag(cache.is_empty()),
        Op::Clear => {
            cache.clear();
            Out::Unit
        }
    }
}

fn drain(cache: &mut LruCache<&'static str, u32>) -> Vec<(&'static str, u32)> {
    std::iter::from_fn(|| cache.pop_lru()).collect()
}

struct Row {
    name: &'static str,
    /// Zero stands for an unbounded cache.
    capacity: usize,
    steps: &'static [(Op, Out)],
    /// What is left, least recently used first.
    left: &'static [(&'static str, u32)],
}

use Op::{Clear, Get, GetSet, IsEmpty, Len, Peek, PeekSet, Pop, PopLru, Push, Put};
use Out::{Flag, Pair, Size, Unit, Value};

const ROWS: &[Row] = &[
    Row {
        name: "new cache is empty",
        capacity: 2,
        steps: &[
            (Len, Size(0)),
            (IsEmpty, Flag(true)),
            (PopLru, Pair(None)),
            (Pop("a"), Value(None)),
            (Peek("a"), Value(None)),
            (Get("a"), Value(None)),
            (PeekSet("a", 1), Value(None)),
        ],
        left: &[],
    },
    Row {
        name: "put answers the old value of the key only",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("a", 2), Value(Some(1))),
            (Len, Size(1)),
            (IsEmpty, Flag(false)),
        ],
        left: &[("a", 2)],
    },
    Row {
        name: "put at capacity drops the oldest and says nothing",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Put("c", 3), Value(None)),
            (Len, Size(2)),
            (Peek("a"), Value(None)),
        ],
        left: &[("b", 2), ("c", 3)],
    },
    Row {
        name: "put of a held key makes it the newest and drops nothing",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Put("a", 3), Value(Some(1))),
        ],
        left: &[("b", 2), ("a", 3)],
    },
    Row {
        name: "push answers the dropped entry",
        capacity: 2,
        steps: &[
            (Push("a", 1), Pair(None)),
            (Push("b", 2), Pair(None)),
            (Push("c", 3), Pair(Some(("a", 1)))),
        ],
        left: &[("b", 2), ("c", 3)],
    },
    Row {
        name: "push of a held key answers its old pair and makes it the newest",
        capacity: 2,
        steps: &[
            (Push("a", 1), Pair(None)),
            (Push("b", 2), Pair(None)),
            (Push("a", 3), Pair(Some(("a", 1)))),
        ],
        left: &[("b", 2), ("a", 3)],
    },
    Row {
        name: "get_mut makes the entry the newest",
        capacity: 3,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Put("c", 3), Value(None)),
            (Get("a"), Value(Some(1))),
            (GetSet("b", 20), Value(Some(2))),
            (Put("d", 4), Value(None)),
        ],
        left: &[("a", 1), ("b", 20), ("d", 4)],
    },
    Row {
        name: "get_mut of the newest and of a missing key keeps the order",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Get("b"), Value(Some(2))),
            (Get("z"), Value(None)),
        ],
        left: &[("a", 1), ("b", 2)],
    },
    Row {
        name: "peek and peek_mut keep the order",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Peek("a"), Value(Some(1))),
            (PeekSet("a", 10), Value(Some(1))),
            (Put("c", 3), Value(None)),
            (Peek("a"), Value(None)),
        ],
        left: &[("b", 2), ("c", 3)],
    },
    Row {
        name: "pop takes from the middle and from both ends",
        capacity: 5,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Put("c", 3), Value(None)),
            (Put("d", 4), Value(None)),
            (Put("e", 5), Value(None)),
            (Pop("c"), Value(Some(3))),
            (Pop("a"), Value(Some(1))),
            (Pop("e"), Value(Some(5))),
            (Pop("e"), Value(None)),
            (Len, Size(2)),
        ],
        left: &[("b", 2), ("d", 4)],
    },
    Row {
        name: "room left by pop and pop_lru is used before anything is dropped",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (PopLru, Pair(Some(("a", 1)))),
            (Put("c", 3), Value(None)),
            (Pop("b"), Value(Some(2))),
            (Push("d", 4), Pair(None)),
        ],
        left: &[("c", 3), ("d", 4)],
    },
    Row {
        name: "capacity one",
        capacity: 1,
        steps: &[
            (Put("a", 1), Value(None)),
            (Push("b", 2), Pair(Some(("a", 1)))),
            (Put("b", 3), Value(Some(2))),
            (Put("c", 4), Value(None)),
            (Len, Size(1)),
        ],
        left: &[("c", 4)],
    },
    Row {
        name: "clear forgets everything and the cache works again",
        capacity: 2,
        steps: &[
            (Put("a", 1), Value(None)),
            (Put("b", 2), Value(None)),
            (Clear, Unit),
            (Len, Size(0)),
            (Peek("a"), Value(None)),
            (PopLru, Pair(None)),
            (Put("c", 3), Value(None)),
        ],
        left: &[("c", 3)],
    },
    Row {
        name: "unbounded drops nothing",
        capacity: 0,
        steps: &[
            (Push("a", 1), Pair(None)),
            (Push("b", 2), Pair(None)),
            (Push("c", 3), Pair(None)),
            (Len, Size(3)),
        ],
        left: &[("a", 1), ("b", 2), ("c", 3)],
    },
];

#[test]
fn operations_follow_the_replaced_crate() {
    for row in ROWS {
        let mut cache =
            NonZeroUsize::new(row.capacity).map_or_else(LruCache::unbounded, LruCache::new);
        for (at, (op, want)) in row.steps.iter().enumerate() {
            assert_eq!(
                &apply(&mut cache, *op),
                want,
                "{}: step {at} {op:?}",
                row.name
            );
        }
        assert_eq!(drain(&mut cache), row.left, "{}: what is left", row.name);
    }
}

#[test]
fn string_keys_are_looked_up_by_str() {
    let mut cache: LruCache<String, u32> = LruCache::unbounded();
    cache.put("user-1".to_owned(), 1);
    assert_eq!(cache.peek(&"user-1".to_owned()), Some(&1), "peek");
    assert_eq!(
        cache.peek_mut(&"user-1".to_owned()),
        Some(&mut 1),
        "peek_mut"
    );
    assert_eq!(cache.get_mut(&"user-1".to_owned()), Some(&mut 1), "get_mut");
    assert_eq!(cache.pop(&"user-1".to_owned()), Some(1), "pop");
}

#[test]
fn slots_are_reused_over_a_million_replacements() {
    const CAPACITY: u64 = 1_000;
    let room = NonZeroUsize::new(1_000).unwrap();
    let mut bounded: LruCache<u64, u64> = LruCache::new(room);
    // as semaffore-core uses it: unbounded, the caller holds the bound
    let mut unbounded: LruCache<u64, u64> = LruCache::unbounded();
    for key in 0..1_000_000 {
        bounded.put(key, key);
        while unbounded.len() >= room.get() {
            unbounded.pop_lru();
        }
        unbounded.put(key, key);
        if key % 7 == 0 {
            bounded.pop(&(key / 2 + key / 3));
            unbounded.pop(&key);
        }
    }
    for (name, cache) in [("bounded", &mut bounded), ("unbounded", &mut unbounded)] {
        assert_eq!(cache.slots(), 1_000, "{name}: slots");
        cache.clear();
        assert_eq!(cache.slots(), 0, "{name}: slots after clear");
        for key in 0..CAPACITY {
            cache.put(key, key);
        }
        assert_eq!(cache.slots(), 1_000, "{name}: slots when full again");
    }
}
