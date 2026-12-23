//! Segment membership: static sets, dynamic `snapshot` and dynamic `lookup` segments (port of semaphore's
//! `modules/core/segment`, `resolver` and `valkeysegment`).

mod breaker;
// TODO: the allow goes when `Segments` lands and uses the shards
#[allow(dead_code)]
mod lru;
mod probe;

use std::sync::{Mutex, MutexGuard};

pub use breaker::{Breaker, BreakerState, BreakerTuning, Outcome};
pub use lru::Lru;
pub use probe::{ProbePlan, ProbeSegment, SnapshotProbe, MAX_INIT_PROBES, PROBE_ID};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
