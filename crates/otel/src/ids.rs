//! Trace and span ids: unpredictable and never zero.

use sr_otlp::span::{SpanId, TraceId};

/// Where the random bytes of ids come from.
pub trait IdSource: Send + Sync {
    /// Fill `buffer` with random bytes; false when none can be had.
    fn fill(&self, buffer: &mut [u8]) -> bool;
}

/// The kernel's generator.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemIds;

impl IdSource for SystemIds {
    fn fill(&self, buffer: &mut [u8]) -> bool {
        sr_sys::random(buffer).is_ok()
    }
}

/// A source that only gives zeros must not hang a request.
const DRAWS: u8 = 4;

/// A new trace id, never zero; `None` when the source gives no random bytes.
pub fn new_trace_id(source: &dyn IdSource) -> Option<TraceId> {
    let mut bytes = [0; 16];
    for _ in 0..DRAWS {
        if !source.fill(&mut bytes) {
            return None;
        }
        if let Some(id) = TraceId::from_random(bytes) {
            return Some(id);
        }
    }
    None
}

/// A new span id, never zero; `None` when the source gives no random bytes.
pub fn new_span_id(source: &dyn IdSource) -> Option<SpanId> {
    let mut bytes = [0; 8];
    for _ in 0..DRAWS {
        if !source.fill(&mut bytes) {
            return None;
        }
        if let Some(id) = SpanId::from_random(bytes) {
            return Some(id);
        }
    }
    None
}
