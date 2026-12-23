//! The identity of a span: ids and the context that travels between processes.

use std::fmt;

use crate::tracestate::TraceState;

/// The trace flag of a sampled trace.
pub const SAMPLED: u8 = 0x01;

macro_rules! id {
    ($(#[$doc:meta])* $name:ident, $len:literal, $int:ty) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $name([u8; $len]);

        impl $name {
            /// The id that names nothing.
            pub const INVALID: Self = Self([0; $len]);

            /// The id from random bytes; `None` when they are all zero, so the caller draws again.
            #[must_use]
            pub fn from_random(bytes: [u8; $len]) -> Option<Self> {
                Some(Self(bytes)).filter(|id| id.is_valid())
            }

            /// Whether some byte is not zero.
            #[must_use]
            pub fn is_valid(self) -> bool {
                self != Self::INVALID
            }

            /// The bytes, big end first.
            #[must_use]
            pub fn bytes(self) -> [u8; $len] {
                self.0
            }

            /// Read hexadecimal as the SDK does (`from_str_radix`): short text and a leading `+` are taken.
            #[must_use]
            pub fn from_hex(text: &str) -> Option<Self> {
                <$int>::from_str_radix(text, 16).ok().map(|value| Self(value.to_be_bytes()))
            }
        }

        impl From<[u8; $len]> for $name {
            fn from(bytes: [u8; $len]) -> Self {
                Self(bytes)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
            }
        }
    };
}

id!(
    /// A trace id.
    TraceId,
    16,
    u128
);
id!(
    /// A span id.
    SpanId,
    8,
    u64
);

/// What identifies a span to another process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanContext {
    trace_id: TraceId,
    span_id: SpanId,
    flags: u8,
    remote: bool,
    state: TraceState,
}

impl SpanContext {
    /// A local, unsampled context with no trace state.
    #[must_use]
    pub fn new(trace_id: TraceId, span_id: SpanId) -> Self {
        Self {
            trace_id,
            span_id,
            flags: 0,
            remote: false,
            state: TraceState::default(),
        }
    }

    /// The same with these trace flags.
    #[must_use]
    pub fn with_flags(mut self, flags: u8) -> Self {
        self.flags = flags;
        self
    }

    /// The same, marked as received from another process or not.
    #[must_use]
    pub fn with_remote(mut self, remote: bool) -> Self {
        self.remote = remote;
        self
    }

    /// The same with this trace state.
    #[must_use]
    pub fn with_state(mut self, state: TraceState) -> Self {
        self.state = state;
        self
    }

    /// The trace id.
    #[must_use]
    pub fn trace_id(&self) -> TraceId {
        self.trace_id
    }

    /// The span id.
    #[must_use]
    pub fn span_id(&self) -> SpanId {
        self.span_id
    }

    /// The trace flags.
    #[must_use]
    pub fn flags(&self) -> u8 {
        self.flags
    }

    /// Whether the trace is sampled.
    #[must_use]
    pub fn is_sampled(&self) -> bool {
        self.flags & SAMPLED != 0
    }

    /// Whether it came from another process.
    #[must_use]
    pub fn is_remote(&self) -> bool {
        self.remote
    }

    /// The trace state.
    #[must_use]
    pub fn state(&self) -> &TraceState {
        &self.state
    }

    /// Whether both ids name something.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.trace_id.is_valid() && self.span_id.is_valid()
    }
}
