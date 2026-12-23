//! The `OTEL_*` variables that set up the tracer, the endpoint and `/info`, read once by the binary and handed in.
//!
//! The reader lives with the other sans-I/O parts in `sr-otlp`.

pub use sr_otlp::env::{Variables, NAMES};
