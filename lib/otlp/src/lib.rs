//! Sans-IO parts of OpenTelemetry: OTLP protobuf, propagation, sampling and `OTEL_*` values.

pub mod common;
pub mod metrics;
pub mod pb;
mod percent;
pub mod propagation;
pub mod span;
pub mod trace;
pub mod tracestate;
