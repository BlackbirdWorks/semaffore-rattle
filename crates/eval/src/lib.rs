//! Evaluation of one flag for one evaluation context, ported from semaphore `modules/core/flagdef`.
//!
//! Segment membership is answered by the caller (a `SegmentLookup`); query compilation and evaluation live in
//! `sr-rules`.

pub mod bucket;
pub mod engine;
mod prepared;
pub mod queries;
pub mod schedule;
pub mod validate;
mod value;

pub use engine::{evaluate, Clock, Context, ErrorCode, EvalInputs, Outcome, Reason, RuleFailure};
pub use prepared::PreparedFlag;
pub use queries::Queries;
pub use sr_rules::SegmentStatus;
pub use validate::{validate_flag_file, validate_flags, FindingKind, FlagFinding};
