//! The query language of targeting rules, a port of semaphore `rules/parser`.

pub mod limits;
pub mod num;
pub mod trim;
pub mod version;

pub use limits::{Limit, LimitError};
pub use trim::str_trim;
