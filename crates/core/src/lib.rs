//! The core of the relay: the ports (small traits) and the application logic that uses only ports. No store client,
//! no HTTP server: the adapter crates depend on this one, never the other way round.

pub mod cache;
pub mod evaluation;
pub mod flush;
pub mod lanes;
pub mod loader;
pub mod poll;
pub mod pretag;
pub mod ratelimit;
pub mod refresh;
pub mod report;
pub mod round;
pub mod rulefail;
pub mod secret;
pub mod segments;
mod shardmap;
pub mod source;
pub mod state;
pub mod supervisor;
pub mod swap;
pub mod text;
pub mod trace;
pub mod usage;
