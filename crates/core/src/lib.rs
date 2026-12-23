//! The core of the relay: the ports (small traits) and the application logic that uses only ports. No store client,
//! no HTTP server: the adapter crates depend on this one, never the other way round.

pub mod swap;
