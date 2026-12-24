//! The original's `relay` suite: rows that run a relay, or its loader, in this process.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic
)]

#[path = "../common/mod.rs"]
mod common;
mod http_surface;
mod loader;
mod reload;
mod rig;
#[path = "../common/seg_store.rs"]
mod seg_store;
mod segments;
