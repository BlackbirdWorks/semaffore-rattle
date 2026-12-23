//! Hashing, encoding and comparison primitives of the relay, on the standard library alone.
//!
//! No function here panics on any input.

pub mod base64;
mod block;
pub mod ct;
pub mod fnv;
pub mod hex;
pub mod hmac;
pub mod sha1;
pub mod sha256;
