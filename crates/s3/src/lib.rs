//! The S3 flag source: a [`Source`](sr_core::source::Source) over one bucket, with what semaffore takes from the AWS
//! SDK written out: addressing, signing, retries and checksums.
//!
//! Each operation of a flag source pass is one client span, `S3.ListObjectsV2` or `S3.GetObject`, however many attempts
//! it takes. It carries no bucket, key or error text.

mod checksum;
mod client;
mod error;
mod source;

pub use client::client_config;
pub use error::S3BuildError;
pub use source::{S3Source, S3Stats, MAX_PAGE};
