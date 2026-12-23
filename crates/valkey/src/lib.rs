//! The Valkey adapter of the relay. So far [`client`], the layer that stands where semaffore uses the GLIDE client, and
//! the error tables of the adapter.

pub mod client;
pub mod dial;
mod errors;
mod link;
mod options;
pub mod topology;

pub use errors::{
    classify, classify_check, classify_write, is_denied, is_malformed, is_transaction_denied,
    reply_code, slot_of, WriteError,
};
pub use link::{Client, Link};
pub use options::{DialTracer, GlideOptions, ReadFrom, RetryWaiter};
