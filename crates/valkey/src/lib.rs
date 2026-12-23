//! The Valkey adapter of the relay. [`ValkeyStore`] is the store of the segments on [`client`], the layer that stands
//! where semaffore uses the GLIDE client.
//!
//! One lookup call is ONE batch (`MULTI`/`EXEC` unless the connection sets `atomic: false`). Whether the server is a
//! cluster is asked at the connect; on a cluster each hash slot goes to its own node, so a node that hangs or is down
//! costs only its own lookups. A lookup batch is tried again after a network error only when the connection has a
//! `retry` block that does not say `attempts: 0` and the batch has no transaction. Errors and logs carry no key,
//! member or credential.

pub mod client;
mod connector;
pub mod dial;
mod errors;
mod link;
mod options;
pub mod shards;
mod store;
pub mod topology;
pub mod usage;

pub use errors::{
    classify, classify_check, classify_write, is_denied, is_malformed, is_transaction_denied,
    reply_code, slot_of, WriteError,
};
pub use link::{Client, Link};
pub use options::{DialTracer, GlideOptions, ReadFrom, RetryWaiter};
pub use store::{slot_groups, ValkeyBuildError, ValkeyStore};
