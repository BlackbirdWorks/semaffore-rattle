//! The Valkey wire protocol (RESP2 and RESP3) without any I/O.
//!
//! No function here panics on any input, and the decoder allocates no more than its [`Limits`] allow.

mod cluster;
mod decode;
mod encode;
mod error;
mod reply;
mod transaction;
mod value;

pub use cluster::{crc16, key_slot, parse_slots, Node, SlotRange, SLOTS};
pub use decode::{DecodeError, Decoder, Limits, MAX_DEPTH};
pub use encode::{encode_command, EncodeError};
pub use error::{ErrorKind, Redirect, ServerError};
pub use reply::ReplyError;
pub use transaction::{read_transaction, Refusal, TransactionError, TransactionOutcome};
pub use value::Value;
