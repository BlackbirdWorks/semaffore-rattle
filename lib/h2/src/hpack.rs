//! HPACK, RFC 7541.

mod decoder;
mod encoder;
mod huffman;
mod huffman_table;
mod integer;
mod table;

pub use decoder::{Block, Decoder, Field};
pub use encoder::Encoder;
pub use huffman::{huffman_decode, huffman_encode, huffman_len};

use std::fmt;

/// The table size both sides start with (`SETTINGS_HEADER_TABLE_SIZE`).
pub const DEFAULT_TABLE_SIZE: usize = 4096;

/// Why a header block is refused. After any of these the decoder's table is out of step with the encoder's, so the
/// connection must end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HpackError {
    /// An index that names no entry.
    Index,
    /// An integer longer than five octets.
    Integer,
    /// The block ends inside a field.
    Truncated,
    /// A Huffman string with the end symbol or bad padding.
    Huffman,
    /// A table size update that is too large or comes after a field.
    TableSize,
    /// The header list is over four times its limit.
    ListTooLarge,
}

impl fmt::Display for HpackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Index => "hpack index out of range",
            Self::Integer => "hpack integer too long",
            Self::Truncated => "hpack block ends inside a field",
            Self::Huffman => "bad hpack huffman string",
            Self::TableSize => "bad hpack table size update",
            Self::ListTooLarge => "header list far over its limit",
        })
    }
}

impl std::error::Error for HpackError {}
