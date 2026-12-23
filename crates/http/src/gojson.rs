//! The bytes of Go's `encoding/json` encoder.
//!
//! A float with an integral value has no `.0`, a large or small float
//! has Go's exponent form, and `<`, `>`, `&`, U+2028 and U+2029 are escaped. The `ETag` of a bulk answer hashes these
//! bytes, so a client that moves between the two relays sees the same tag. The encoder itself is `sr-json`'s.

use sr_json::Value;

/// Serialise `value` as Go's `json.Marshal` writes it (without the final newline of an `Encoder`).
#[must_use]
pub fn to_vec(value: &Value) -> Vec<u8> {
    sr_json::to_go_vec(value)
}
