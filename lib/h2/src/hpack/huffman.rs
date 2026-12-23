//! Huffman strings, RFC 7541 section 5.2.

use super::huffman_table::{BY_LENGTH, CODES, SYMBOLS};
use super::HpackError;

/// The octets `text` takes when Huffman coded.
#[must_use]
pub fn huffman_len(text: &[u8]) -> usize {
    let bits = text.iter().fold(0_usize, |bits, &byte| {
        let length = CODES
            .get(usize::from(byte))
            .map_or(0, |&(_, length)| length);
        bits.saturating_add(usize::from(length))
    });
    bits.div_ceil(8)
}

/// Appends `text` Huffman coded.
pub fn huffman_encode(text: &[u8], out: &mut Vec<u8>) {
    // at most 7 bits wait between symbols and a code is at most 30, so 64 bits never overflow
    let mut pending = 0_u64;
    let mut bits = 0_u32;
    for &byte in text {
        let Some(&(code, length)) = CODES.get(usize::from(byte)) else {
            continue;
        };
        pending = (pending << length) | u64::from(code);
        bits = bits.saturating_add(u32::from(length));
        while bits >= 8 {
            bits = bits.saturating_sub(8);
            out.push(low_octet(pending >> bits));
        }
    }
    if bits > 0 {
        let free = 8_u32.saturating_sub(bits);
        let ones = 0xff_u64 >> bits;
        out.push(low_octet((pending << free) | ones));
    }
}

fn low_octet(value: u64) -> u8 {
    u8::try_from(value & 0xff).unwrap_or(0)
}

/// Decodes a Huffman string.
///
/// # Errors
/// [`HpackError::Huffman`] when the end symbol is inside, or the padding is over 7 bits or not all ones.
pub fn huffman_decode(wire: &[u8]) -> Result<Vec<u8>, HpackError> {
    // the shortest code is 5 bits
    let mut text = Vec::with_capacity(wire.len().saturating_mul(8) / 5);
    let mut code = 0_u32;
    let mut length = 0_usize;
    for &octet in wire {
        for bit in (0..8_u32).rev() {
            code = (code << 1) | u32::from((octet >> bit) & 1);
            length = length.saturating_add(1);
            let &(first, index, count) = BY_LENGTH.get(length).ok_or(HpackError::Huffman)?;
            let offset = code.wrapping_sub(first);
            if offset < u32::from(count) {
                let at = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .saturating_add(usize::from(index));
                let symbol = SYMBOLS.get(at).ok_or(HpackError::Huffman)?;
                text.push(u8::try_from(*symbol).map_err(|_| HpackError::Huffman)?);
                code = 0;
                length = 0;
            }
        }
    }
    let ones = 1_u32
        .checked_shl(u32::try_from(length).unwrap_or(u32::MAX))
        .map_or(0, |bit| bit.wrapping_sub(1));
    if length > 7 || code != ones {
        return Err(HpackError::Huffman);
    }
    Ok(text)
}
