//! Integers with an n-bit prefix, RFC 7541 section 5.1.

use super::HpackError;

/// The most octets after the prefix, as `h2` reads them: values stay under 2^29.
const MAX_CONTINUATION: u32 = 4;

/// Takes one integer from the front of `input`; `mask` covers the prefix bits of the first octet.
pub(super) fn decode(input: &mut &[u8], mask: u8) -> Result<usize, HpackError> {
    let (&first, rest) = input.split_first().ok_or(HpackError::Truncated)?;
    *input = rest;
    let mut value = usize::from(first & mask);
    if first & mask < mask {
        return Ok(value);
    }
    let mut shift = 0_u32;
    for _ in 0..MAX_CONTINUATION {
        let (&octet, rest) = input.split_first().ok_or(HpackError::Truncated)?;
        *input = rest;
        let part = usize::from(octet & 0x7f)
            .checked_shl(shift)
            .ok_or(HpackError::Integer)?;
        value = value.checked_add(part).ok_or(HpackError::Integer)?;
        if octet & 0x80 == 0 {
            return Ok(value);
        }
        shift = shift.saturating_add(7);
    }
    Err(HpackError::Integer)
}

/// Writes `value` after the pattern bits `high`.
pub(super) fn encode(value: usize, mask: u8, high: u8, out: &mut Vec<u8>) {
    let limit = usize::from(mask);
    if value < limit {
        out.push(high | u8::try_from(value).unwrap_or(mask));
        return;
    }
    out.push(high | mask);
    let mut rest = value.saturating_sub(limit);
    while rest >= 0x80 {
        out.push(0x80 | u8::try_from(rest & 0x7f).unwrap_or(0));
        rest >>= 7;
    }
    out.push(u8::try_from(rest).unwrap_or(0));
}
