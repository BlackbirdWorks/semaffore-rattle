//! Small text helpers.

use std::borrow::Cow;

/// Lower-case hex of bytes.
///
/// # Examples
///
/// ```
/// assert_eq!(sr_core::text::hex(&[0x0a, 0xff]), "0aff");
/// ```
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        out.extend(char::from_digit(u32::from(byte >> 4), 16));
        out.extend(char::from_digit(u32::from(byte & 0x0f), 16));
    }
    out
}

/// The text of a document as semaphore's YAML reader takes it.
///
/// UTF-16 behind its byte order mark, else UTF-8. The mark stays in the text, as the mark of a UTF-8 file does, so the
/// readers count a second one. `None` for a body that is neither.
///
/// ```
/// assert_eq!(sr_core::text::document(b"a").as_deref(), Some("a"));
/// ```
#[must_use]
pub fn document(body: &[u8]) -> Option<Cow<'_, str>> {
    let unit = match body {
        [0xff, 0xfe, ..] => u16::from_le_bytes,
        [0xfe, 0xff, ..] => u16::from_be_bytes,
        _ => return std::str::from_utf8(body).ok().map(Cow::Borrowed),
    };
    if body.len().checked_rem(2) != Some(0) {
        return None;
    }
    // the length is even, so every chunk has two bytes and none is left out
    let units = body
        .chunks(2)
        .filter_map(|pair| <[u8; 2]>::try_from(pair).ok().map(unit));
    char::decode_utf16(units)
        .collect::<Result<String, _>>()
        .ok()
        .map(Cow::Owned)
}
