//! Percent escapes, as the crate `percent-encoding` 2.3 reads and writes them.

fn hex_digit(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|d| u8::try_from(d).ok())
}

/// Replace each `%` that two hex digits follow; anything else stays.
pub(crate) fn decode(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        let escaped = match after {
            [high, low, tail @ ..] if byte == b'%' => hex_digit(*high)
                .zip(hex_digit(*low))
                .map(|(high, low)| ((high << 4) | low, tail)),
            _ => None,
        };
        let (next, tail) = escaped.unwrap_or((byte, after));
        out.push(next);
        rest = tail;
    }
    out
}

pub(crate) fn decode_utf8(text: &str) -> Option<String> {
    String::from_utf8(decode(text)).ok()
}

/// Escape controls, non-ASCII bytes, space and `" ; , =`.
pub(crate) fn encode_baggage(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_graphic() && !b"\";,=".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}
