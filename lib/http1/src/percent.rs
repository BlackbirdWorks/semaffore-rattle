use std::borrow::Cow;

fn hex(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|digit| u8::try_from(digit).ok())
}

/// The byte of the escape that starts `rest`, and what follows it.
fn escape(rest: &[u8]) -> Option<(u8, &[u8])> {
    match rest {
        [b'%', high, low, after @ ..] => Some(((hex(*high)? << 4) | hex(*low)?, after)),
        _ => None,
    }
}

/// `%XX` replaced by its byte; anything else stays, as `percent_decode_str` of the `percent-encoding` crate.
#[must_use]
pub fn percent_decode(input: &[u8]) -> Cow<'_, [u8]> {
    if !input.contains(&b'%') {
        return Cow::Borrowed(input);
    }
    let mut out = Vec::with_capacity(input.len());
    let mut rest = input;
    while let Some((&first, tail)) = rest.split_first() {
        if let Some((byte, after)) = escape(rest) {
            out.push(byte);
            rest = after;
        } else {
            out.push(first);
            rest = tail;
        }
    }
    Cow::Owned(out)
}

/// A query name or value as Go's `url.QueryUnescape` reads it: `+` is a space, and a broken escape gives `None`.
#[must_use]
pub fn query_unescape(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&first, tail)) = rest.split_first() {
        match first {
            b'%' => {
                let (byte, after) = escape(rest)?;
                out.push(byte);
                rest = after;
                continue;
            }
            b'+' => out.push(b' '),
            other => out.push(other),
        }
        rest = tail;
    }
    Some(out)
}

/// The `name=value` pairs of a query, still escaped. Empty pairs and pairs with a `;` are left out, as Go's
/// `url.ParseQuery` leaves them out.
pub fn query_pairs(query: &str) -> impl Iterator<Item = (&str, &str)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty() && !pair.contains(';'))
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
}
