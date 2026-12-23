//! A request head from the fields of a header block, accepted as `h2` and `http` accept it.

use std::fmt;

use sr_http1::HeaderMap;

use crate::hpack::Field;

/// The longest path `http::Uri` holds.
const MAX_PATH: usize = 65_534;
const MAX_SCHEME: usize = 64;

/// The head of a request.
#[derive(Clone, PartialEq, Eq)]
pub struct RequestHead {
    method: String,
    scheme: Option<String>,
    authority: Option<String>,
    path: String,
    headers: HeaderMap,
}

impl RequestHead {
    /// The method, a token.
    #[must_use]
    pub fn method(&self) -> &str {
        &self.method
    }

    /// The scheme, absent only for `CONNECT`.
    #[must_use]
    pub fn scheme(&self) -> Option<&str> {
        self.scheme.as_deref()
    }

    /// The `:authority` pseudo-header.
    #[must_use]
    pub fn authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    /// Path and query, without a fragment; empty only for `CONNECT`.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// The fields other than pseudo-headers, in order.
    #[must_use]
    pub const fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

impl fmt::Debug for RequestHead {
    /// Method and header names only: the rest may name a flag or carry a credential.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestHead")
            .field("method", &self.method)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

/// The block cannot be an HTTP message at all, which `h2` treats as a failure of the whole connection.
#[derive(Debug)]
pub(crate) struct Unreadable;

fn token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

fn readable(field: &Field) -> bool {
    let value = &field.value;
    let visible = value
        .iter()
        .all(|&b| b == b'\t' || (b >= b' ' && b != 0x7f));
    match field.name.as_slice() {
        b":method" => !value.is_empty() && value.iter().all(|&b| token(b)),
        b":scheme" | b":authority" | b":path" | b":protocol" => std::str::from_utf8(value).is_ok(),
        b":status" => value.len() == 3 && value.iter().all(u8::is_ascii_digit),
        name => {
            !name.is_empty() && name.iter().all(|&b| token(b) && !b.is_ascii_uppercase()) && visible
        }
    }
}

/// Fields that only speak of one HTTP/1.1 connection.
pub(crate) fn connection_specific(name: &[u8], value: &[u8]) -> bool {
    match name {
        b"connection" | b"transfer-encoding" | b"upgrade" | b"keep-alive" | b"proxy-connection" => {
            true
        }
        b"te" => value != b"trailers",
        _ => false,
    }
}

/// The pseudo-headers and fields of one block.
#[derive(Debug, Default)]
pub(crate) struct Message {
    method: Option<String>,
    scheme: Option<String>,
    authority: Option<String>,
    path: Option<String>,
    status: bool,
    protocol: bool,
    pub(crate) headers: HeaderMap,
    /// A rule was broken that costs the stream only.
    pub(crate) malformed: bool,
}

impl Message {
    pub(crate) fn read(fields: Vec<Field>) -> Result<Self, Unreadable> {
        let mut message = Self::default();
        let mut regular = false;
        for field in fields {
            if !readable(&field) {
                return Err(Unreadable);
            }
            if field.name.first() == Some(&b':') {
                if !matches!(
                    field.name.as_slice(),
                    b":method" | b":scheme" | b":authority" | b":path" | b":protocol" | b":status"
                ) {
                    return Err(Unreadable);
                }
                message.pseudo(&field, regular)?;
            } else if connection_specific(&field.name, &field.value) {
                message.malformed = true;
            } else {
                regular = true;
                message
                    .headers
                    .append(&field.name, &field.value)
                    .map_err(|_| Unreadable)?;
            }
        }
        Ok(message)
    }

    fn pseudo(&mut self, field: &Field, late: bool) -> Result<(), Unreadable> {
        let text = std::str::from_utf8(&field.value).map_err(|_| Unreadable)?;
        let slot = match field.name.as_slice() {
            b":method" => &mut self.method,
            b":scheme" => &mut self.scheme,
            b":authority" => &mut self.authority,
            b":path" => &mut self.path,
            b":status" => {
                self.malformed |= late || self.status;
                self.status = true;
                return Ok(());
            }
            _ => {
                self.malformed |= late || self.protocol;
                self.protocol = true;
                return Ok(());
            }
        };
        self.malformed |= late || slot.is_some();
        *slot = Some(text.to_owned());
        Ok(())
    }

    /// The request this block makes, or nothing when the stream must be reset.
    pub(crate) fn into_request(self) -> Option<RequestHead> {
        let method = self.method?;
        let connect = method == "CONNECT";
        if self.status || self.protocol {
            return None;
        }
        if self.authority.as_deref().is_some_and(|a| !authority(a)) {
            return None;
        }
        let scheme_ok = match self.scheme.as_deref() {
            Some(text) => !connect && scheme(text),
            None => connect,
        };
        let path = match self.path {
            Some(mut path) if !connect => {
                if !path_and_query(&path) {
                    return None;
                }
                if let Some(at) = path.find('#') {
                    path.truncate(at);
                }
                path
            }
            None if connect => String::new(),
            None | Some(_) => return None,
        };
        scheme_ok.then_some(RequestHead {
            method,
            scheme: self.scheme,
            authority: self.authority,
            path,
            headers: self.headers,
        })
    }
}

fn scheme(text: &str) -> bool {
    text.len() <= MAX_SCHEME
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
}

fn path_and_query(text: &str) -> bool {
    if text == "*" {
        return true;
    }
    if text.len() > MAX_PATH || !matches!(text.bytes().next(), Some(b'/' | b'?' | b'#')) {
        return false;
    }
    let mut query = false;
    for byte in text.bytes() {
        let allowed = match byte {
            b'#' => return true,
            b'?' if !query => {
                query = true;
                true
            }
            b'"' | b'{' | b'}' => !query,
            0x21 | 0x24..=0x3b | 0x3d | 0x3f..=0x7e | 0x80.. => true,
            _ => false,
        };
        if !allowed {
            return false;
        }
    }
    true
}

fn authority(text: &str) -> bool {
    let (mut colons, mut open, mut closed, mut percent) = (0_usize, false, false, false);
    for (at, byte) in text.bytes().enumerate() {
        match byte {
            b':' => colons = colons.saturating_add(1),
            b'%' => percent = true,
            b'[' if percent || open => return false,
            b'[' => open = true,
            b']' if !open || closed => return false,
            b']' => (closed, colons, percent) = (true, 0, false),
            b'@' if at.saturating_add(1) == text.len() => return false,
            b'@' => (colons, percent) = (0, false),
            _ if byte.is_ascii_alphanumeric() || b"!$&'()*+,-.;=_~".contains(&byte) => {}
            _ => return false,
        }
        if colons > 8 {
            return false;
        }
    }
    !text.is_empty() && open == closed && colons <= 1 && !percent
}
