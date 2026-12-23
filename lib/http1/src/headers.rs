use std::fmt;

use crate::error::HeaderError;

/// Headers in the order given, repeats kept, names looked up without regard to case. Every name is a token and no
/// value holds a control byte other than a tab, so writing them cannot add a line.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct HeaderMap {
    bytes: Vec<u8>,
    entries: Vec<Entry>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Entry {
    start: usize,
    colon: usize,
    end: usize,
}

pub(crate) const fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

pub(crate) fn is_token(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.iter().copied().all(is_token_byte)
}

pub(crate) const fn is_value_byte(byte: u8) -> bool {
    byte == b'\t' || (byte >= b' ' && byte != 0x7f)
}

impl HeaderMap {
    /// An empty map.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            entries: Vec::new(),
        }
    }

    /// Adds one header after the others.
    ///
    /// # Errors
    /// [`HeaderError`] when the name is not a token or the value holds a control byte; the map is unchanged.
    pub fn append(
        &mut self,
        name: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<(), HeaderError> {
        let (name, value) = (name.as_ref(), value.as_ref());
        if !is_token(name) {
            return Err(HeaderError::Name);
        }
        if !value.iter().copied().all(is_value_byte) {
            return Err(HeaderError::Value);
        }
        let start = self.bytes.len();
        self.bytes.extend_from_slice(name);
        let colon = self.bytes.len();
        self.bytes.extend_from_slice(value);
        self.entries.push(Entry {
            start,
            colon,
            end: self.bytes.len(),
        });
        Ok(())
    }

    /// Adds one header ahead of the line at `place`, after the others when there are fewer.
    ///
    /// # Errors
    /// [`HeaderError`] as [`HeaderMap::append`]; the map is unchanged.
    pub fn insert(
        &mut self,
        place: usize,
        name: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<(), HeaderError> {
        let mut map = Self::new();
        map.append(name, value)?;
        let at = place.min(self.len());
        let mut whole = Self::new();
        for (name, value) in self.iter().take(at) {
            whole.append(name, value)?;
        }
        for (name, value) in map.iter() {
            whole.append(name, value)?;
        }
        for (name, value) in self.iter().skip(at) {
            whole.append(name, value)?;
        }
        *self = whole;
        Ok(())
    }

    /// Takes out every line of `name`; true when there was one.
    pub fn remove(&mut self, name: &str) -> bool {
        if !self.contains(name) {
            return false;
        }
        let mut kept = Self::new();
        for (known, value) in self.iter() {
            if !known.eq_ignore_ascii_case(name) {
                // taken once already
                let _ = kept.append(known, value);
            }
        }
        *self = kept;
        true
    }

    /// The headers as name and value, the name as it was given.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.entries.iter().map(|entry| {
            let name = self.bytes.get(entry.start..entry.colon).unwrap_or_default();
            let value = self.bytes.get(entry.colon..entry.end).unwrap_or_default();
            // a token is ascii
            (std::str::from_utf8(name).unwrap_or_default(), value)
        })
    }

    /// Every value of `name`, in order.
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a [u8]> {
        self.iter()
            .filter(move |(known, _)| known.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    }

    /// The first value of `name`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&[u8]> {
        self.iter()
            .find(|(known, _)| known.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    }

    /// Whether `name` is there.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Whether a comma list of `name` holds `token`, without regard to case. A value with a byte that is not ASCII is
    /// not read, as hyper reads it.
    #[must_use]
    pub fn has_token(&self, name: &str, token: &str) -> bool {
        self.get_all(name)
            .filter(|value| value.is_ascii())
            .flat_map(|value| value.split(|&byte| byte == b','))
            .any(|item| item.trim_ascii().eq_ignore_ascii_case(token.as_bytes()))
    }

    /// The number of header lines.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether there is no header.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl fmt::Debug for HeaderMap {
    /// Names only: a value may be a credential.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.iter().map(|(name, _)| name))
            .finish()
    }
}
