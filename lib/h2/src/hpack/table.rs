//! The static table (RFC 7541 appendix A) and the dynamic table (section 4).

use std::collections::VecDeque;

/// What an entry costs beyond its name and value.
pub(super) const ENTRY_OVERHEAD: usize = 32;

pub(super) const STATIC: [(&str, &str); 61] = [
    (":authority", ""),
    (":method", "GET"),
    (":method", "POST"),
    (":path", "/"),
    (":path", "/index.html"),
    (":scheme", "http"),
    (":scheme", "https"),
    (":status", "200"),
    (":status", "204"),
    (":status", "206"),
    (":status", "304"),
    (":status", "400"),
    (":status", "404"),
    (":status", "500"),
    ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"),
    ("accept-language", ""),
    ("accept-ranges", ""),
    ("accept", ""),
    ("access-control-allow-origin", ""),
    ("age", ""),
    ("allow", ""),
    ("authorization", ""),
    ("cache-control", ""),
    ("content-disposition", ""),
    ("content-encoding", ""),
    ("content-language", ""),
    ("content-length", ""),
    ("content-location", ""),
    ("content-range", ""),
    ("content-type", ""),
    ("cookie", ""),
    ("date", ""),
    ("etag", ""),
    ("expect", ""),
    ("expires", ""),
    ("from", ""),
    ("host", ""),
    ("if-match", ""),
    ("if-modified-since", ""),
    ("if-none-match", ""),
    ("if-range", ""),
    ("if-unmodified-since", ""),
    ("last-modified", ""),
    ("link", ""),
    ("location", ""),
    ("max-forwards", ""),
    ("proxy-authenticate", ""),
    ("proxy-authorization", ""),
    ("range", ""),
    ("referer", ""),
    ("refresh", ""),
    ("retry-after", ""),
    ("server", ""),
    ("set-cookie", ""),
    ("strict-transport-security", ""),
    ("transfer-encoding", ""),
    ("user-agent", ""),
    ("vary", ""),
    ("via", ""),
    ("www-authenticate", ""),
];

/// The dynamic table, newest entry first.
#[derive(Clone)]
pub(super) struct Table {
    entries: VecDeque<(Vec<u8>, Vec<u8>)>,
    size: usize,
    max: usize,
}

impl std::fmt::Debug for Table {
    /// Sizes only: an entry may be a credential.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Table({} of {})", self.size, self.max)
    }
}

pub(super) const fn entry_size(name: usize, value: usize) -> usize {
    name.saturating_add(value).saturating_add(ENTRY_OVERHEAD)
}

impl Table {
    pub(super) const fn new(max: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            size: 0,
            max,
        }
    }

    pub(super) const fn size(&self) -> usize {
        self.size
    }

    pub(super) const fn max(&self) -> usize {
        self.max
    }

    pub(super) fn set_max(&mut self, max: usize) {
        self.max = max;
        self.evict(0);
    }

    /// Name and value at an index of the joined address space, which starts at 1.
    pub(super) fn get(&self, index: usize) -> Option<(&[u8], &[u8])> {
        let at = index.checked_sub(1)?;
        match at.checked_sub(STATIC.len()) {
            None => STATIC
                .get(at)
                .map(|(name, value)| (name.as_bytes(), value.as_bytes())),
            Some(at) => self
                .entries
                .get(at)
                .map(|(name, value)| (name.as_slice(), value.as_slice())),
        }
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.entries
            .iter()
            .map(|(name, value)| (name.as_slice(), value.as_slice()))
    }

    fn evict(&mut self, room: usize) {
        while self.size.saturating_add(room) > self.max {
            let Some((name, value)) = self.entries.pop_back() else {
                return;
            };
            self.size = self
                .size
                .saturating_sub(entry_size(name.len(), value.len()));
        }
    }

    /// Adds an entry; one larger than the table only empties it.
    pub(super) fn insert(&mut self, name: Vec<u8>, value: Vec<u8>) {
        let size = entry_size(name.len(), value.len());
        self.evict(size);
        if size <= self.max {
            self.size = self.size.saturating_add(size);
            self.entries.push_front((name, value));
        }
    }
}
