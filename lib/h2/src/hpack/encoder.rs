//! Header block encoding.

use super::table::{entry_size, Table, STATIC};
use super::{huffman_encode, huffman_len, integer, DEFAULT_TABLE_SIZE};

/// Names whose values must not enter a table that other requests share.
const SENSITIVE: [&[u8]; 5] = [
    b"authorization",
    b"cookie",
    b"set-cookie",
    b"proxy-authorization",
    b"x-api-key",
];

/// The encoding side of one connection direction. Names must already be lowercase.
#[derive(Debug, Clone)]
pub struct Encoder {
    table: Table,
    /// The lowest size asked for since the last block, when an update is owed.
    owed: Option<usize>,
}

impl Default for Encoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Where a field or its name already is.
enum Found {
    Whole(usize),
    Name(usize),
    Nothing,
}

fn write_string(text: &[u8], out: &mut Vec<u8>) {
    let coded = huffman_len(text);
    if coded < text.len() {
        integer::encode(coded, 0x7f, 0x80, out);
        huffman_encode(text, out);
    } else {
        integer::encode(text.len(), 0x7f, 0, out);
        out.extend_from_slice(text);
    }
}

impl Encoder {
    /// An encoder with the default table of 4096.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            table: Table::new(DEFAULT_TABLE_SIZE),
            owed: None,
        }
    }

    /// The size of the dynamic table.
    #[must_use]
    pub const fn dynamic_table_size(&self) -> usize {
        self.table.size()
    }

    /// Takes the peer's `SETTINGS_HEADER_TABLE_SIZE`; the table never grows past 4096 whatever it allows.
    pub fn set_max_table_size(&mut self, size: usize) {
        let size = size.min(DEFAULT_TABLE_SIZE);
        if size == self.table.max() && self.owed.is_none() {
            return;
        }
        self.owed = Some(self.owed.map_or(size, |lowest| lowest.min(size)));
        self.table.set_max(size);
    }

    /// Writes what must precede the first field of a block.
    pub fn start_block(&mut self, out: &mut Vec<u8>) {
        let Some(lowest) = self.owed.take() else {
            return;
        };
        if lowest < self.table.max() {
            integer::encode(lowest, 0x1f, 0x20, out);
        }
        integer::encode(self.table.max(), 0x1f, 0x20, out);
    }

    fn find(&self, name: &[u8], value: &[u8]) -> Found {
        let fixed = STATIC
            .iter()
            .map(|(name, value)| (name.as_bytes(), value.as_bytes()));
        let mut named = None;
        for (at, (known, held)) in fixed.chain(self.table.entries()).enumerate() {
            if known == name {
                if held == value {
                    return Found::Whole(at.saturating_add(1));
                }
                named = named.or(Some(at.saturating_add(1)));
            }
        }
        named.map_or(Found::Nothing, Found::Name)
    }

    /// Appends one field to a block.
    pub fn field(&mut self, name: &[u8], value: &[u8], out: &mut Vec<u8>) {
        let sensitive = SENSITIVE.contains(&name);
        let found = self.find(name, value);
        if let (Found::Whole(at), false) = (&found, sensitive) {
            integer::encode(*at, 0x7f, 0x80, out);
            return;
        }
        let at = match found {
            Found::Whole(at) | Found::Name(at) => at,
            Found::Nothing => 0,
        };
        // a large entry would push out everything that repeats
        let index = !sensitive && entry_size(name.len(), value.len()) <= self.table.max() / 2;
        if sensitive {
            integer::encode(at, 0x0f, 0x10, out);
        } else if index {
            integer::encode(at, 0x3f, 0x40, out);
        } else {
            integer::encode(at, 0x0f, 0, out);
        }
        if at == 0 {
            write_string(name, out);
        }
        write_string(value, out);
        if index {
            self.table.insert(name.to_vec(), value.to_vec());
        }
    }
}
