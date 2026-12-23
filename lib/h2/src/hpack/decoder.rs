//! Header block decoding, RFC 7541 sections 3 and 6.

use std::borrow::Cow;

use super::table::{entry_size, Table};
use super::{huffman_decode, integer, HpackError};

/// A list this many times over its limit is not decoded to the end.
const ABUSE_MULTIPLIER: usize = 4;

/// One decoded header field.
#[derive(Clone, PartialEq, Eq)]
pub struct Field {
    /// The name, pseudo-header colon included.
    pub name: Vec<u8>,
    /// The value.
    pub value: Vec<u8>,
}

impl std::fmt::Debug for Field {
    /// The name only: a value may be a credential.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Field")
            .field(&String::from_utf8_lossy(&self.name))
            .finish()
    }
}

/// The fields of one header block.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Block {
    /// The fields up to the list limit, in order.
    pub fields: Vec<Field>,
    /// The list reached its limit and later fields were dropped.
    pub over_size: bool,
}

/// The decoding side of one connection direction.
#[derive(Debug, Clone)]
pub struct Decoder {
    table: Table,
    allowed_table: usize,
    max_list: usize,
}

/// The list as it is built: fields are copied only while it is under its limit, so references to a large table entry
/// cannot make it allocate.
#[derive(Default)]
struct List {
    block: Block,
    size: usize,
    fields_seen: bool,
}

impl List {
    fn push(&mut self, name: &[u8], value: &[u8], max: usize) -> Result<(), HpackError> {
        self.fields_seen = true;
        self.size = self
            .size
            .saturating_add(entry_size(name.len(), value.len()));
        if self.size > max.saturating_mul(ABUSE_MULTIPLIER) {
            return Err(HpackError::ListTooLarge);
        }
        if self.size >= max {
            self.block.over_size = true;
        }
        if !self.block.over_size {
            self.block.fields.push(Field {
                name: name.to_vec(),
                value: value.to_vec(),
            });
        }
        Ok(())
    }
}

fn string<'a>(input: &mut &'a [u8]) -> Result<Cow<'a, [u8]>, HpackError> {
    let coded = input.first().is_some_and(|octet| octet & 0x80 != 0);
    let length = integer::decode(input, 0x7f)?;
    let (text, rest) = input
        .split_at_checked(length)
        .ok_or(HpackError::Truncated)?;
    *input = rest;
    if coded {
        huffman_decode(text).map(Cow::Owned)
    } else {
        Ok(Cow::Borrowed(text))
    }
}

impl Decoder {
    /// A decoder whose table may grow to `table_size` and whose lists stay under `max_list` (the sum of name, value
    /// and 32 over the fields).
    #[must_use]
    pub const fn new(table_size: usize, max_list: usize) -> Self {
        Self {
            table: Table::new(table_size),
            allowed_table: table_size,
            max_list,
        }
    }

    /// The size of the dynamic table.
    #[must_use]
    pub const fn dynamic_table_size(&self) -> usize {
        self.table.size()
    }

    /// The dynamic table, newest first.
    pub fn table_entries(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.table.entries()
    }

    /// Decodes one whole header block.
    ///
    /// # Errors
    /// Any [`HpackError`]; the table is then out of step and the decoder must not be used again.
    pub fn decode(&mut self, mut input: &[u8]) -> Result<Block, HpackError> {
        let mut list = List::default();
        while let Some(&first) = input.first() {
            if first & 0x80 != 0 {
                let index = integer::decode(&mut input, 0x7f)?;
                let (name, value) = self.table.get(index).ok_or(HpackError::Index)?;
                list.push(name, value, self.max_list)?;
            } else if first & 0x40 != 0 {
                self.literal(&mut input, 0x3f, true, &mut list)?;
            } else if first & 0x20 != 0 {
                let size = integer::decode(&mut input, 0x1f)?;
                if list.fields_seen || size > self.allowed_table {
                    return Err(HpackError::TableSize);
                }
                self.table.set_max(size);
            } else {
                // without indexing and never indexed decode alike
                self.literal(&mut input, 0x0f, false, &mut list)?;
            }
        }
        Ok(list.block)
    }

    fn literal(
        &mut self,
        input: &mut &[u8],
        mask: u8,
        index: bool,
        list: &mut List,
    ) -> Result<(), HpackError> {
        let at = integer::decode(input, mask)?;
        let name = if at == 0 {
            string(input)?
        } else {
            let (name, _) = self.table.get(at).ok_or(HpackError::Index)?;
            Cow::Owned(name.to_vec())
        };
        let value = string(input)?;
        list.push(&name, &value, self.max_list)?;
        if index {
            self.table.insert(name.into_owned(), value.into_owned());
        }
        Ok(())
    }
}
