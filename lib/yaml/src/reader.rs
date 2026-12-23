//! Decoding of the input into characters, in the chunks libyaml decodes it in: a fault of the encoding is reported as
//! soon as its chunk is read, ahead of the tokens of that chunk.

use std::collections::VecDeque;

/// The size of the raw buffer of libyaml.
const RAW_SIZE: usize = 16_384;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Utf8,
    Utf16Le,
    Utf16Be,
}

/// One decoded character, or the wait for more bytes.
enum Decoded {
    Char(char, usize),
    Incomplete,
}

#[derive(Debug)]
pub(crate) struct Reader<'input> {
    input: &'input [u8],
    /// The first byte not yet decoded.
    decoded: usize,
    /// The first byte not yet in the raw buffer.
    filled: usize,
    eof: bool,
    encoding: Option<Encoding>,
    unread: VecDeque<char>,
}

impl<'input> Reader<'input> {
    pub(crate) fn new(input: &'input [u8]) -> Self {
        Self {
            input,
            decoded: 0,
            filled: 0,
            eof: false,
            encoding: None,
            unread: VecDeque::new(),
        }
    }

    /// The character `ahead` of the position; NUL past the end of the input.
    pub(crate) fn peek(&self, ahead: usize) -> char {
        self.unread.get(ahead).copied().unwrap_or('\0')
    }

    pub(crate) fn skip(&mut self) {
        self.unread.pop_front();
    }

    fn fill(&mut self) {
        if self.eof {
            return;
        }
        let end = self.input.len().min(self.decoded.saturating_add(RAW_SIZE));
        if end <= self.filled {
            self.eof = true;
        } else {
            self.filled = end;
        }
    }

    fn raw(&self) -> &'input [u8] {
        self.input.get(self.decoded..self.filled).unwrap_or(&[])
    }

    fn determine_encoding(&mut self) -> Encoding {
        while !self.eof && self.raw().len() < 3 {
            self.fill();
        }
        let (encoding, bom) = match self.raw() {
            [0xFF, 0xFE, ..] => (Encoding::Utf16Le, 2),
            [0xFE, 0xFF, ..] => (Encoding::Utf16Be, 2),
            [0xEF, 0xBB, 0xBF, ..] => (Encoding::Utf8, 3),
            _ => (Encoding::Utf8, 0),
        };
        self.decoded = self.decoded.saturating_add(bom);
        self.encoding = Some(encoding);
        encoding
    }

    /// Make `length` characters available, or all that are left and a NUL.
    pub(crate) fn update(&mut self, length: usize) -> Result<(), &'static str> {
        if self.eof && self.raw().is_empty() {
            return Ok(());
        }
        if self.unread.len() >= length {
            return Ok(());
        }
        let encoding = match self.encoding {
            Some(encoding) => encoding,
            None => self.determine_encoding(),
        };
        let mut first = true;
        while self.unread.len() < length {
            if !first || self.raw().is_empty() {
                self.fill();
            }
            first = false;
            while !self.raw().is_empty() {
                let decoded = match encoding {
                    Encoding::Utf8 => utf8(self.raw(), self.eof)?,
                    Encoding::Utf16Le => utf16(self.raw(), self.eof, u16::from_le_bytes)?,
                    Encoding::Utf16Be => utf16(self.raw(), self.eof, u16::from_be_bytes)?,
                };
                let Decoded::Char(value, width) = decoded else {
                    break;
                };
                if !allowed(value) {
                    return Err("control characters are not allowed");
                }
                self.decoded = self.decoded.saturating_add(width);
                self.unread.push_back(value);
            }
            if self.eof {
                self.unread.push_back('\0');
                return Ok(());
            }
        }
        Ok(())
    }
}

fn allowed(value: char) -> bool {
    matches!(value,
        '\t' | '\n' | '\r' | ' '..='~' | '\u{85}' | '\u{A0}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}'
        | '\u{10000}'..='\u{10FFFF}')
}

fn utf8(raw: &[u8], eof: bool) -> Result<Decoded, &'static str> {
    let Some(&lead) = raw.first() else {
        return Ok(Decoded::Incomplete);
    };
    let (width, bits, least) = if lead & 0x80 == 0 {
        (1, lead, 0)
    } else if lead & 0xE0 == 0xC0 {
        (2, lead & 0x1F, 0x80)
    } else if lead & 0xF0 == 0xE0 {
        (3, lead & 0x0F, 0x800)
    } else if lead & 0xF8 == 0xF0 {
        (4, lead & 0x07, 0x1_0000)
    } else {
        return Err("invalid leading UTF-8 octet");
    };
    let Some(sequence) = raw.get(1..width) else {
        return if eof {
            Err("incomplete UTF-8 octet sequence")
        } else {
            Ok(Decoded::Incomplete)
        };
    };
    let mut value = u32::from(bits);
    for &octet in sequence {
        if octet & 0xC0 != 0x80 {
            return Err("invalid trailing UTF-8 octet");
        }
        value = (value << 6) | u32::from(octet & 0x3F);
    }
    if value < least {
        return Err("invalid length of a UTF-8 sequence");
    }
    match char::from_u32(value) {
        Some(value) => Ok(Decoded::Char(value, width)),
        None => Err("invalid Unicode character"),
    }
}

fn utf16(raw: &[u8], eof: bool, unit: fn([u8; 2]) -> u16) -> Result<Decoded, &'static str> {
    let short = |problem| {
        if eof {
            Err(problem)
        } else {
            Ok(Decoded::Incomplete)
        }
    };
    let &[a, b, ..] = raw else {
        return short("incomplete UTF-16 character");
    };
    let high = u32::from(unit([a, b]));
    if high & 0xFC00 == 0xDC00 {
        return Err("unexpected low surrogate area");
    }
    let (value, width) = if high & 0xFC00 == 0xD800 {
        let Some(&[c, d]) = raw.get(2..4) else {
            return short("incomplete UTF-16 surrogate pair");
        };
        let low = u32::from(unit([c, d]));
        if low & 0xFC00 != 0xDC00 {
            return Err("expected low surrogate area");
        }
        let value = 0x1_0000_u32.saturating_add((high & 0x3FF) << 10);
        (value.saturating_add(low & 0x3FF), 4)
    } else {
        (high, 2)
    };
    match char::from_u32(value) {
        Some(value) => Ok(Decoded::Char(value, width)),
        None => Err("invalid Unicode character"),
    }
}
