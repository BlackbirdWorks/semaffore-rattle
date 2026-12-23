//! Base64 (RFC 4648), as strict as the engines semaffore uses: the padding is exactly what the form asks for, the
//! unused bits of the last symbol are zero, and nothing outside the alphabet is skipped.

use std::fmt;

/// An alphabet and whether the text is padded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    /// `+` and `/`, padded with `=`.
    Standard,
    /// `+` and `/`, never padded.
    StandardNoPad,
    /// `-` and `_`, padded with `=`.
    UrlSafe,
    /// `-` and `_`, never padded.
    UrlSafeNoPad,
}

/// Why text is refused. No variant quotes the input, which may be a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The byte at `index` of the text is not in the alphabet.
    InvalidByte {
        /// Offset in bytes from the start of the text.
        index: usize,
    },
    /// The last group holds one symbol, which spells no byte.
    InvalidLength,
    /// Padding is missing, is too long, or is there in a form that has none.
    InvalidPadding,
    /// The symbol at `index` has bits set that no byte takes.
    InvalidLastSymbol {
        /// Offset in bytes from the start of the text.
        index: usize,
    },
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidByte { index } => write!(f, "byte {index} is not in the base64 alphabet"),
            Self::InvalidLength => f.write_str("base64 text ends in a single symbol"),
            Self::InvalidPadding => f.write_str("base64 padding is wrong"),
            Self::InvalidLastSymbol { index } => {
                write!(f, "byte {index} is not a last base64 symbol")
            }
        }
    }
}

impl std::error::Error for DecodeError {}

const PAD: u8 = b'=';

impl Encoding {
    const fn padded(self) -> bool {
        match self {
            Self::Standard | Self::UrlSafe => true,
            Self::StandardNoPad | Self::UrlSafeNoPad => false,
        }
    }

    /// The symbols of the values 62 and 63.
    const fn last_two(self) -> (u8, u8) {
        match self {
            Self::Standard | Self::StandardNoPad => (b'+', b'/'),
            Self::UrlSafe | Self::UrlSafeNoPad => (b'-', b'_'),
        }
    }

    /// The symbol of the low 6 bits of `bits`.
    fn symbol(self, bits: u32) -> char {
        let [.., value] = (bits & 0x3f).to_be_bytes();
        let (plus, slash) = self.last_two();
        char::from(match value {
            0..=25 => b'A'.wrapping_add(value),
            26..=51 => b'a'.wrapping_add(value.wrapping_sub(26)),
            52..=61 => b'0'.wrapping_add(value.wrapping_sub(52)),
            62 => plus,
            _ => slash,
        })
    }

    /// The 6 bits that a symbol stands for.
    fn value(self, symbol: u8) -> Option<u8> {
        let (plus, slash) = self.last_two();
        match symbol {
            b'A'..=b'Z' => Some(symbol.wrapping_sub(b'A')),
            b'a'..=b'z' => Some(symbol.wrapping_sub(b'a').wrapping_add(26)),
            b'0'..=b'9' => Some(symbol.wrapping_sub(b'0').wrapping_add(52)),
            _ if symbol == plus => Some(62),
            _ if symbol == slash => Some(63),
            _ => None,
        }
    }

    /// The text of `data`.
    #[must_use]
    pub fn encode(self, data: &[u8]) -> String {
        let mut text = String::with_capacity((data.len() / 3).saturating_add(1).saturating_mul(4));
        for chunk in data.chunks(3) {
            let mut group = [0_u8; 4];
            for (slot, byte) in group.iter_mut().skip(1).zip(chunk) {
                *slot = *byte;
            }
            let bits = u32::from_be_bytes(group);
            // n bytes take n + 1 symbols
            for (position, shift) in [18_u32, 12, 6, 0].into_iter().enumerate() {
                if position <= chunk.len() {
                    text.push(self.symbol(bits >> shift));
                } else if self.padded() {
                    text.push(char::from(PAD));
                }
            }
        }
        text
    }

    /// The bytes that `text` spells.
    ///
    /// # Errors
    /// The first that applies of: [`DecodeError::InvalidByte`] (padding before the end included),
    /// [`DecodeError::InvalidLength`], [`DecodeError::InvalidPadding`], [`DecodeError::InvalidLastSymbol`].
    pub fn decode(self, text: &str) -> Result<Vec<u8>, DecodeError> {
        let all = text.as_bytes();
        let pads = all.iter().rev().take_while(|&&byte| byte == PAD).count();
        let body = all
            .get(..all.len().saturating_sub(pads))
            .unwrap_or_default();

        let mut bytes = Vec::with_capacity((body.len() / 4).saturating_add(1).saturating_mul(3));
        // the low `held` bits of `bits` are not yet part of a byte
        let mut bits = 0_u32;
        let mut held = 0_u32;
        for (index, &symbol) in body.iter().enumerate() {
            let value = self
                .value(symbol)
                .ok_or(DecodeError::InvalidByte { index })?;
            bits = (bits << 6) | u32::from(value);
            held = held.saturating_add(6);
            if held >= 8 {
                held = held.saturating_sub(8);
                let [.., byte] = (bits >> held).to_be_bytes();
                bytes.push(byte);
            }
        }

        // a lone symbol in the last group leaves 6 bits
        if held == 6 {
            return Err(DecodeError::InvalidLength);
        }
        let padding_fits = if self.padded() {
            pads <= 2 && all.len() & 3 == 0
        } else {
            pads == 0
        };
        if !padding_fits {
            return Err(DecodeError::InvalidPadding);
        }
        if bits & (1_u32 << held).wrapping_sub(1) != 0 {
            return Err(DecodeError::InvalidLastSymbol {
                index: body.len().saturating_sub(1),
            });
        }
        Ok(bytes)
    }
}
