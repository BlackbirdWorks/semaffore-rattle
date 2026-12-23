//! Hex text: lower case on the way out, either case on the way in.

use std::fmt;

/// Why text is not hex. No variant quotes the input, which may be a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The text does not hold a whole number of bytes.
    OddLength,
    /// The byte at `index` of the text is not a hex digit.
    InvalidByte {
        /// Offset in bytes from the start of the text.
        index: usize,
    },
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OddLength => f.write_str("hex text has an odd length"),
            Self::InvalidByte { index } => write!(f, "byte {index} is not a hex digit"),
        }
    }
}

impl std::error::Error for DecodeError {}

fn digit(nibble: u8) -> char {
    char::from(match nibble {
        0..=9 => b'0'.wrapping_add(nibble),
        _ => b'a'.wrapping_add(nibble.wrapping_sub(10)),
    })
}

/// The lower-case hex text of `bytes`.
#[must_use]
pub fn encode(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        text.push(digit(byte >> 4));
        text.push(digit(byte & 0x0f));
    }
    text
}

fn value(byte: u8, index: usize) -> Result<u8, DecodeError> {
    match byte {
        b'0'..=b'9' => Ok(byte.wrapping_sub(b'0')),
        b'a'..=b'f' => Ok(byte.wrapping_sub(b'a').wrapping_add(10)),
        b'A'..=b'F' => Ok(byte.wrapping_sub(b'A').wrapping_add(10)),
        _ => Err(DecodeError::InvalidByte { index }),
    }
}

/// The bytes that `text` spells.
///
/// # Errors
/// [`DecodeError::OddLength`] for an odd number of bytes of text, else [`DecodeError::InvalidByte`] at the first byte
/// that is no hex digit.
pub fn decode(text: &str) -> Result<Vec<u8>, DecodeError> {
    let digits = text.as_bytes();
    if digits.len() & 1 != 0 {
        return Err(DecodeError::OddLength);
    }
    let mut bytes = Vec::with_capacity(digits.len() >> 1);
    let mut high = 0;
    for (index, &byte) in digits.iter().enumerate() {
        let nibble = value(byte, index)?;
        if index & 1 == 0 {
            high = nibble << 4;
        } else {
            bytes.push(high | nibble);
        }
    }
    Ok(bytes)
}
