//! The 64-byte block buffering and length padding that SHA-1 and SHA-256 share (FIPS 180-4, 5.1.1).

/// Bytes of one block of SHA-1 and SHA-256.
pub const BLOCK: usize = 64;

/// Offset of the 8-byte message length in the last block.
const LENGTH_AT: usize = 56;

#[derive(Clone)]
pub struct Blocks {
    buffer: [u8; BLOCK],
    filled: usize,
    length: u64,
}

impl Blocks {
    pub const fn new() -> Self {
        Self {
            buffer: [0; BLOCK],
            filled: 0,
            length: 0,
        }
    }

    /// Takes in `data`, handing every block that fills up to `compress`.
    pub fn update(&mut self, data: &[u8], mut compress: impl FnMut(&[u8; BLOCK])) {
        self.length = self
            .length
            .wrapping_add(u64::try_from(data.len()).unwrap_or(u64::MAX));
        let mut rest = data;
        while !rest.is_empty() {
            let mut taken = 0_usize;
            for (slot, byte) in self.buffer.iter_mut().skip(self.filled).zip(rest) {
                *slot = *byte;
                taken = taken.saturating_add(1);
            }
            self.filled = self.filled.saturating_add(taken);
            rest = rest.get(taken..).unwrap_or_default();
            if self.filled >= BLOCK {
                compress(&self.buffer);
                self.filled = 0;
            }
        }
    }

    /// Pads the message and hands the last one or two blocks to `compress`.
    pub fn finish(mut self, mut compress: impl FnMut(&[u8; BLOCK])) {
        let bits = self.length.wrapping_mul(8);
        self.update(&[0x80], &mut compress);
        while self.filled != LENGTH_AT {
            self.update(&[0], &mut compress);
        }
        self.update(&bits.to_be_bytes(), &mut compress);
    }
}

/// The big-endian 32-bit words of a block.
pub fn words(block: &[u8; BLOCK]) -> [u32; 16] {
    let mut words = [0_u32; 16];
    for (index, &byte) in block.iter().enumerate() {
        if let Some(word) = words.get_mut(index >> 2) {
            *word = (*word << 8) | u32::from(byte);
        }
    }
    words
}
