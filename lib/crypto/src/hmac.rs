//! HMAC-SHA256 (RFC 2104), the MAC of AWS Signature Version 4.

use crate::block::BLOCK;
use crate::sha256::{sha256, Sha256};

/// An HMAC-SHA256 in progress. It holds key material, so it has no `Debug`.
#[derive(Clone)]
pub struct HmacSha256 {
    inner: Sha256,
    outer: Sha256,
}

impl HmacSha256 {
    /// A MAC under `key`, of any length, with nothing appended yet.
    #[must_use]
    pub fn new(key: &[u8]) -> Self {
        let mut block = [0_u8; BLOCK];
        if key.len() > BLOCK {
            copy(&mut block, &sha256(key));
        } else {
            copy(&mut block, key);
        }
        Self {
            inner: keyed(&block, 0x36),
            outer: keyed(&block, 0x5c),
        }
    }

    /// Appends `data` to the message.
    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    /// The MAC of everything appended.
    #[must_use]
    pub fn finish(self) -> [u8; 32] {
        let mut outer = self.outer;
        outer.update(&self.inner.finish());
        outer.finish()
    }
}

/// The HMAC-SHA256 of `data` under `key`.
#[must_use]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(data);
    mac.finish()
}

/// Copies `from` over the start of `block`.
fn copy(block: &mut [u8; BLOCK], from: &[u8]) {
    for (slot, byte) in block.iter_mut().zip(from) {
        *slot = *byte;
    }
}

/// A hash that has taken in the key block, each byte xored with `pad`.
fn keyed(block: &[u8; BLOCK], pad: u8) -> Sha256 {
    let mut padded = *block;
    for byte in &mut padded {
        *byte ^= pad;
    }
    let mut hash = Sha256::new();
    hash.update(&padded);
    hash
}
