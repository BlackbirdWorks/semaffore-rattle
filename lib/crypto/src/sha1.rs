//! SHA-1 (FIPS 180-4). Broken for signatures; here for the change detection that semaphore defines with it.

use crate::block::{words, Blocks, BLOCK};

const INITIAL: [u32; 5] = [
    0x6745_2301,
    0xefcd_ab89,
    0x98ba_dcfe,
    0x1032_5476,
    0xc3d2_e1f0,
];

/// A SHA-1 hash in progress.
#[derive(Clone)]
pub struct Sha1 {
    state: [u32; 5],
    blocks: Blocks,
}

impl Default for Sha1 {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha1 {
    /// A hash of nothing yet.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: INITIAL,
            blocks: Blocks::new(),
        }
    }

    /// Appends `data` to the message.
    pub fn update(&mut self, data: &[u8]) {
        let state = &mut self.state;
        self.blocks.update(data, |block| compress(state, block));
    }

    /// The digest of everything appended.
    #[must_use]
    pub fn finish(self) -> [u8; 20] {
        let mut state = self.state;
        self.blocks.finish(|block| compress(&mut state, block));
        let mut digest = [0; 20];
        for (slot, byte) in digest
            .iter_mut()
            .zip(state.iter().flat_map(|word| word.to_be_bytes()))
        {
            *slot = byte;
        }
        digest
    }
}

/// The SHA-1 digest of `data`.
#[must_use]
pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut hash = Sha1::new();
    hash.update(data);
    hash.finish()
}

fn compress(state: &mut [u32; 5], block: &[u8; BLOCK]) {
    // the schedule as a window of the last 16 words, so no index can be out of range
    let mut window = words(block);
    let [mut a, mut b, mut c, mut d, mut e] = *state;
    for round in 0..80_u32 {
        let [w0, w1, w2, w3, w4, w5, w6, w7, w8, w9, w10, w11, w12, w13, w14, w15] = window;
        let next = (w13 ^ w8 ^ w2 ^ w0).rotate_left(1);
        window = [
            w1, w2, w3, w4, w5, w6, w7, w8, w9, w10, w11, w12, w13, w14, w15, next,
        ];
        let (f, k) = match round {
            0..=19 => ((b & c) | (!b & d), 0x5a82_7999),
            20..=39 => (b ^ c ^ d, 0x6ed9_eba1),
            40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc),
            _ => (b ^ c ^ d, 0xca62_c1d6_u32),
        };
        let mixed = a
            .rotate_left(5)
            .wrapping_add(f)
            .wrapping_add(e)
            .wrapping_add(k)
            .wrapping_add(w0);
        (a, b, c, d, e) = (mixed, a, b.rotate_left(30), c, d);
    }
    for (total, part) in state.iter_mut().zip([a, b, c, d, e]) {
        *total = total.wrapping_add(part);
    }
}
