//! FNV-1a (32 bit), the hash that places a bucketing key in a percentage rollout (semaphore `evalcore/hash.go`). Not a
//! cryptographic hash.

const OFFSET: u32 = 2_166_136_261;
const PRIME: u32 = 16_777_619;

/// An FNV-1a hash in progress.
#[derive(Debug, Clone, Copy)]
pub struct Fnv1a32 {
    value: u32,
}

impl Default for Fnv1a32 {
    fn default() -> Self {
        Self::new()
    }
}

impl Fnv1a32 {
    /// A hash of nothing yet.
    #[must_use]
    pub const fn new() -> Self {
        Self { value: OFFSET }
    }

    /// Appends `data`.
    pub fn update(&mut self, data: &[u8]) {
        for &byte in data {
            self.value = (self.value ^ u32::from(byte)).wrapping_mul(PRIME);
        }
    }

    /// The hash of everything appended.
    #[must_use]
    pub const fn finish(self) -> u32 {
        self.value
    }
}

/// The FNV-1a hash of `data`.
#[must_use]
pub fn fnv1a32(data: &[u8]) -> u32 {
    let mut hash = Fnv1a32::new();
    hash.update(data);
    hash.finish()
}

/// The hash of the flag key then the bucketing key, modulo `modulus`; a modulus of 0 gives 0.
#[must_use]
pub fn bucket(flag_key: &str, bucketing_key: &str, modulus: u32) -> u32 {
    let mut hash = Fnv1a32::new();
    hash.update(flag_key.as_bytes());
    hash.update(bucketing_key.as_bytes());
    hash.finish().checked_rem(modulus).unwrap_or(0)
}
