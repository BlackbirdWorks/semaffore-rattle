//! Comparison of secrets that does not stop at the first difference (semaphore `keyindex.equal`).

/// Whether `left` and `right` hold the same bytes. The time depends on the lengths only, and unequal lengths answer at
/// once, so the length of a secret is not hidden.
#[must_use]
pub fn eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let difference = left
        .iter()
        .zip(right)
        .fold(0_u8, |seen, (x, y)| seen | (x ^ y));
    // keeps the optimiser from turning the fold back into an early exit
    std::hint::black_box(difference) == 0
}
