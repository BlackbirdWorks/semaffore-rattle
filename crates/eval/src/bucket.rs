//! The bucketing hash and the percentage arithmetic (port of `evalcore/hash.go` and `flagdef/percentage_plan.go`).

use std::collections::BTreeMap;

/// Buckets per percent point: percentages are scaled by 1000.
pub const MULTIPLIER: f64 = 1000.0;

/// FNV-1a (32 bit) over the flag key then the bucketing key, modulo `modulus` (0 gives 0).
///
/// # Examples
///
/// ```
/// use sr_eval::bucket::hash;
///
/// assert!(hash("flag-a", "user-1", 100) < 100);
/// assert_eq!(hash("flag-a", "user-1", 0), 0);
/// ```
#[must_use]
pub fn hash(flag_key: &str, bucketing_key: &str, modulus: u32) -> u32 {
    sr_crypto::fnv::bucket(flag_key, bucketing_key, modulus)
}

/// A float cut to `u32` the way Go does for in-range values; negative and non-finite give 0 and large saturate.
#[must_use]
pub const fn trunc_u32(value: f64) -> u32 {
    value as u32
}

/// The variation of a percentage rollout: `None` when no variation has a share.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
/// use sr_eval::bucket::percentage_variation;
///
/// let shares = BTreeMap::from([("off".to_owned(), 0.0), ("on".to_owned(), 100.0)]);
/// assert_eq!(percentage_variation(&shares, "flag-a", "user-1"), Some("on"));
/// assert_eq!(percentage_variation(&BTreeMap::new(), "flag-a", "user-1"), None);
/// ```
#[must_use]
pub fn percentage_variation<'a>(
    percentages: &'a BTreeMap<String, f64>,
    flag_key: &str,
    bucketing_key: &str,
) -> Option<&'a str> {
    // names walked last to first, as semaphore does
    let mut sum = 0.0_f64;
    for pct in percentages.values().rev() {
        sum += pct;
    }
    let modulus = trunc_u32(sum * MULTIPLIER);
    let hash = hash(flag_key, bucketing_key, modulus);
    let mut start = 0.0_f64;
    let mut last = None;
    let mut found = None;
    for (name, pct) in percentages.iter().rev() {
        let end = start + pct * MULTIPLIER;
        if found.is_none() && trunc_u32(start) <= hash && trunc_u32(end) > hash {
            found = Some(name.as_str());
        }
        if *pct > 0.0 {
            last = Some(name.as_str());
        }
        start = end;
    }
    found.or(last)
}
