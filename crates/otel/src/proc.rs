//! What `/proc/self` tells of the process, parsed with checks: a line that is not as expected gives nothing.

use std::path::Path;

/// The clock ticks of a second when the auxiliary vector does not say: what x86-64 Linux has.
const USUAL_TICKS: u64 = 100;
/// The auxiliary vector entry of the clock ticks of a second (`AT_CLKTCK`).
const CLOCK_TICKS: u64 = 17;

/// Memory and threads of `status`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    /// `VmRSS` in bytes.
    pub resident: Option<i64>,
    /// `VmSize` in bytes.
    pub virtual_size: Option<i64>,
    /// `Threads`.
    pub threads: Option<i64>,
}

/// Read `proc/self/status` under `root`.
#[must_use]
pub fn status(root: &Path) -> Status {
    let text = std::fs::read_to_string(root.join("proc/self/status")).unwrap_or_default();
    let number = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            .and_then(|rest| rest.split_whitespace().next()?.parse::<u64>().ok())
    };
    let bytes = |name: &str| {
        number(name).map(|kib| i64::try_from(kib.saturating_mul(1024)).unwrap_or(i64::MAX))
    };
    Status {
        resident: bytes("VmRSS"),
        virtual_size: bytes("VmSize"),
        threads: number("Threads").map(|n| i64::try_from(n).unwrap_or(i64::MAX)),
    }
}

/// Clock ticks as a float: the counters of `/proc` are 64 bit, so they go in two halves without `as` casts.
#[must_use]
pub fn ticks_to_f64(count: u64) -> f64 {
    let high = u32::try_from(count >> 32).unwrap_or(u32::MAX);
    let low = u32::try_from(count & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    f64::from(high) * 4_294_967_296.0 + f64::from(low)
}

fn ticks_per_second(root: &Path) -> u64 {
    let auxv = std::fs::read(root.join("proc/self/auxv")).unwrap_or_default();
    let word = |bytes: &[u8]| bytes.try_into().map(u64::from_ne_bytes).ok();
    auxv.as_chunks::<16>()
        .0
        .iter()
        .find_map(|entry| {
            let (key, value) = entry.split_at_checked(8)?;
            (word(key)? == CLOCK_TICKS).then(|| word(value))?
        })
        .unwrap_or(USUAL_TICKS)
}

/// User and system CPU time of the process in seconds, from `proc/self/stat` under `root`.
#[must_use]
pub fn cpu_seconds(root: &Path) -> Option<(f64, f64)> {
    let text = std::fs::read_to_string(root.join("proc/self/stat")).ok()?;
    // the name of the program is in parentheses and may hold anything, so the fields are counted after the last one
    let (_, rest) = text.rsplit_once(')')?;
    let mut fields = rest.split_whitespace().skip(11);
    let user: u64 = fields.next()?.parse().ok()?;
    let system: u64 = fields.next()?.parse().ok()?;
    let ticks = ticks_per_second(root);
    if ticks == 0 {
        return None;
    }
    let ticks = ticks_to_f64(ticks);
    Some((ticks_to_f64(user) / ticks, ticks_to_f64(system) / ticks))
}
