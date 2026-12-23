//! Go duration strings, ported from semaffore's `scalar.rs` and `bootstrap.rs`.

use std::fmt;
use std::time::Duration;

const NANOS_PER_SECOND: u128 = 1_000_000_000;

/// A name is tried in this order, so `ms` is not read as `m`.
const UNITS: [(&str, u128); 8] = [
    ("ns", 1),
    ("us", 1_000),
    ("\u{b5}s", 1_000),
    ("\u{3bc}s", 1_000),
    ("ms", 1_000_000),
    ("s", NANOS_PER_SECOND),
    ("m", 60_000_000_000),
    ("h", 3_600_000_000_000),
];

/// The text is not a duration, or not one that the key takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurationError;

impl fmt::Display for DurationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("expected a positive duration such as \"30s\"")
    }
}

impl std::error::Error for DurationError {}

/// The leading ASCII digits and the rest.
fn digits(text: &str) -> (&str, &str) {
    let rest = text.trim_start_matches(|c: char| c.is_ascii_digit());
    let lead = text.len().saturating_sub(rest.len());
    (text.get(..lead).unwrap_or_default(), rest)
}

/// One `<number><unit>` term: its nanoseconds and the text after it.
fn term(text: &str) -> Option<(u128, &str)> {
    let (whole, after) = digits(text);
    let (fraction, after) = after.strip_prefix('.').map_or(("", after), digits);
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let (unit, rest) = UNITS
        .iter()
        .find_map(|&(name, unit)| after.strip_prefix(name).map(|rest| (unit, rest)))?;
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<u128>().ok()?
    };
    let mut scale: u128 = 1;
    let mut part: u128 = 0;
    for digit in fraction.bytes().take(18) {
        part = part
            .checked_mul(10)?
            .checked_add(u128::from(digit.checked_sub(b'0')?))?;
        scale = scale.checked_mul(10)?;
    }
    let nanos = whole
        .checked_mul(unit)?
        .checked_add(part.checked_mul(unit)?.checked_div(scale)?)?;
    Some((nanos, rest))
}

fn nanos_of(text: &str) -> Option<u64> {
    let mut rest = text.strip_prefix('+').unwrap_or(text);
    if rest == "0" {
        return Some(0);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total: u128 = 0;
    while !rest.is_empty() {
        let (nanos, after) = term(rest)?;
        total = total.checked_add(nanos)?;
        rest = after;
    }
    u64::try_from(total).ok()
}

/// A Go duration string (`1m30s`, `.5s`, `+2h`, `0`) that is not negative and at most `u64::MAX` nanoseconds.
///
/// # Errors
/// [`DurationError`].
pub fn parse_duration(text: &str) -> Result<Duration, DurationError> {
    nanos_of(text)
        .map(Duration::from_nanos)
        .ok_or(DurationError)
}

/// As [`parse_duration`], and zero is refused.
///
/// # Errors
/// [`DurationError`].
pub fn parse_positive_duration(text: &str) -> Result<Duration, DurationError> {
    match parse_duration(text) {
        Ok(span) if !span.is_zero() => Ok(span),
        _ => Err(DurationError),
    }
}

/// `nanos / unit` with its fraction and no trailing zeros; `unit` is a power of ten.
fn decimal(nanos: u128, unit: u128) -> String {
    let whole = nanos.checked_div(unit).unwrap_or(0);
    let rest = nanos.checked_rem(unit).unwrap_or(0);
    if rest == 0 {
        return whole.to_string();
    }
    // the digits of `unit + rest` after its leading 1 are `rest` with its leading zeros
    let padded = unit.saturating_add(rest).to_string();
    let fraction = padded.get(1..).unwrap_or_default().trim_end_matches('0');
    format!("{whole}.{fraction}")
}

/// A duration as semaphore words it: whole seconds as `60s`, any other in Go's form (`500ms`, `1m30.5s`).
#[must_use]
pub fn format_duration(span: Duration) -> String {
    if span.subsec_nanos() == 0 {
        return format!("{}s", span.as_secs());
    }
    let nanos = span.as_nanos();
    if nanos < 1_000 {
        return format!("{nanos}ns");
    }
    if nanos < 1_000_000 {
        return format!("{}\u{b5}s", decimal(nanos, 1_000));
    }
    if nanos < NANOS_PER_SECOND {
        return format!("{}ms", decimal(nanos, 1_000_000));
    }
    let seconds = span.as_secs();
    let hours = seconds.checked_div(3_600).unwrap_or(0);
    let minutes = seconds.checked_div(60).unwrap_or(0).checked_rem(60);
    let whole = u128::from(seconds.checked_rem(60).unwrap_or(0));
    let rest = decimal(
        whole
            .saturating_mul(NANOS_PER_SECOND)
            .saturating_add(u128::from(span.subsec_nanos())),
        NANOS_PER_SECOND,
    );
    match (hours, minutes.unwrap_or(0)) {
        (0, 0) => format!("{rest}s"),
        (0, m) => format!("{m}m{rest}s"),
        (h, m) => format!("{h}h{m}m{rest}s"),
    }
}
