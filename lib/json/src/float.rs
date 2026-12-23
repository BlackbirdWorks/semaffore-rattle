//! The text of a finite float, from the shortest digits that read back.

use std::fmt::Write as _;
use std::ops::RangeInclusive;

/// Write `value` in fixed form when the power of ten of its first digit is in `fixed`, else with an exponent.
/// `point_zero` ends an integral fixed form with `.0`.
pub(crate) fn push(out: &mut String, value: f64, fixed: RangeInclusive<i32>, point_zero: bool) {
    // std's shortest digits, as `d[.ddd]e[-]n`
    let scientific = format!("{value:e}");
    let Some((mantissa, exponent)) = scientific.split_once('e') else {
        return;
    };
    let Ok(exponent) = exponent.parse::<i32>() else {
        return;
    };
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa),
    };
    let mut digits: String = mantissa.chars().filter(|&c| c != '.').collect();
    if let Some(even) = even_of_tie(value.abs(), &digits, exponent) {
        digits = even;
    }
    let (first, rest) = digits.split_at_checked(1).unwrap_or((&digits, ""));
    out.push_str(sign);
    if value != 0.0 && !fixed.contains(&exponent) {
        out.push_str(first);
        if !rest.is_empty() {
            out.push('.');
            out.push_str(rest);
        }
        // writing into a `String` cannot fail
        let _ = write!(out, "e{exponent:+}");
    } else if let Ok(before) = usize::try_from(exponent) {
        let whole = before.saturating_add(1);
        match digits.split_at_checked(whole) {
            Some((integral, fraction)) if !fraction.is_empty() => {
                out.push_str(integral);
                out.push('.');
                out.push_str(fraction);
            }
            _ => {
                out.push_str(&digits);
                zeros(out, whole.saturating_sub(digits.len()));
                if point_zero {
                    out.push_str(".0");
                }
            }
        }
    } else {
        out.push_str("0.");
        let leading = usize::try_from(exponent.unsigned_abs()).unwrap_or(0);
        zeros(out, leading.saturating_sub(1));
        out.push_str(&digits);
    }
}

fn zeros(out: &mut String, count: usize) {
    out.extend(std::iter::repeat_n('0', count));
}

/// The digits one away from `digits` that are even, when `value` is exactly halfway between the two and both read
/// back. `serde_json` and Go take the even one; std takes the upper one.
fn even_of_tie(value: f64, digits: &str, exponent: i32) -> Option<String> {
    let number = digits.parse::<u64>().ok()?;
    if number % 2 == 0 {
        return None;
    }
    let places = i32::try_from(digits.len()).ok()?;
    // the power of ten of the last digit
    let scale = exponent.checked_sub(places.saturating_sub(1))?;
    [number.checked_sub(1)?, number.checked_add(1)?]
        .into_iter()
        .find(|&other| {
            is_halfway(value, number.min(other), scale)
                && format!("{other}e{scale}").parse::<f64>() == Ok(value)
        })
        .map(|other| other.to_string())
}

/// Whether `value` is exactly `(lower + 1/2) * 10^scale`.
fn is_halfway(value: f64, lower: u64, scale: i32) -> bool {
    let bits = value.to_bits();
    let raw = i32::try_from((bits >> 52) & 0x7FF).unwrap_or(0);
    let fraction = bits & 0x000F_FFFF_FFFF_FFFF;
    let (mantissa, power) = if raw == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), raw.saturating_sub(1075))
    };
    if mantissa == 0 {
        return false;
    }
    let twos = mantissa.trailing_zeros();
    let odd = u128::from(mantissa >> twos);
    let power = power.saturating_add(i32::try_from(twos).unwrap_or(0));
    // (lower + 1/2) * 10^scale = (2 * lower + 1) * 5^scale * 2^(scale - 1), and the first factor is odd
    if power != scale.saturating_sub(1) {
        return false;
    }
    let doubled = u128::from(lower).saturating_mul(2).saturating_add(1);
    let Some(five) = 5_u128.checked_pow(scale.unsigned_abs()) else {
        return false;
    };
    if scale >= 0 {
        doubled.checked_mul(five) == Some(odd)
    } else {
        odd.checked_mul(five) == Some(doubled)
    }
}
