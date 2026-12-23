//! Character data: the characters XML allows, references and line ends.

use crate::error::{Error, ErrorKind};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Between tags: references are expanded.
    Text,
    /// In a quoted value: references are expanded and blanks become spaces.
    Attribute,
    /// In a CDATA section, a comment or an instruction: no references.
    Literal,
}

pub(crate) fn is_blank(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

fn is_xml_char(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | ' '..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..)
}

/// Append `raw`, which starts at byte `at` of the document, to `out`. Answers whether a reference was expanded.
pub(crate) fn decode(raw: &str, at: usize, mode: Mode, out: &mut String) -> Result<bool, Error> {
    let mut rest = raw;
    let mut referred = false;
    let mut chars = rest.chars();
    while let Some(c) = chars.next() {
        let here = at.saturating_add(raw.len().saturating_sub(rest.len()));
        match c {
            '&' if mode != Mode::Literal => {
                let (body, after) = chars
                    .as_str()
                    .split_once(';')
                    .ok_or_else(|| Error::new(ErrorKind::Malformed, here))?;
                out.push(reference(body).map_err(|kind| Error::new(kind, here))?);
                chars = after.chars();
                referred = true;
            }
            '\r' => {
                // a literal line end is one line feed; `&#13;` stays as it is
                if let Some(after) = chars.as_str().strip_prefix('\n') {
                    chars = after.chars();
                }
                out.push(if mode == Mode::Attribute { ' ' } else { '\n' });
            }
            '\t' | '\n' if mode == Mode::Attribute => out.push(' '),
            _ if is_xml_char(c) => out.push(c),
            _ => return Err(Error::new(ErrorKind::InvalidChar, here)),
        }
        rest = chars.as_str();
    }
    Ok(referred)
}

/// The character of what stands between `&` and `;`.
fn reference(body: &str) -> Result<char, ErrorKind> {
    match body {
        "amp" => Ok('&'),
        "lt" => Ok('<'),
        "gt" => Ok('>'),
        "quot" => Ok('"'),
        "apos" => Ok('\''),
        _ => {
            let number = body.strip_prefix('#').ok_or(ErrorKind::UnknownEntity)?;
            let (digits, radix) = number
                .strip_prefix('x')
                .map_or((number, 10), |hex| (hex, 16));
            // `from_str_radix` alone would take a sign
            if !digits.chars().all(|d| d.is_digit(radix)) {
                return Err(ErrorKind::InvalidCharRef);
            }
            u32::from_str_radix(digits, radix)
                .ok()
                .and_then(char::from_u32)
                .filter(|&c| is_xml_char(c))
                .ok_or(ErrorKind::InvalidCharRef)
        }
    }
}
