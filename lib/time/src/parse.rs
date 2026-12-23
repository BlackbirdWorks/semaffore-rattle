//! Readers of instants. The flag date forms are those semaphore reads, ported from semaffore's `date.rs`.

use std::str::FromStr;

use crate::format::{MONTHS, WEEKDAYS};
use crate::{Civil, TimeError, Timestamp};

/// 0000-01-01T00:00:00Z, the first instant a flag date may name.
const FIRST_FLAG_SECOND: i64 = -62_167_219_200;
/// 10000-01-01T00:00:00Z, the first instant a flag date may not name.
const END_FLAG_SECOND: i64 = 253_402_300_800;

/// One layout: which separator, whether the fields may lose their leading zero, whether a zone is read.
struct Layout {
    /// The byte between the date and the time; `None` for a date alone.
    separator: Option<u8>,
    /// Month, day, minute and second may be written with one digit (the hour always may).
    loose: bool,
    /// A zone (`Z` or `+hh:mm`) is required after the time.
    zone: bool,
}

const fn layout(separator: Option<u8>, loose: bool, zone: bool) -> Layout {
    Layout {
        separator,
        loose,
        zone,
    }
}

const RFC_3339: Layout = layout(Some(b'T'), false, true);

/// The forms of semaphore's own date type, then those its YAML library reads when a text is not quoted.
const FLAG_LAYOUTS: [Layout; 8] = [
    RFC_3339,
    layout(Some(b'T'), false, false),
    layout(Some(b' '), false, false),
    layout(None, false, false),
    layout(Some(b'T'), true, true),
    layout(Some(b't'), true, true),
    layout(Some(b' '), true, false),
    layout(None, true, false),
];

/// A byte cursor over the text.
struct Cursor<'a>(&'a [u8]);

impl Cursor<'_> {
    fn peek(&self, at: usize) -> Option<u8> {
        self.0.get(at).copied()
    }

    fn skip(&mut self, count: usize) {
        self.0 = self.0.get(count..).unwrap_or_default();
    }

    fn eat(&mut self, want: u8) -> bool {
        let hit = self.peek(0) == Some(want);
        if hit {
            self.skip(1);
        }
        hit
    }

    fn byte(&mut self, want: u8) -> Result<(), TimeError> {
        if self.eat(want) {
            Ok(())
        } else {
            Err(TimeError::Syntax)
        }
    }

    fn digit(&mut self) -> Option<u8> {
        let digit = self.peek(0)?.checked_sub(b'0').filter(|v| *v < 10)?;
        self.skip(1);
        Some(digit)
    }

    /// Exactly `count` digits, at most nine.
    fn fixed(&mut self, count: usize) -> Result<u32, TimeError> {
        let mut value: u32 = 0;
        for _ in 0..count {
            let digit = self.digit().ok_or(TimeError::Syntax)?;
            value = value.saturating_mul(10).saturating_add(u32::from(digit));
        }
        Ok(value)
    }

    /// Exactly two digits.
    fn two(&mut self) -> Result<u8, TimeError> {
        u8::try_from(self.fixed(2)?).map_err(|_| TimeError::Syntax)
    }

    /// One digit, or two when the next byte is a digit as well.
    fn flexible(&mut self) -> Result<u8, TimeError> {
        if self.peek(1).is_some_and(|b| b.is_ascii_digit()) {
            self.two()
        } else {
            self.digit().ok_or(TimeError::Syntax)
        }
    }

    fn field(&mut self, loose: bool) -> Result<u8, TimeError> {
        if loose {
            self.flexible()
        } else {
            self.two()
        }
    }

    /// The nanoseconds of a point or comma and the digits after it; `None` if there is no such fraction.
    /// At most `limit` digits are taken, and those past the ninth are cut.
    fn fraction(&mut self, limit: usize) -> Option<u32> {
        if !matches!(self.peek(0), Some(b'.' | b','))
            || !self.peek(1).is_some_and(|b| b.is_ascii_digit())
        {
            return None;
        }
        self.skip(1);
        let mut nanos: u32 = 0;
        let mut scale: u32 = 1_000_000_000;
        for _ in 0..limit {
            let Some(digit) = self.digit() else {
                break;
            };
            scale = scale.checked_div(10).unwrap_or(0);
            nanos = nanos.saturating_add(u32::from(digit).saturating_mul(scale));
        }
        Some(nanos)
    }

    fn sign(&mut self) -> Result<i64, TimeError> {
        if self.eat(b'+') {
            Ok(1)
        } else if self.eat(b'-') {
            Ok(-1)
        } else {
            Err(TimeError::Syntax)
        }
    }

    fn text(&mut self, want: &str) -> Result<(), TimeError> {
        for &byte in want.as_bytes() {
            self.byte(byte)?;
        }
        Ok(())
    }

    /// The position of the next three bytes in `names`.
    fn name(&mut self, names: &[&str]) -> Result<usize, TimeError> {
        let word = self.0.get(..3).ok_or(TimeError::Syntax)?;
        let at = names
            .iter()
            .position(|name| name.as_bytes() == word)
            .ok_or(TimeError::Syntax)?;
        self.skip(3);
        Ok(at)
    }

    fn end(&self) -> Result<(), TimeError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(TimeError::Syntax)
        }
    }
}

/// The instant of a local time that is `offset` seconds ahead of UTC.
fn shifted(local: Civil, offset: i64) -> Result<Timestamp, TimeError> {
    let at = local.to_timestamp();
    Timestamp::new(at.unix_seconds().saturating_sub(offset), at.subsec_nanos())
}

fn offset_seconds(sign: i64, hours: u8, minutes: u8, seconds: u8) -> i64 {
    sign.saturating_mul(
        i64::from(hours)
            .saturating_mul(3_600)
            .saturating_add(i64::from(minutes).saturating_mul(60))
            .saturating_add(i64::from(seconds)),
    )
}

fn read(text: &str, form: &Layout) -> Result<Timestamp, TimeError> {
    let mut cur = Cursor(text.as_bytes());
    let year = i32::try_from(cur.fixed(4)?).map_err(|_| TimeError::Syntax)?;
    cur.byte(b'-')?;
    let month = cur.field(form.loose)?;
    cur.byte(b'-')?;
    let day = cur.field(form.loose)?;
    let mut local = Civil::new(year, month, day)?;
    let mut offset = 0;
    if let Some(separator) = form.separator {
        cur.byte(separator)?;
        // Go's `time.Parse` takes a run of spaces for one space of the layout
        while separator == b' ' && cur.eat(b' ') {}
        let hour = cur.flexible()?;
        cur.byte(b':')?;
        let minute = cur.field(form.loose)?;
        cur.byte(b':')?;
        let second = cur.field(form.loose)?;
        local = local.with_time(hour, minute, second, 0)?;
        let nanos = cur.fraction(usize::MAX).unwrap_or(0);
        local = local.with_time(hour, minute, second, nanos)?;
        if form.zone && !cur.eat(b'Z') {
            let sign = cur.sign()?;
            let hours = cur.two()?;
            cur.byte(b':')?;
            let minutes = cur.two()?;
            // Go accepts an offset of 24 hours and 60 minutes
            if hours > 24 || minutes > 60 {
                return Err(TimeError::InvalidDate);
            }
            offset = offset_seconds(sign, hours, minutes, 0);
        }
    }
    cur.end()?;
    shifted(local, offset)
}

/// The zone of the cache reader: `Z`, `z`, `±hh`, `±hhmm[ss]` or `±hh:mm[:ss]`.
fn read_zone(cur: &mut Cursor<'_>) -> Result<i64, TimeError> {
    if cur.eat(b'Z') || cur.eat(b'z') {
        return Ok(0);
    }
    let sign = cur.sign()?;
    let hours = cur.two()?;
    let (mut minutes, mut seconds) = (0, 0);
    if cur.eat(b':') {
        minutes = cur.two()?;
        if cur.eat(b':') {
            seconds = cur.two()?;
        }
    } else if cur.peek(0).is_some_and(|b| b.is_ascii_digit()) {
        minutes = cur.two()?;
        if cur.peek(0).is_some_and(|b| b.is_ascii_digit()) {
            seconds = cur.two()?;
        }
    }
    if hours > 25 || minutes > 59 || seconds > 59 {
        return Err(TimeError::InvalidDate);
    }
    Ok(offset_seconds(sign, hours, minutes, seconds))
}

/// Four digits, or a sign and six.
fn read_year(cur: &mut Cursor<'_>) -> Result<i32, TimeError> {
    let (sign, width) = match cur.sign() {
        Ok(sign) => (sign, 6),
        Err(_) => (1, 4),
    };
    let year = i64::from(cur.fixed(width)?);
    if sign < 0 && year == 0 {
        return Err(TimeError::InvalidDate);
    }
    i32::try_from(sign.saturating_mul(year)).map_err(|_| TimeError::OutOfRange)
}

impl FromStr for Timestamp {
    type Err = TimeError;

    /// A date-time with a zone, in the forms the relay's own cache files are read with: `T`, `t` or a space, optional
    /// minutes and seconds, a fraction of one to nine digits, second 60 read as 59. The basic form without `-` and
    /// `:`, and `[..]` annotations, are refused.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut cur = Cursor(text.as_bytes());
        let year = read_year(&mut cur)?;
        cur.byte(b'-')?;
        let month = cur.two()?;
        cur.byte(b'-')?;
        let day = cur.two()?;
        let date = Civil::new(year, month, day)?;
        if !(cur.eat(b'T') || cur.eat(b't') || cur.eat(b' ')) {
            return Err(TimeError::Syntax);
        }
        let hour = cur.two()?;
        let (mut minute, mut second, mut nanos) = (0, 0, 0);
        if cur.eat(b':') {
            minute = cur.two()?;
            if cur.eat(b':') {
                second = cur.two()?;
                nanos = cur.fraction(9).unwrap_or(0);
            }
        }
        if second == 60 {
            second = 59;
        }
        let local = date.with_time(hour, minute, second, nanos)?;
        let offset = read_zone(&mut cur)?;
        cur.end()?;
        shifted(local, offset)
    }
}

impl Timestamp {
    /// A date of a flag document: RFC 3339, the same without a zone, a date alone, and the looser forms of unquoted
    /// YAML. A text without a zone is UTC. A fraction may have any number of digits; those past nine are cut.
    ///
    /// # Errors
    /// [`TimeError::Syntax`], [`TimeError::InvalidDate`], or [`TimeError::OutOfRange`] outside the years 0000 to 9999.
    pub fn parse_flag_date(text: &str) -> Result<Self, TimeError> {
        let mut refusal = TimeError::Syntax;
        for form in &FLAG_LAYOUTS {
            match read(text, form) {
                Ok(at) if (FIRST_FLAG_SECOND..END_FLAG_SECOND).contains(&at.unix_seconds()) => {
                    return Ok(at);
                }
                Ok(_) => return Err(TimeError::OutOfRange),
                Err(TimeError::Syntax) => {}
                Err(other) => refusal = other,
            }
        }
        Err(refusal)
    }

    /// A `currentDateTime` of a request: RFC 3339 with `Z` or an offset and nothing else, with no range of years.
    ///
    /// # Errors
    /// [`TimeError::Syntax`] or [`TimeError::InvalidDate`].
    pub fn parse_current_date_time(text: &str) -> Result<Self, TimeError> {
        read(text, &RFC_3339)
    }
}

impl Timestamp {
    /// The IMF-fixdate of an HTTP header such as `Last-Modified`. The weekday is not checked against the date, and
    /// the two obsolete forms of HTTP are refused.
    ///
    /// # Errors
    /// [`TimeError::Syntax`] or [`TimeError::InvalidDate`].
    pub fn parse_http_date(text: &str) -> Result<Self, TimeError> {
        let mut cur = Cursor(text.as_bytes());
        cur.name(&WEEKDAYS)?;
        cur.text(", ")?;
        let day = cur.two()?;
        cur.text(" ")?;
        let month = u8::try_from(cur.name(&MONTHS)?.saturating_add(1)).unwrap_or(0);
        cur.text(" ")?;
        let year = i32::try_from(cur.fixed(4)?).map_err(|_| TimeError::Syntax)?;
        cur.text(" ")?;
        let hour = cur.two()?;
        cur.text(":")?;
        let minute = cur.two()?;
        cur.text(":")?;
        let second = cur.two()?;
        cur.text(" GMT")?;
        cur.end()?;
        let local = Civil::new(year, month, day)?.with_time(hour, minute, second, 0)?;
        Ok(local.to_timestamp())
    }
}
