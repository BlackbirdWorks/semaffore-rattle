use crate::Value;

/// The deepest nesting any [`Limits`] can allow, so that dropping a value never exhausts the stack.
pub const MAX_DEPTH: usize = 128;
/// Longest line of a number or a length.
const NUMBER_LINE: usize = 64;
/// Most elements reserved ahead of their arrival.
const RESERVE: usize = 16;

/// The caps of one decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Longest bulk string, and longest line of a simple string, error or big number.
    pub max_bulk: usize,
    /// Most elements of one array, set or push, and most pairs of one map.
    pub max_aggregate: usize,
    /// Deepest nesting of aggregates and attributes, at most [`MAX_DEPTH`].
    pub max_depth: usize,
    /// Most wire bytes of one value, attributes included.
    pub max_total: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bulk: 16 << 20,
            max_aggregate: 1 << 20,
            max_depth: 32,
            max_total: 64 << 20,
        }
    }
}

/// A stream that cannot be decoded; the connection it came from is not usable any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// A type byte that is not one of the protocol.
    UnknownType(u8),
    /// A length or count that is not a number, or a negative one where none is allowed.
    BadLength,
    /// A line or a string that does not end in CR LF where it has to.
    BadTerminator,
    /// An integer that is not a signed 64 bit number.
    BadInteger,
    /// A boolean that is not `t` or `f`.
    BadBoolean,
    /// A double that is not a number, `inf`, `-inf` or `nan`.
    BadDouble,
    /// A big number that is not digits.
    BadNumber,
    /// A verbatim string without its format.
    BadVerbatim,
    /// A string longer than [`Limits::max_bulk`].
    BulkTooLong,
    /// A line longer than its cap.
    LineTooLong,
    /// More elements than [`Limits::max_aggregate`].
    AggregateTooLong,
    /// Nested deeper than [`Limits::max_depth`].
    TooDeep,
    /// A value of more bytes than [`Limits::max_total`].
    ValueTooLarge,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UnknownType(_) => "unknown reply type",
            Self::BadLength => "bad length",
            Self::BadTerminator => "missing line end",
            Self::BadInteger => "bad integer",
            Self::BadBoolean => "bad boolean",
            Self::BadDouble => "bad double",
            Self::BadNumber => "bad big number",
            Self::BadVerbatim => "bad verbatim string",
            Self::BulkTooLong => "string over the size cap",
            Self::LineTooLong => "line over the size cap",
            Self::AggregateTooLong => "aggregate over the element cap",
            Self::TooDeep => "reply nested over the depth cap",
            Self::ValueTooLarge => "reply over the size cap",
        })
    }
}

impl std::error::Error for DecodeError {}

#[derive(Debug, Clone, Copy)]
enum Aggregate {
    Array,
    Map,
    Set,
    Push,
    Attribute,
}

#[derive(Debug)]
struct Frame {
    kind: Aggregate,
    remaining: usize,
    items: Vec<Value>,
}

enum Step {
    Open,
    Value(Value),
}

/// An incremental decoder: [`Self::feed`] bytes cut anywhere, then take values until there is none.
#[derive(Debug)]
pub struct Decoder {
    limits: Limits,
    buffer: Vec<u8>,
    position: usize,
    scanned: usize,
    used: usize,
    stack: Vec<Frame>,
    failed: Option<DecodeError>,
}

impl Decoder {
    /// A decoder with these caps.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            buffer: Vec::new(),
            position: 0,
            scanned: 0,
            used: 0,
            stack: Vec::new(),
            failed: None,
        }
    }

    /// Adds received bytes. After a failure they are dropped.
    ///
    /// The caller bounds what it holds here by taking the values after each read.
    pub fn feed(&mut self, bytes: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        self.buffer.drain(..self.position.min(self.buffer.len()));
        self.position = 0;
        self.buffer.extend_from_slice(bytes);
    }

    /// Bytes received and not yet taken into a value.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.buffer.len().saturating_sub(self.position)
    }

    /// The next complete value, or `None` until more bytes arrive.
    ///
    /// # Errors
    /// [`DecodeError`]; every later call answers the same one.
    pub fn next_value(&mut self) -> Result<Option<Value>, DecodeError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        let result = self.advance();
        if let Err(error) = result {
            self.failed = Some(error);
            self.buffer = Vec::new();
            self.position = 0;
            self.stack = Vec::new();
        }
        result
    }

    fn advance(&mut self) -> Result<Option<Value>, DecodeError> {
        while let Some(step) = self.element()? {
            if let Step::Value(value) = step {
                if let Some(done) = self.complete(value) {
                    self.used = 0;
                    return Ok(Some(done));
                }
            }
        }
        Ok(None)
    }

    fn complete(&mut self, mut value: Value) -> Option<Value> {
        loop {
            let Some(frame) = self.stack.last_mut() else {
                return Some(value);
            };
            frame.items.push(value);
            frame.remaining = frame.remaining.saturating_sub(1);
            if frame.remaining > 0 {
                return None;
            }
            let frame = self.stack.pop()?;
            value = build(frame.kind, frame.items)?;
        }
    }

    /// Takes one scalar or one aggregate header, or nothing until all of it is here.
    fn element(&mut self) -> Result<Option<Step>, DecodeError> {
        let rest = self.buffer.get(self.position..).unwrap_or_default();
        let Some(&kind) = rest.first() else {
            return Ok(None);
        };
        let cap = match kind {
            b'+' | b'-' | b'(' => self.limits.max_bulk,
            b':' | b'$' | b'*' | b'_' | b'#' | b',' | b'!' | b'=' | b'%' | b'~' | b'>' | b'|' => {
                NUMBER_LINE
            }
            other => return Err(DecodeError::UnknownType(other)),
        };
        // the type byte, the line and its CR LF
        let longest = cap.saturating_add(3);
        let newline = rest
            .iter()
            .enumerate()
            .skip(self.scanned)
            .find(|(_, byte)| **byte == b'\n')
            .map(|(at, _)| at);
        let Some(newline) = newline else {
            if rest.len() >= longest {
                return Err(DecodeError::LineTooLong);
            }
            if self.used.saturating_add(rest.len()) >= self.limits.max_total {
                return Err(DecodeError::ValueTooLarge);
            }
            self.scanned = rest.len();
            return Ok(None);
        };
        let header = newline.saturating_add(1);
        if header > longest {
            return Err(DecodeError::LineTooLong);
        }
        let Some(line) = newline
            .checked_sub(1)
            .filter(|end| rest.get(*end) == Some(&b'\r'))
            .and_then(|end| rest.get(1..end))
        else {
            return Err(DecodeError::BadTerminator);
        };
        self.room(header)?;
        let (step, taken) = match kind {
            b'$' | b'!' | b'=' => {
                if kind == b'$' && line == b"-1" {
                    (Step::Value(Value::Null), header)
                } else {
                    let length =
                        length(line, self.limits.max_bulk).ok_or(DecodeError::BadLength)??;
                    let end = header.saturating_add(length);
                    let taken = end.saturating_add(2);
                    self.room(taken)?;
                    let (Some(data), Some(terminator)) =
                        (rest.get(header..end), rest.get(end..taken))
                    else {
                        self.scanned = newline;
                        return Ok(None);
                    };
                    if terminator != b"\r\n" {
                        return Err(DecodeError::BadTerminator);
                    }
                    (Step::Value(blob(kind, data)?), taken)
                }
            }
            b'*' | b'%' | b'~' | b'>' | b'|' => {
                if kind == b'*' && line == b"-1" {
                    (Step::Value(Value::Null), header)
                } else {
                    let count = length(line, self.limits.max_aggregate)
                        .ok_or(DecodeError::BadLength)?
                        .map_err(|_| DecodeError::AggregateTooLong)?;
                    (self.open(kind, count)?, header)
                }
            }
            _ => (Step::Value(scalar(kind, line)?), header),
        };
        self.used = self.used.saturating_add(taken);
        self.position = self.position.saturating_add(taken);
        self.scanned = 0;
        Ok(Some(step))
    }

    fn room(&self, more: usize) -> Result<(), DecodeError> {
        if self.used.saturating_add(more) > self.limits.max_total {
            return Err(DecodeError::ValueTooLarge);
        }
        Ok(())
    }

    fn open(&mut self, kind: u8, count: usize) -> Result<Step, DecodeError> {
        let (aggregate, per) = match kind {
            b'%' => (Aggregate::Map, 2),
            b'|' => (Aggregate::Attribute, 2),
            b'~' => (Aggregate::Set, 1),
            b'>' => (Aggregate::Push, 1),
            _ => (Aggregate::Array, 1),
        };
        let remaining = count.saturating_mul(per);
        if remaining == 0 {
            return Ok(build(aggregate, Vec::new()).map_or(Step::Open, Step::Value));
        }
        if self.stack.len() >= self.limits.max_depth.min(MAX_DEPTH) {
            return Err(DecodeError::TooDeep);
        }
        self.stack.push(Frame {
            kind: aggregate,
            remaining,
            items: Vec::with_capacity(remaining.min(RESERVE)),
        });
        Ok(Step::Open)
    }
}

/// The value of a filled aggregate; an attribute has none.
fn build(kind: Aggregate, items: Vec<Value>) -> Option<Value> {
    Some(match kind {
        Aggregate::Array => Value::Array(items),
        Aggregate::Set => Value::Set(items),
        Aggregate::Push => Value::Push(items),
        Aggregate::Map => {
            let mut items = items.into_iter();
            let mut pairs = Vec::new();
            while let (Some(key), Some(value)) = (items.next(), items.next()) {
                pairs.push((key, value));
            }
            Value::Map(pairs)
        }
        Aggregate::Attribute => return None,
    })
}

/// `None` for text that is not digits, `Err` for a number over `cap`.
fn length(line: &[u8], cap: usize) -> Option<Result<usize, DecodeError>> {
    if !digits(line) {
        return None;
    }
    let number = std::str::from_utf8(line).ok()?.parse::<usize>().ok();
    Some(number.filter(|n| *n <= cap).ok_or(DecodeError::BulkTooLong))
}

fn digits(text: &[u8]) -> bool {
    !text.is_empty() && text.iter().all(u8::is_ascii_digit)
}

fn blob(kind: u8, data: &[u8]) -> Result<Value, DecodeError> {
    Ok(match kind {
        b'!' => Value::Error(data.to_vec()),
        b'=' => match data {
            [a, b, c, b':', text @ ..] => Value::Verbatim {
                format: [*a, *b, *c],
                data: text.to_vec(),
            },
            _ => return Err(DecodeError::BadVerbatim),
        },
        _ => Value::Bulk(data.to_vec()),
    })
}

fn scalar(kind: u8, line: &[u8]) -> Result<Value, DecodeError> {
    Ok(match kind {
        b'+' => Value::Simple(line.to_vec()),
        b'-' => Value::Error(line.to_vec()),
        b':' => Value::Integer(
            std::str::from_utf8(line)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or(DecodeError::BadInteger)?,
        ),
        b'_' if line.is_empty() => Value::Null,
        b'_' => return Err(DecodeError::BadTerminator),
        b'#' => match line {
            b"t" => Value::Boolean(true),
            b"f" => Value::Boolean(false),
            _ => return Err(DecodeError::BadBoolean),
        },
        b',' => Value::Double(double(line).ok_or(DecodeError::BadDouble)?),
        b'(' => {
            if !digits(line.strip_prefix(b"-").unwrap_or(line)) {
                return Err(DecodeError::BadNumber);
            }
            Value::BigNumber(line.to_vec())
        }
        other => return Err(DecodeError::UnknownType(other)),
    })
}

fn double(line: &[u8]) -> Option<f64> {
    match line {
        b"inf" => Some(f64::INFINITY),
        b"-inf" => Some(f64::NEG_INFINITY),
        b"nan" | b"-nan" => Some(f64::NAN),
        _ => {
            let numeric = |byte: &u8| byte.is_ascii_digit() || b"+-.eE".contains(byte);
            if !line.iter().all(numeric) {
                return None;
            }
            std::str::from_utf8(line).ok()?.parse().ok()
        }
    }
}
