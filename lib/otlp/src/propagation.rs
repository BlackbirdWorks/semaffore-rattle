//! Trace context propagation: semaffore's `propagator.rs` over `opentelemetry_sdk` 0.33.1 (`trace_context.rs`,
//! `baggage.rs`) and `opentelemetry-propagator-b3` 0.33.1. Every reader is total: a header that cannot be read gives
//! nothing.

use crate::percent;
use crate::span::{SpanContext, SpanId, TraceId, SAMPLED};
use crate::tracestate::TraceState;

const DEFERRED: u8 = 0x02;
const DEBUG: u8 = 0x04;
const MAX_VERSION: u8 = 254;
const MAX_BAGGAGE_BYTES: usize = 8192;
const MAX_BAGGAGE_ENTRIES: usize = 64;

/// One propagation format of `OTEL_PROPAGATORS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    TraceContext,
    Baggage,
    B3Single,
    B3Multi,
}

impl Format {
    fn fields(self) -> &'static [&'static str] {
        match self {
            Self::TraceContext => &["traceparent", "tracestate"],
            Self::Baggage => &["baggage"],
            Self::B3Single => &["b3"],
            Self::B3Multi => &["x-b3-traceid", "x-b3-spanid", "x-b3-sampled", "x-b3-flags"],
        }
    }
}

/// A baggage member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    key: String,
    value: String,
    metadata: String,
}

impl Entry {
    /// A member with its properties joined by `;`.
    #[must_use]
    pub fn new(
        key: impl Into<String>,
        value: impl Into<String>,
        metadata: impl Into<String>,
    ) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
            metadata: metadata.into(),
        }
    }
}

/// What the headers of a request carried.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Extracted {
    context: Option<SpanContext>,
    baggage: Vec<Entry>,
}

impl Extracted {
    /// The remote span context, always valid.
    #[must_use]
    pub fn context(&self) -> Option<&SpanContext> {
        self.context.as_ref()
    }

    /// The baggage members, in header order.
    #[must_use]
    pub fn baggage(&self) -> &[Entry] {
        &self.baggage
    }
}

/// The propagators that `OTEL_PROPAGATORS` names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Propagators {
    formats: Vec<Format>,
    unknown: Vec<String>,
}

impl Propagators {
    /// Read the specification; absent or blank means `tracecontext,baggage`.
    #[must_use]
    pub fn from_spec(spec: Option<&str>) -> Self {
        let raw = spec.unwrap_or("").trim();
        let raw = if raw.is_empty() {
            "tracecontext,baggage"
        } else {
            raw
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut formats = Vec::new();
        let mut unknown = Vec::new();
        for token in raw.split(',') {
            let name = token.trim().to_ascii_lowercase();
            if name.is_empty() || !seen.insert(name.clone()) {
                continue;
            }
            match name.as_str() {
                "tracecontext" => formats.push(Format::TraceContext),
                "baggage" => formats.push(Format::Baggage),
                "b3" => formats.push(Format::B3Single),
                "b3multi" => formats.push(Format::B3Multi),
                "none" => {}
                _ => unknown.push(name),
            }
        }
        Self { formats, unknown }
    }

    /// The names that are not supported, for the binary to warn of.
    #[must_use]
    pub fn unknown(&self) -> &[String] {
        &self.unknown
    }

    /// The header names that are read and written, sorted.
    #[must_use]
    pub fn fields(&self) -> Vec<&'static str> {
        let mut fields: Vec<&'static str> = self
            .formats
            .iter()
            .flat_map(|f| f.fields())
            .copied()
            .collect();
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    /// Read headers through `header`, which looks a lower-case name up without regard to case. The last format that
    /// finds a context wins.
    #[must_use]
    pub fn extract<'a>(&self, header: impl Fn(&str) -> Option<&'a str>) -> Extracted {
        let mut extracted = Extracted::default();
        for format in &self.formats {
            let found = match format {
                Format::TraceContext => trace_context(header("traceparent"), header("tracestate")),
                // a single-header reader falls back to the multiple headers, and the reverse
                Format::B3Single => {
                    b3_single(header("b3"), true).or_else(|| b3_multi(&header, true))
                }
                Format::B3Multi => {
                    b3_single(header("b3"), false).or_else(|| b3_multi(&header, false))
                }
                Format::Baggage => {
                    if let Some(value) = header("baggage") {
                        extracted.baggage = read_baggage(value);
                    }
                    None
                }
            };
            if found.is_some() {
                extracted.context = found;
            }
        }
        extracted
    }

    /// The headers that carry `context` and `baggage` to another process.
    #[must_use]
    pub fn inject(
        &self,
        context: Option<&SpanContext>,
        baggage: &[Entry],
    ) -> Vec<(&'static str, String)> {
        let context = context.filter(|c| c.is_valid());
        let mut out: Vec<(&'static str, String)> = Vec::new();
        let mut set =
            |name: &'static str, value: String| match out.iter_mut().find(|(n, _)| *n == name) {
                Some(header) => header.1 = value,
                None => out.push((name, value)),
            };
        for format in &self.formats {
            match (format, context) {
                (Format::TraceContext, Some(c)) => {
                    let flags = c.flags() & SAMPLED;
                    set(
                        "traceparent",
                        format!("00-{}-{}-{flags:02x}", c.trace_id(), c.span_id()),
                    );
                    set("tracestate", c.state().header());
                }
                (Format::TraceContext, None) => {}
                (Format::B3Single, Some(c)) => {
                    let suffix = match () {
                        () if c.flags() & DEFERRED != 0 => "",
                        () if c.flags() & DEBUG != 0 => "-d",
                        () if c.is_sampled() => "-1",
                        () => "-0",
                    };
                    set("b3", format!("{}-{}{suffix}", c.trace_id(), c.span_id()));
                    // the Rust B3 crate writes the multiple headers in every encoding
                    write_multi(c, &mut set);
                }
                (Format::B3Single, None) => {
                    set("b3", "0".to_owned());
                    set("x-b3-sampled", "0".to_owned());
                }
                (Format::B3Multi, Some(c)) => write_multi(c, &mut set),
                (Format::B3Multi, None) => set("x-b3-sampled", "0".to_owned()),
                (Format::Baggage, _) => {
                    if !baggage.is_empty() {
                        set("baggage", write_baggage(baggage));
                    }
                }
            }
        }
        out
    }
}

fn write_multi(c: &SpanContext, set: &mut impl FnMut(&'static str, String)) {
    set("x-b3-traceid", c.trace_id().to_string());
    set("x-b3-spanid", c.span_id().to_string());
    if c.flags() & DEBUG != 0 {
        set("x-b3-flags", "1".to_owned());
    } else if c.flags() & DEFERRED == 0 {
        set("x-b3-sampled", u8::from(c.is_sampled()).to_string());
    }
}

fn remote(trace: TraceId, span: SpanId, flags: u8, state: TraceState) -> Option<SpanContext> {
    let context = SpanContext::new(trace, span)
        .with_flags(flags)
        .with_remote(true)
        .with_state(state);
    Some(context).filter(SpanContext::is_valid)
}

fn has_upper(text: &str) -> bool {
    text.bytes().any(|b| b.is_ascii_uppercase())
}

fn trace_context(parent: Option<&str>, state: Option<&str>) -> Option<SpanContext> {
    let mut parts = parent?.trim().split_terminator('-');
    let version = u8::from_str_radix(parts.next()?, 16).ok()?;
    let (trace, span, flags) = (parts.next()?, parts.next()?, parts.next()?);
    if version > MAX_VERSION || (version == 0 && parts.next().is_some()) {
        return None;
    }
    if has_upper(trace) || has_upper(span) || has_upper(flags) {
        return None;
    }
    let flags = u8::from_str_radix(flags, 16).ok()? & SAMPLED;
    let state = state.map(TraceState::parse).unwrap_or_default();
    remote(
        TraceId::from_hex(trace)?,
        SpanId::from_hex(span)?,
        flags,
        state,
    )
}

fn b3_trace_id(text: &str) -> Option<TraceId> {
    if has_upper(text) || (text.len() != 16 && text.len() != 32) {
        return None;
    }
    TraceId::from_hex(text)
}

fn b3_span_id(text: &str) -> Option<SpanId> {
    if has_upper(text) || text.len() != 16 {
        return None;
    }
    SpanId::from_hex(text)
}

fn b3_sampled(text: &str, single: bool) -> Option<u8> {
    match text {
        "0" | "false" => Some(0),
        "1" => Some(SAMPLED),
        "true" if !single => Some(SAMPLED),
        "d" if single => Some(DEBUG),
        _ => None,
    }
}

fn b3_single(header: Option<&str>, single: bool) -> Option<SpanContext> {
    // one more than the most that is taken, so a longer header is refused without collecting it all
    let parts: Vec<&str> = header?.split_terminator('-').take(5).collect();
    let (trace, span, rest) = match parts.as_slice() {
        [trace, span, rest @ ..] if rest.len() <= 2 => (trace, span, rest),
        _ => return None,
    };
    let flags = match rest.first() {
        Some(sampled) => b3_sampled(sampled, single)?,
        None => DEFERRED,
    };
    if let Some(parent) = rest.get(1) {
        b3_span_id(parent)?;
    }
    remote(
        b3_trace_id(trace)?,
        b3_span_id(span)?,
        flags,
        TraceState::default(),
    )
}

fn b3_multi<'a>(header: &impl Fn(&str) -> Option<&'a str>, single: bool) -> Option<SpanContext> {
    let trace = b3_trace_id(header("x-b3-traceid").unwrap_or(""))?;
    let span = b3_span_id(header("x-b3-spanid").unwrap_or(""))?;
    let flags = match (header("x-b3-flags"), header("x-b3-sampled")) {
        (Some("0"), _) => 0,
        (Some("1"), _) => DEBUG | SAMPLED,
        (_, Some(sampled)) => b3_sampled(sampled, single)?,
        (_, None) => DEFERRED,
    };
    remote(trace, span, flags, TraceState::default())
}

fn valid_baggage_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|b| b.is_ascii_graphic() && !b"(),/:;<=>?@[\\]{}\"".contains(&b))
}

fn read_baggage(header: &str) -> Vec<Entry> {
    let mut entries: Vec<Entry> = Vec::new();
    if header.len() > MAX_BAGGAGE_BYTES {
        return entries;
    }
    for member in header.split(',').take(MAX_BAGGAGE_ENTRIES) {
        let mut parts = member.split(';');
        let mut pair = parts.next().unwrap_or("").split('=');
        let (Some(key), Some(value)) = (pair.next(), pair.next()) else {
            continue;
        };
        let (Some(key), Some(value)) = (percent::decode_utf8(key), percent::decode_utf8(value))
        else {
            continue;
        };
        let key = key.trim();
        if !valid_baggage_key(key) {
            continue;
        }
        let properties: Vec<String> = parts
            .filter_map(percent::decode_utf8)
            .map(|p| p.trim().to_owned())
            .collect();
        let entry = Entry::new(key, value.trim(), properties.join(";"));
        match entries.iter_mut().find(|e| e.key == entry.key) {
            Some(old) => *old = entry,
            None => entries.push(entry),
        }
    }
    entries
}

fn write_baggage(entries: &[Entry]) -> String {
    let members: Vec<String> = entries
        .iter()
        .map(|e| {
            let metadata = e.metadata.trim();
            let separator = if metadata.is_empty() { "" } else { ";" };
            let (key, value) = (
                percent::encode_baggage(e.key.trim()),
                percent::encode_baggage(e.value.trim()),
            );
            format!("{key}={value}{separator}{metadata}")
        })
        .collect();
    members.join(",")
}
