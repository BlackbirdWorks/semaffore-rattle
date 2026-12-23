//! `snapshot.json`: the envelope as `serde_json` writes and reads it, and the digest over its content.

use sr_crypto::sha256::Sha256;
use sr_json::{Event, Number, Reader, Style, Writer};

pub(crate) struct Envelope {
    pub(crate) etag: String,
    pub(crate) digest: String,
    pub(crate) objects: Vec<ObjectRef>,
    pub(crate) stale: Vec<StaleRef>,
    pub(crate) snapshot: String,
    pub(crate) version: u32,
}

pub(crate) struct ObjectRef {
    pub(crate) sum: String,
    pub(crate) size: u64,
}

pub(crate) struct StaleRef {
    name: String,
    kind: String,
    format: String,
    algorithm: String,
    sum: String,
}

impl Envelope {
    pub(crate) fn to_json(&self) -> Vec<u8> {
        let mut out = Writer::new(Style::Compact);
        out.begin_object();
        out.key("etag");
        out.string(&self.etag);
        out.key("digest");
        out.string(&self.digest);
        out.key("objects");
        out.begin_array();
        for object in &self.objects {
            out.begin_object();
            out.key("sum");
            out.string(&object.sum);
            out.key("size");
            out.number(Number::from(object.size));
            out.end_object();
        }
        out.end_array();
        if !self.stale.is_empty() {
            out.key("stale");
            out.begin_array();
            for stale in &self.stale {
                out.begin_object();
                for (name, value) in stale.fields() {
                    out.key(name);
                    out.string(value);
                }
                out.end_object();
            }
            out.end_array();
        }
        out.key("snapshot");
        out.string(&self.snapshot);
        out.key("version");
        out.number(Number::from(u64::from(self.version)));
        out.end_object();
        out.finish()
    }

    /// The envelope of `raw`; none when a known field is missing, twice there or of another type.
    pub(crate) fn from_json(raw: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(raw);
        if next(&mut reader)? != Event::BeginObject {
            return None;
        }
        let (mut etag, mut digest, mut objects) = (None, None, None);
        let (mut stale, mut snapshot, mut version) = (None, None, None);
        while let Some(name) = member(&mut reader)? {
            let fresh = match name.as_str() {
                "etag" => etag.replace(string(&mut reader)?).is_none(),
                "digest" => digest.replace(string(&mut reader)?).is_none(),
                "objects" => objects.replace(list(&mut reader, object_ref)?).is_none(),
                "stale" => stale.replace(list(&mut reader, stale_ref)?).is_none(),
                "snapshot" => snapshot.replace(string(&mut reader)?).is_none(),
                "version" => version
                    .replace(u32::try_from(unsigned(&mut reader)?).ok()?)
                    .is_none(),
                _ => {
                    let first = next(&mut reader)?;
                    skip(&mut reader, &first)?;
                    true
                }
            };
            if !fresh {
                return None;
            }
        }
        // nothing but space may follow
        if reader.next_event().ok()?.is_some() {
            return None;
        }
        Some(Self {
            etag: etag?,
            digest: digest?,
            objects: objects?,
            stale: stale.unwrap_or_default(),
            snapshot: snapshot.unwrap_or_default(),
            version: version?,
        })
    }
}

impl StaleRef {
    fn fields(&self) -> [(&'static str, &str); 5] {
        [
            ("name", &self.name),
            ("kind", &self.kind),
            ("format", &self.format),
            ("algorithm", &self.algorithm),
            ("sum", &self.sum),
        ]
    }
}

/// The sha256 over the length-prefixed parts, so no part can shift into another.
pub(crate) fn digest(
    etag: &str,
    snapshot: &[u8],
    objects: &[ObjectRef],
    stale: &[StaleRef],
) -> String {
    let mut hash = Sha256::new();
    let mut part = |bytes: &[u8]| {
        hash.update(format!("{}:", bytes.len()).as_bytes());
        hash.update(bytes);
    };
    part(etag.as_bytes());
    part(snapshot);
    for object in objects {
        part(format!("{}:{}", object.sum, object.size).as_bytes());
    }
    part(b"stale");
    for s in stale {
        part(s.fields().map(|(_, value)| value).join("\0").as_bytes());
    }
    sr_core::text::hex(&hash.finish())
}

fn next<'a>(reader: &mut Reader<'a>) -> Option<Event<'a>> {
    reader.next_event().ok()?
}

/// The name of the next member, `Some(None)` at the end of the object.
fn member(reader: &mut Reader<'_>) -> Option<Option<String>> {
    match next(reader)? {
        Event::Key(name) => Some(Some(name)),
        Event::EndObject => Some(None),
        _ => None,
    }
}

fn string(reader: &mut Reader<'_>) -> Option<String> {
    match next(reader)? {
        Event::String(text) => Some(text),
        _ => None,
    }
}

fn unsigned(reader: &mut Reader<'_>) -> Option<u64> {
    match next(reader)? {
        Event::Number(text) => text.parse().ok(),
        _ => None,
    }
}

/// Passes over the value that began with `first`.
fn skip(reader: &mut Reader<'_>, first: &Event<'_>) -> Option<()> {
    let mut open = usize::from(matches!(first, Event::BeginObject | Event::BeginArray));
    while open > 0 {
        match next(reader)? {
            Event::BeginObject | Event::BeginArray => open = open.saturating_add(1),
            Event::EndObject | Event::EndArray => open = open.saturating_sub(1),
            _ => {}
        }
    }
    Some(())
}

/// An array of objects, each read by `item` from behind its opening brace.
fn list<T>(reader: &mut Reader<'_>, item: fn(&mut Reader<'_>) -> Option<T>) -> Option<Vec<T>> {
    if next(reader)? != Event::BeginArray {
        return None;
    }
    let mut items = Vec::new();
    loop {
        match next(reader)? {
            Event::BeginObject => items.push(item(reader)?),
            Event::EndArray => return Some(items),
            _ => return None,
        }
    }
}

fn object_ref(reader: &mut Reader<'_>) -> Option<ObjectRef> {
    let (mut sum, mut size) = (None, None);
    while let Some(name) = member(reader)? {
        let fresh = match name.as_str() {
            "sum" => sum.replace(string(reader)?).is_none(),
            "size" => size.replace(unsigned(reader)?).is_none(),
            _ => {
                let first = next(reader)?;
                skip(reader, &first)?;
                true
            }
        };
        if !fresh {
            return None;
        }
    }
    Some(ObjectRef {
        sum: sum?,
        size: size?,
    })
}

fn stale_ref(reader: &mut Reader<'_>) -> Option<StaleRef> {
    const NAMES: [&str; 5] = ["name", "kind", "format", "algorithm", "sum"];
    let mut found: [Option<String>; 5] = std::array::from_fn(|_| None);
    while let Some(name) = member(reader)? {
        match NAMES.iter().position(|known| *known == name) {
            Some(at) => {
                if found.get_mut(at)?.replace(string(reader)?).is_some() {
                    return None;
                }
            }
            None => {
                let first = next(reader)?;
                skip(reader, &first)?;
            }
        }
    }
    let [name, kind, format, algorithm, sum] = found;
    Some(StaleRef {
        name: name?,
        kind: kind?,
        format: format?,
        algorithm: algorithm?,
        sum: sum?,
    })
}
