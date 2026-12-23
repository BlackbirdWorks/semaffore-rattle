use crate::{ReplyError, Value};

/// Hash slots of a cluster.
pub const SLOTS: u16 = 16384;

/// CRC16 (XMODEM), as the cluster hashes keys.
#[must_use]
pub fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for byte in data {
        crc ^= u16::from(*byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            };
        }
    }
    crc
}

/// The slot of a key: only the text in the first `{` and the next `}` counts, when it is not empty.
#[must_use]
pub fn key_slot(key: &[u8]) -> u16 {
    let tag = key
        .iter()
        .position(|byte| *byte == b'{')
        .and_then(|open| key.get(open.saturating_add(1)..))
        .and_then(|rest| {
            let close = rest.iter().position(|byte| *byte == b'}')?;
            rest.get(..close)
        })
        .filter(|tag| !tag.is_empty());
    crc16(tag.unwrap_or(key)) & SLOTS.saturating_sub(1)
}

/// The address of one node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// The host; empty (the host that was asked) or `?` (unknown) as the server says it.
    pub host: String,
    /// The port.
    pub port: u16,
}

/// One range of `CLUSTER SLOTS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotRange {
    /// First slot.
    pub start: u16,
    /// Last slot.
    pub end: u16,
    /// The primary.
    pub primary: Node,
    /// The replicas.
    pub replicas: Vec<Node>,
}

/// The ranges of a `CLUSTER SLOTS` reply. An entry that cannot be read is left out, as semaffore does.
///
/// # Errors
/// [`ReplyError`] when the reply is an error or not an array.
pub fn parse_slots(reply: &Value) -> Result<Vec<SlotRange>, ReplyError> {
    Ok(reply.as_items()?.iter().filter_map(range).collect())
}

fn range(entry: &Value) -> Option<SlotRange> {
    let [start, end, primary, replicas @ ..] = entry.as_items().ok()? else {
        return None;
    };
    let slot = |value: &Value| {
        u16::try_from(value.as_integer().ok()?)
            .ok()
            .filter(|slot| *slot < SLOTS)
    };
    let (start, end) = (slot(start)?, slot(end)?);
    if start > end {
        return None;
    }
    Some(SlotRange {
        start,
        end,
        primary: node(primary)?,
        replicas: replicas.iter().filter_map(node).collect(),
    })
}

fn node(value: &Value) -> Option<Node> {
    let [host, port, ..] = value.as_items().ok()? else {
        return None;
    };
    let host = host.as_optional_bytes().ok()?.unwrap_or_default();
    Some(Node {
        host: std::str::from_utf8(host).ok()?.to_owned(),
        port: u16::try_from(port.as_integer().ok()?).ok()?,
    })
}
