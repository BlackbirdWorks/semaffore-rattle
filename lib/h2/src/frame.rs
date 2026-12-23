//! Frames, RFC 9113 sections 4 and 6. The error codes are those `h2` answers, which are not always the ones the RFC
//! names.

use crate::reason::Reason;

/// What a client sends first.
pub const PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// The octets of a frame header.
pub const HEAD_LEN: usize = 9;
/// The largest payload this side accepts; it never announces more than the protocol's default.
pub const MAX_FRAME_SIZE: usize = 16_384;
/// The largest window, stream id or increment.
pub const MAX_WINDOW: u32 = 0x7fff_ffff;

pub(crate) const DATA: u8 = 0;
pub(crate) const HEADERS: u8 = 1;
pub(crate) const PRIORITY: u8 = 2;
pub(crate) const RST_STREAM: u8 = 3;
pub(crate) const SETTINGS: u8 = 4;
pub(crate) const PUSH_PROMISE: u8 = 5;
pub(crate) const PING: u8 = 6;
pub(crate) const GOAWAY: u8 = 7;
pub(crate) const WINDOW_UPDATE: u8 = 8;
pub(crate) const CONTINUATION: u8 = 9;

pub(crate) const END_STREAM: u8 = 0x1;
pub(crate) const ACK: u8 = 0x1;
pub(crate) const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY_FLAG: u8 = 0x20;

/// A frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    /// Payload octets.
    pub length: usize,
    /// Frame type.
    pub kind: u8,
    /// Flags of that type.
    pub flags: u8,
    /// Stream id, the reserved bit removed.
    pub stream: u32,
}

impl Head {
    /// Reads the nine octets.
    #[must_use]
    pub fn parse(bytes: [u8; HEAD_LEN]) -> Self {
        let [a, b, c, kind, flags, d, e, f, g] = bytes;
        let length = u32::from_be_bytes([0, a, b, c]);
        Self {
            length: usize::try_from(length).unwrap_or(usize::MAX),
            kind,
            flags,
            stream: u32::from_be_bytes([d, e, f, g]) & MAX_WINDOW,
        }
    }
}

/// A setting this side acts on; the others are dropped at parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Setting {
    /// The table the peer's decoder allows.
    HeaderTableSize(u32),
    /// The window a new stream of ours starts with.
    InitialWindowSize(u32),
    /// The largest payload the peer accepts.
    MaxFrameSize(u32),
}

/// One frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame<'a> {
    /// Body octets; `flow` counts padding too.
    Data {
        /// Stream id.
        stream: u32,
        /// Without padding.
        payload: &'a [u8],
        /// What flow control charges.
        flow: u32,
        /// Last frame of the request.
        end_stream: bool,
    },
    /// The start of a header block.
    Headers {
        /// Stream id.
        stream: u32,
        /// Part of the block.
        fragment: &'a [u8],
        /// Last frame of the request.
        end_stream: bool,
        /// The block is whole.
        end_headers: bool,
        /// The priority fields name the stream itself, a stream error.
        self_dependency: bool,
    },
    /// The rest of a header block.
    Continuation {
        /// Stream id.
        stream: u32,
        /// Part of the block.
        fragment: &'a [u8],
        /// The block is whole.
        end_headers: bool,
    },
    /// The peer cancels a stream.
    Reset {
        /// Stream id.
        stream: u32,
        /// Why.
        reason: Reason,
    },
    /// The peer's settings.
    Settings(Vec<Setting>),
    /// The peer took ours.
    SettingsAck,
    /// A ping or its answer.
    Ping {
        /// An answer.
        ack: bool,
        /// Echoed octets.
        payload: [u8; 8],
    },
    /// The peer is leaving.
    GoAway {
        /// The last of our streams it took.
        last_stream: u32,
        /// Why.
        reason: Reason,
    },
    /// The peer can take more octets.
    WindowUpdate {
        /// Stream id, zero for the connection.
        stream: u32,
        /// Never zero.
        increment: u32,
    },
    /// Priority advice or an unknown type.
    Ignored,
}

/// How a bad frame ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// The connection must end.
    Connection(Reason),
    /// Only that stream is reset.
    Stream(u32, Reason),
}

const BAD: FrameError = FrameError::Connection(Reason::PROTOCOL_ERROR);

fn word(bytes: &[u8]) -> Result<u32, FrameError> {
    let word: [u8; 4] = bytes
        .get(..4)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(BAD)?;
    Ok(u32::from_be_bytes(word))
}

fn unpadded(head: Head, payload: &[u8]) -> Result<&[u8], FrameError> {
    if head.flags & PADDED == 0 {
        return Ok(payload);
    }
    let (&pad, rest) = payload.split_first().ok_or(BAD)?;
    let keep = rest.len().checked_sub(usize::from(pad)).ok_or(BAD)?;
    rest.get(..keep).ok_or(BAD)
}

fn on_stream(head: Head) -> Result<u32, FrameError> {
    if head.stream == 0 {
        Err(BAD)
    } else {
        Ok(head.stream)
    }
}

fn settings(head: Head, payload: &[u8]) -> Result<Frame<'_>, FrameError> {
    if head.stream != 0 {
        return Err(BAD);
    }
    if head.flags & ACK != 0 {
        return if payload.is_empty() {
            Ok(Frame::SettingsAck)
        } else {
            Err(BAD)
        };
    }
    if !payload.len().is_multiple_of(6) {
        return Err(BAD);
    }
    let mut kept = Vec::new();
    for entry in payload.chunks(6) {
        let (id, value) = entry.split_at_checked(2).ok_or(BAD)?;
        let value = word(value)?;
        let setting = match id {
            [0, 1] => Setting::HeaderTableSize(value),
            [0, 2 | 8] if value > 1 => return Err(BAD),
            [0, 4] if value > MAX_WINDOW => return Err(BAD),
            [0, 4] => Setting::InitialWindowSize(value),
            [0, 5] if !(16_384..=0x00ff_ffff).contains(&value) => return Err(BAD),
            [0, 5] => Setting::MaxFrameSize(value),
            _ => continue,
        };
        // a later entry replaces an earlier one, so the list stays at three
        kept.retain(|known| std::mem::discriminant(known) != std::mem::discriminant(&setting));
        kept.push(setting);
    }
    Ok(Frame::Settings(kept))
}

fn headers(head: Head, payload: &[u8]) -> Result<Frame<'_>, FrameError> {
    let stream = on_stream(head)?;
    let mut fragment = unpadded(head, payload)?;
    let mut self_dependency = false;
    if head.flags & PRIORITY_FLAG != 0 {
        self_dependency = word(fragment)? & MAX_WINDOW == stream;
        fragment = fragment.get(5..).ok_or(BAD)?;
    }
    Ok(Frame::Headers {
        stream,
        fragment,
        end_stream: head.flags & END_STREAM != 0,
        end_headers: head.flags & END_HEADERS != 0,
        self_dependency,
    })
}

/// Reads the payload of one frame; `payload` is the `head.length` octets after the header.
///
/// # Errors
/// [`FrameError`] with the code to answer.
pub fn parse(head: Head, payload: &[u8]) -> Result<Frame<'_>, FrameError> {
    match head.kind {
        DATA => Ok(Frame::Data {
            stream: on_stream(head)?,
            payload: unpadded(head, payload)?,
            flow: u32::try_from(payload.len()).map_err(|_| BAD)?,
            end_stream: head.flags & END_STREAM != 0,
        }),
        HEADERS => headers(head, payload),
        PRIORITY => {
            let stream = on_stream(head)?;
            if payload.len() != 5 {
                Err(BAD)
            } else if word(payload)? & MAX_WINDOW == stream {
                Err(FrameError::Stream(stream, Reason::PROTOCOL_ERROR))
            } else {
                Ok(Frame::Ignored)
            }
        }
        RST_STREAM if payload.len() == 4 => Ok(Frame::Reset {
            stream: on_stream(head)?,
            reason: Reason(word(payload)?),
        }),
        SETTINGS => settings(head, payload),
        PING if head.stream == 0 => Ok(Frame::Ping {
            ack: head.flags & ACK != 0,
            payload: payload.try_into().map_err(|_| BAD)?,
        }),
        GOAWAY if head.stream == 0 => Ok(Frame::GoAway {
            last_stream: word(payload)? & MAX_WINDOW,
            reason: Reason(word(payload.get(4..).ok_or(BAD)?)?),
        }),
        WINDOW_UPDATE if payload.len() == 4 => match word(payload)? & MAX_WINDOW {
            0 => Err(BAD),
            increment => Ok(Frame::WindowUpdate {
                stream: head.stream,
                increment,
            }),
        },
        CONTINUATION => Ok(Frame::Continuation {
            stream: on_stream(head)?,
            fragment: payload,
            end_headers: head.flags & END_HEADERS != 0,
        }),
        RST_STREAM | PUSH_PROMISE | PING | GOAWAY | WINDOW_UPDATE => Err(BAD),
        _ => Ok(Frame::Ignored),
    }
}

/// Appends one frame. A payload of 2^24 octets or more cannot be framed and writes nothing.
pub fn write_frame(out: &mut Vec<u8>, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
    let Ok(length) = u32::try_from(payload.len()) else {
        return;
    };
    let [0, a, b, c] = length.to_be_bytes() else {
        return;
    };
    out.extend_from_slice(&[a, b, c, kind, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
}
