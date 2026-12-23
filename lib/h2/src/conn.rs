//! The connection: its state, what the caller drives and what it reads back. Receiving is in `recv`, sending in
//! `send`.

mod recv;
mod send;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use sr_http1::HeaderMap;

use crate::error::ConnectionError;
use crate::frame::{self, write_frame, MAX_WINDOW};
use crate::hpack::{Decoder, Encoder, DEFAULT_TABLE_SIZE};
use crate::reason::Reason;
use crate::request::RequestHead;

/// Streams the client may have open at once.
pub const MAX_CONCURRENT_STREAMS: usize = 250;
/// The header list limit: name, value and 32 per field.
pub const MAX_HEADER_LIST: usize = 1 << 20;
/// The receive window of each stream and of the connection.
pub const RECEIVE_WINDOW: u32 = 1 << 20;
/// Response octets that may wait in one stream.
pub const MAX_STREAM_BUFFER: usize = 400 * 1024;
/// Streams that may be reset before their requests are taken.
pub const MAX_PENDING_RESETS: usize = 20;
/// Streams this side may reset or refuse for faults, over the life of the connection.
pub const MAX_LOCAL_RESETS: usize = 1024;
/// Non-final `CONTINUATION` frames of one header block.
pub const MAX_CONTINUATIONS: usize = 80;

/// Reset streams whose late frames are ignored.
const REMEMBERED_RESETS: usize = 500;
/// Reading pauses while this much waits to be written, or this many events wait to be taken.
const MAX_CONTROL: usize = 64 * 1024;
const MAX_EVENTS: usize = 4096;

const KEEPALIVE_PING: [u8; 8] = [0x3b, 0x7c, 0xdb, 0x7a, 0x0b, 0x87, 0x16, 0xb4];
const SHUTDOWN_PING: [u8; 8] = [0x0b, 0x7b, 0xa2, 0xf0, 0x8b, 0x9b, 0xfe, 0x54];

/// What arrived, in order.
#[derive(Clone, PartialEq, Eq)]
pub enum Event {
    /// A new request.
    Request {
        /// Stream id.
        stream: u32,
        /// Its head.
        head: RequestHead,
        /// There is no body.
        end_stream: bool,
    },
    /// Body octets; give them back with [`Connection::release_capacity`] once used.
    Data {
        /// Stream id.
        stream: u32,
        /// The octets.
        data: Vec<u8>,
        /// The body ends here.
        end_stream: bool,
    },
    /// Trailers, which end the body.
    Trailers {
        /// Stream id.
        stream: u32,
        /// The fields.
        headers: HeaderMap,
    },
    /// The stream is gone, by the peer or for a fault of its; nothing more can be sent on it.
    Reset {
        /// Stream id.
        stream: u32,
        /// Why.
        reason: Reason,
    },
}

impl fmt::Debug for Event {
    /// Which stream and how much: bodies and values may hold user data.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request { stream, head, .. } => write!(f, "Request({stream}, {head:?})"),
            Self::Data { stream, data, .. } => write!(f, "Data({stream}, {} octets)", data.len()),
            Self::Trailers { stream, headers } => write!(f, "Trailers({stream}, {headers:?})"),
            Self::Reset { stream, reason } => write!(f, "Reset({stream}, {reason:?})"),
        }
    }
}

/// How far the response of a stream is.
#[derive(Debug)]
enum Outgoing {
    Head,
    Body,
    /// The end is queued behind the data.
    End(Option<HeaderMap>),
    Sent,
}

#[derive(Debug)]
struct Stream {
    /// The request has not ended.
    receiving: bool,
    outgoing: Outgoing,
    queued: VecDeque<u8>,
    send_window: i64,
    receive: Window,
    /// Body octets still owed by `content-length`.
    owed: Option<u64>,
    /// One empty data frame costs nothing.
    empty_allowance: bool,
    abandoned: bool,
}

/// A receive window: what the peer may still send, what the caller holds and what is not yet announced again.
#[derive(Debug, Clone, Copy)]
struct Window {
    open: u32,
    held: u32,
    released: u32,
}

impl Window {
    const fn new() -> Self {
        Self {
            open: RECEIVE_WINDOW,
            held: 0,
            released: 0,
        }
    }

    /// Charges a data frame; false when it does not fit.
    fn take(&mut self, octets: u32) -> bool {
        let Some(open) = self.open.checked_sub(octets) else {
            return false;
        };
        self.open = open;
        self.held = self.held.saturating_add(octets);
        true
    }

    /// Returns held octets to the peer's share.
    fn give(&mut self, octets: u32) {
        let octets = octets.min(self.held);
        self.held = self.held.saturating_sub(octets);
        self.released = self.released.saturating_add(octets);
    }

    /// What to announce now: everything released, once that is half of what the peer may still send.
    fn announce(&mut self) -> Option<u32> {
        if self.released == 0 || self.released < self.open / 2 {
            return None;
        }
        let increment = self.released;
        self.open = self.open.saturating_add(increment);
        self.released = 0;
        Some(increment)
    }
}

/// A header block being collected.
#[derive(Debug)]
struct Partial {
    stream: u32,
    block: Vec<u8>,
    end_stream: bool,
    self_dependency: bool,
    continuations: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Draining {
    No,
    /// The first `GOAWAY` is out and its ping not yet answered.
    Announced,
    /// Streams above this one are ignored.
    Last(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Life {
    Open,
    Closed,
    Failed(ConnectionError),
}

/// The server side of one HTTP/2 connection.
pub struct Connection {
    input: Vec<u8>,
    preface_seen: usize,
    window_announced: bool,
    awaiting_settings_ack: bool,
    control: Vec<u8>,
    events: VecDeque<Event>,
    streams: BTreeMap<u32, Stream>,
    /// The stream after which the next round of data frames starts.
    turn: u32,
    partial: Option<Partial>,
    decoder: Decoder,
    encoder: Encoder,
    next_stream: u32,
    last_processed: u32,
    send_window: i64,
    peer_window: u32,
    peer_frame: usize,
    receive: Window,
    /// Requests announced in `events` and not yet taken.
    untaken: BTreeSet<u32>,
    /// Those of them the peer has reset.
    untaken_reset: BTreeSet<u32>,
    reset_memory: VecDeque<u32>,
    local_resets: usize,
    empty_data: usize,
    small_data: usize,
    ping_outstanding: bool,
    peer_leaving: bool,
    draining: Draining,
    life: Life,
    frames_received: u64,
}

impl fmt::Debug for Connection {
    /// Counts only: the buffers and tables hold request bytes and credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("life", &self.life)
            .field("streams_open", &self.streams_open())
            .field("queued_bytes", &self.queued_bytes())
            .field("pending_events", &self.pending_events())
            .finish_non_exhaustive()
    }
}

impl Default for Connection {
    fn default() -> Self {
        Self::new()
    }
}

impl Connection {
    /// A connection that has its `SETTINGS` waiting to be written and expects the client preface.
    #[must_use]
    pub fn new() -> Self {
        let mut control = Vec::new();
        let mut settings = Vec::new();
        for (id, value) in [
            (3_u16, MAX_CONCURRENT_STREAMS),
            (4, usize::try_from(RECEIVE_WINDOW).unwrap_or(usize::MAX)),
            (5, frame::MAX_FRAME_SIZE),
            (6, MAX_HEADER_LIST),
        ] {
            settings.extend_from_slice(&id.to_be_bytes());
            settings.extend_from_slice(&u32::try_from(value).unwrap_or(u32::MAX).to_be_bytes());
        }
        write_frame(&mut control, frame::SETTINGS, 0, 0, &settings);
        Self {
            input: Vec::new(),
            preface_seen: 0,
            window_announced: false,
            awaiting_settings_ack: true,
            control,
            events: VecDeque::new(),
            streams: BTreeMap::new(),
            turn: 0,
            partial: None,
            decoder: Decoder::new(DEFAULT_TABLE_SIZE, MAX_HEADER_LIST),
            encoder: Encoder::new(),
            next_stream: 1,
            last_processed: 0,
            send_window: 65_535,
            peer_window: 65_535,
            peer_frame: frame::MAX_FRAME_SIZE,
            receive: Window::new(),
            untaken: BTreeSet::new(),
            untaken_reset: BTreeSet::new(),
            reset_memory: VecDeque::new(),
            local_resets: 0,
            empty_data: 0,
            small_data: 0,
            ping_outstanding: false,
            peer_leaving: false,
            draining: Draining::No,
            life: Life::Open,
            frames_received: 0,
        }
    }

    /// The next event.
    pub fn poll_event(&mut self) -> Option<Event> {
        let event = self.events.pop_front()?;
        match &event {
            Event::Request { stream, .. } => {
                self.untaken.remove(stream);
                self.untaken_reset.remove(stream);
            }
            Event::Data {
                data, end_stream, ..
            } => {
                if !*end_stream && !data.is_empty() {
                    let cost = recv::SMALL_DATA.saturating_sub(data.len());
                    self.small_data = self.small_data.saturating_sub(cost);
                }
            }
            Event::Trailers { .. } | Event::Reset { .. } => {}
        }
        Some(event)
    }

    /// Gives back `octets` of a stream's data events, which lets the peer send more.
    pub fn release_capacity(&mut self, stream: u32, octets: usize) {
        let octets = u32::try_from(octets).unwrap_or(u32::MAX);
        let Some(known) = self.streams.get_mut(&stream) else {
            return;
        };
        // no more than this stream holds, so one stream cannot open another's share
        let octets = octets.min(known.receive.held);
        known.receive.give(octets);
        self.receive.give(octets);
    }

    /// Queues the window updates that are due, the connection's first. Done at writing time, so that all that was
    /// released meanwhile goes in one.
    fn announce_windows(&mut self) {
        if let Some(increment) = self.receive.announce() {
            self.write_window_update(0, increment);
        }
        let due: Vec<(u32, u32)> = self
            .streams
            .iter_mut()
            .filter(|(_, stream)| stream.receiving)
            .filter_map(|(&id, stream)| stream.receive.announce().map(|increment| (id, increment)))
            .collect();
        for (stream, increment) in due {
            self.write_window_update(stream, increment);
        }
    }

    fn write_window_update(&mut self, stream: u32, increment: u32) {
        let payload = (increment & MAX_WINDOW).to_be_bytes();
        write_frame(&mut self.control, frame::WINDOW_UPDATE, 0, stream, &payload);
    }

    fn write_reset(&mut self, stream: u32, reason: Reason) {
        let payload = reason.0.to_be_bytes();
        write_frame(&mut self.control, frame::RST_STREAM, 0, stream, &payload);
    }

    fn write_goaway(&mut self, last: u32, reason: Reason, debug: &str) {
        let mut payload = last.to_be_bytes().to_vec();
        payload.extend_from_slice(&reason.0.to_be_bytes());
        payload.extend_from_slice(debug.as_bytes());
        write_frame(&mut self.control, frame::GOAWAY, 0, 0, &payload);
    }

    /// Takes a stream out, giving its share of the connection window back.
    fn remove(&mut self, stream: u32) -> Option<Stream> {
        let gone = self.streams.remove(&stream)?;
        self.receive.give(gone.receive.held);
        Some(gone)
    }

    /// Remembers a stream this side reset, so what the peer sent meanwhile is ignored.
    fn remember_reset(&mut self, stream: u32) {
        if self.reset_memory.len() >= REMEMBERED_RESETS {
            self.reset_memory.pop_front();
        }
        self.reset_memory.push_back(stream);
    }

    fn fail(&mut self, error: ConnectionError) {
        self.write_goaway(self.last_processed, error.reason(), error.debug_data());
        self.life = Life::Failed(error);
        self.drop_streams();
    }

    fn drop_streams(&mut self) {
        self.streams.clear();
        self.partial = None;
        self.input = Vec::new();
    }

    /// Ends the connection once a `GOAWAY` from either side has nothing left to wait for.
    fn close_if_done(&mut self) {
        if self.life != Life::Open || !self.streams.is_empty() {
            return;
        }
        if matches!(self.draining, Draining::Last(_)) {
            self.life = Life::Closed;
        } else if self.peer_leaving {
            self.write_goaway(self.last_processed, Reason::NO_ERROR, "");
            self.life = Life::Closed;
        }
    }

    /// Starts a graceful shutdown: a `GOAWAY` that still takes streams, then the last one once its ping is answered.
    pub fn shutdown(&mut self) {
        if self.life != Life::Open || self.draining != Draining::No {
            return;
        }
        self.write_goaway(MAX_WINDOW, Reason::NO_ERROR, "");
        write_frame(&mut self.control, frame::PING, 0, 0, &SHUTDOWN_PING);
        self.draining = Draining::Announced;
    }

    /// Queues the keepalive ping, if none is unanswered.
    pub fn send_ping(&mut self) {
        if self.life != Life::Open || self.ping_outstanding {
            return;
        }
        write_frame(&mut self.control, frame::PING, 0, 0, &KEEPALIVE_PING);
        self.ping_outstanding = true;
    }

    /// Whether a keepalive ping waits for its answer.
    #[must_use]
    pub const fn ping_outstanding(&self) -> bool {
        self.ping_outstanding
    }

    /// Gives the connection up because the caller's time for the ping answer ran out.
    pub fn on_ping_timeout(&mut self) {
        if self.life != Life::Open || !self.ping_outstanding {
            return;
        }
        self.write_goaway(self.last_processed, Reason::NO_ERROR, "");
        self.life = Life::Closed;
        self.drop_streams();
    }

    /// Whether the connection is over; write what is left, then close the socket.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.life != Life::Open
    }

    /// Streams that are open in either direction.
    #[must_use]
    pub fn streams_open(&self) -> usize {
        self.streams.len()
    }

    /// Octets waiting to be written.
    #[must_use]
    pub fn queued_bytes(&self) -> usize {
        self.streams
            .values()
            .fold(self.control.len(), |sum, stream| {
                sum.saturating_add(stream.queued.len())
            })
    }

    /// Events not yet taken.
    #[must_use]
    pub fn pending_events(&self) -> usize {
        self.events.len()
    }

    /// The sizes of both HPACK tables together.
    #[must_use]
    pub const fn dynamic_table_size(&self) -> usize {
        self.decoder
            .dynamic_table_size()
            .saturating_add(self.encoder.dynamic_table_size())
    }

    /// Frames received so far; a caller that pings an idle peer watches it.
    #[must_use]
    pub const fn frames_received(&self) -> u64 {
        self.frames_received
    }
}
