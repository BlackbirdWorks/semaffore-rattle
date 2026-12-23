//! The receiving side.

use super::{
    Connection, Draining, Event, Life, Outgoing, Partial, Stream, Window, MAX_CONCURRENT_STREAMS,
    MAX_CONTINUATIONS, MAX_CONTROL, MAX_EVENTS, MAX_LOCAL_RESETS, MAX_PENDING_RESETS,
    RECEIVE_WINDOW, SHUTDOWN_PING,
};
use crate::error::ConnectionError;
use crate::frame::{self, write_frame, Frame, FrameError, Head, Setting, MAX_WINDOW};
use crate::hpack::{Block, HpackError};
use crate::reason::Reason;
use crate::request::Message;

/// Non-final data frames under this size cost the difference from a budget.
pub(super) const SMALL_DATA: usize = 256;
const SMALL_DATA_BUDGET: usize = 512 * 1024;
const MAX_EMPTY_DATA: usize = 100;

type Outcome = Result<(), ConnectionError>;

/// What a stream id that has no stream stands for.
enum Gone {
    Idle,
    /// Reset by this side, the reset not yet written.
    ResetByUs,
    /// Reset by this side and told: as closed as a finished one, save that its data is not counted.
    ResetSent,
    Finished,
}

impl Connection {
    /// Takes octets from the peer and returns how many it used. It uses fewer than all when output or events pile up:
    /// write and take them, then give it the rest.
    ///
    /// # Errors
    /// [`ConnectionError`] when the connection must end; the same one from then on.
    pub fn feed(&mut self, input: &[u8]) -> Result<usize, ConnectionError> {
        let mut rest = input;
        loop {
            match self.life {
                Life::Failed(error) => return Err(error),
                Life::Closed => return Ok(input.len()),
                Life::Open => {}
            }
            if rest.is_empty()
                || self.control.len() >= MAX_CONTROL
                || self.events.len() >= MAX_EVENTS
            {
                return Ok(input.len().saturating_sub(rest.len()));
            }
            if let Err(error) = self.step(&mut rest) {
                self.fail(error);
                return Err(error);
            }
            self.close_if_done();
        }
    }

    /// Moves octets of the preface or of one frame into the buffer and handles what is whole.
    fn step(&mut self, rest: &mut &[u8]) -> Outcome {
        if let Some(wanted) = frame::PREFACE
            .get(self.preface_seen..)
            .filter(|w| !w.is_empty())
        {
            let count = wanted.len().min(rest.len());
            let (got, after) = rest.split_at_checked(count).unwrap_or_default();
            if wanted.get(..count) != Some(got) {
                return Err(ConnectionError::Protocol);
            }
            self.preface_seen = self.preface_seen.saturating_add(count);
            *rest = after;
            return Ok(());
        }
        if !self.fill(rest, frame::HEAD_LEN) {
            return Ok(());
        }
        let Some(&bytes) = self.input.first_chunk::<{ frame::HEAD_LEN }>() else {
            return Ok(());
        };
        let head = Head::parse(bytes);
        if head.length > frame::MAX_FRAME_SIZE {
            return Err(ConnectionError::FrameSize);
        }
        if !self.fill(rest, frame::HEAD_LEN.saturating_add(head.length)) {
            return Ok(());
        }
        let mut whole = std::mem::take(&mut self.input);
        let payload = whole.get(frame::HEAD_LEN..).unwrap_or_default();
        let outcome = self.frame(head, payload);
        whole.clear();
        self.input = whole;
        outcome?;
        self.frames_received = self.frames_received.saturating_add(1);
        if !self.window_announced {
            self.window_announced = true;
            self.write_window_update(0, RECEIVE_WINDOW.saturating_sub(65_535));
        }
        Ok(())
    }

    /// Whether the buffer now holds `length` octets.
    fn fill(&mut self, rest: &mut &[u8], length: usize) -> bool {
        let count = length.saturating_sub(self.input.len()).min(rest.len());
        let (got, after) = rest.split_at_checked(count).unwrap_or_default();
        self.input.extend_from_slice(got);
        *rest = after;
        self.input.len() >= length
    }

    fn frame(&mut self, head: Head, payload: &[u8]) -> Outcome {
        if self.partial.is_some() && head.kind != frame::CONTINUATION {
            return Err(ConnectionError::Protocol);
        }
        match frame::parse(head, payload) {
            Err(FrameError::Connection(_)) => Err(ConnectionError::Protocol),
            Err(FrameError::Stream(stream, reason)) => self.fault(stream, reason),
            Ok(Frame::Data {
                stream,
                payload,
                flow,
                end_stream,
            }) => self.data(stream, payload, flow, end_stream),
            Ok(Frame::Headers {
                stream,
                fragment,
                end_stream,
                end_headers,
                self_dependency,
            }) => {
                let partial = Partial {
                    stream,
                    block: fragment.to_vec(),
                    end_stream,
                    self_dependency,
                    continuations: 0,
                };
                if end_headers {
                    self.block(partial)
                } else {
                    self.partial = Some(partial);
                    Ok(())
                }
            }
            Ok(Frame::Continuation {
                stream,
                fragment,
                end_headers,
            }) => self.continuation(stream, fragment, end_headers),
            Ok(Frame::Reset { stream, reason }) => self.reset_by_peer(stream, reason),
            Ok(Frame::Settings(settings)) => self.settings(&settings),
            Ok(Frame::SettingsAck) => {
                if !std::mem::take(&mut self.awaiting_settings_ack) {
                    return Err(ConnectionError::Protocol);
                }
                Ok(())
            }
            Ok(Frame::Ping { ack, payload }) => {
                self.ping(ack, payload);
                Ok(())
            }
            Ok(Frame::GoAway { .. }) => {
                self.peer_leaving = true;
                Ok(())
            }
            Ok(Frame::WindowUpdate { stream, increment }) => self.window_update(stream, increment),
            Ok(Frame::Ignored) => Ok(()),
        }
    }

    fn continuation(&mut self, stream: u32, fragment: &[u8], end_headers: bool) -> Outcome {
        let mut partial = self
            .partial
            .take()
            .filter(|partial| partial.stream == stream)
            .ok_or(ConnectionError::Protocol)?;
        // the frame count bounds the block: at most 82 frames of 16 KiB
        partial.block.extend_from_slice(fragment);
        if end_headers {
            return self.block(partial);
        }
        partial.continuations = partial.continuations.saturating_add(1);
        if partial.continuations > MAX_CONTINUATIONS {
            return Err(ConnectionError::TooManyContinuations);
        }
        self.partial = Some(partial);
        Ok(())
    }

    fn gone(&self, stream: u32) -> Gone {
        if stream.is_multiple_of(2) || stream >= self.next_stream {
            Gone::Idle
        } else if self.unwritten_resets.contains(&stream) {
            Gone::ResetByUs
        } else if self.reset_memory.contains(&stream) {
            Gone::ResetSent
        } else {
            Gone::Finished
        }
    }

    /// Whether a stream is one the last `GOAWAY` turned away.
    fn turned_away(&self, stream: u32) -> bool {
        matches!(self.draining, Draining::Last(last) if stream > last)
    }

    /// Resets a stream for a fault, which is counted.
    fn fault(&mut self, stream: u32, reason: Reason) -> Outcome {
        if self.local_resets >= MAX_LOCAL_RESETS {
            return Err(ConnectionError::TooManyInternalResets);
        }
        self.local_resets = self.local_resets.saturating_add(1);
        if stream % 2 == 1 && stream >= self.next_stream {
            self.next_stream = stream.saturating_add(2);
        }
        if self.remove(stream).is_some() {
            self.events.push_back(Event::Reset { stream, reason });
        }
        self.write_reset(stream, reason);
        self.remember_reset(stream);
        Ok(())
    }

    fn block(&mut self, partial: Partial) -> Outcome {
        let decoded = self
            .decoder
            .decode(&partial.block)
            .map_err(|error| match error {
                HpackError::ListTooLarge => ConnectionError::HeaderListTooLarge,
                HpackError::Index
                | HpackError::Integer
                | HpackError::Truncated
                | HpackError::Huffman
                | HpackError::TableSize => ConnectionError::Protocol,
            })?;
        let Block { fields, over_size } = decoded;
        let message = Message::read(fields).map_err(|_| ConnectionError::Protocol)?;
        let stream = partial.stream;
        if self.streams.contains_key(&stream) {
            return self.trailers(&partial, message, over_size);
        }
        if self.turned_away(stream) {
            return Ok(());
        }
        match self.gone(stream) {
            Gone::Idle if stream % 2 == 1 => {}
            Gone::ResetByUs => return Ok(()),
            Gone::Idle | Gone::ResetSent | Gone::Finished => return Err(ConnectionError::Protocol),
        }
        if message.malformed || partial.self_dependency {
            return self.fault(stream, Reason::PROTOCOL_ERROR);
        }
        self.next_stream = stream.saturating_add(2);
        if self.streams.len() >= MAX_CONCURRENT_STREAMS {
            return self.fault(stream, Reason::REFUSED_STREAM);
        }
        self.last_processed = stream;
        self.open(stream, message, partial.end_stream, over_size)
    }

    fn open(&mut self, stream: u32, message: Message, end: bool, over_size: bool) -> Outcome {
        let Ok(owed) = content_length(&message) else {
            return self.fault(stream, Reason::PROTOCOL_ERROR);
        };
        if end && owed.is_some_and(|owed| owed > 0) {
            return self.fault(stream, Reason::PROTOCOL_ERROR);
        }
        if over_size {
            self.write_too_large(stream);
            if !end {
                self.write_reset(stream, Reason::PROTOCOL_ERROR);
                self.remember_reset(stream);
            }
            return Ok(());
        }
        let Some(head) = message.into_request() else {
            return self.fault(stream, Reason::PROTOCOL_ERROR);
        };
        self.streams.insert(
            stream,
            Stream {
                receiving: !end,
                outgoing: Outgoing::Head,
                queued: std::collections::VecDeque::new(),
                send_window: i64::from(self.peer_window),
                receive: Window::new(),
                owed,
                empty_allowance: true,
                abandoned: false,
            },
        );
        self.untaken.insert(stream);
        self.events.push_back(Event::Request {
            stream,
            head,
            end_stream: end,
        });
        Ok(())
    }

    fn trailers(&mut self, partial: &Partial, message: Message, over_size: bool) -> Outcome {
        let stream = partial.stream;
        let Some(known) = self.streams.get_mut(&stream) else {
            return Ok(());
        };
        if !known.receiving {
            return Err(ConnectionError::Protocol);
        }
        let short = known.owed.is_some_and(|owed| owed > 0);
        if !partial.end_stream || message.malformed || partial.self_dependency || over_size || short
        {
            return self.fault(stream, Reason::PROTOCOL_ERROR);
        }
        known.receiving = false;
        self.events.push_back(Event::Trailers {
            stream,
            headers: message.headers,
        });
        self.finish(stream);
        Ok(())
    }

    fn data(&mut self, stream: u32, payload: &[u8], flow: u32, end: bool) -> Outcome {
        if !self.streams.contains_key(&stream) {
            return self.stray_data(stream, payload.len(), flow, end);
        }
        if !self.receive.take(flow) {
            return Err(ConnectionError::FlowControl);
        }
        let Some(known) = self.streams.get_mut(&stream) else {
            return Ok(());
        };
        if !known.receiving {
            return Err(ConnectionError::Protocol);
        }
        let fits = known.receive.take(flow);
        let length = u64::try_from(payload.len()).unwrap_or(u64::MAX);
        let owed = known.owed.map(|owed| owed.checked_sub(length));
        let wrong_length = owed.is_some_and(|left| left.is_none_or(|left| end && left > 0));
        if !fits || wrong_length {
            self.receive.give(flow);
            let reason = if fits {
                Reason::PROTOCOL_ERROR
            } else {
                Reason::FLOW_CONTROL_ERROR
            };
            return self.fault(stream, reason);
        }
        known.owed = owed.flatten();
        known.receiving = !end;
        let silent = payload.is_empty() && !end;
        let free = silent && std::mem::take(&mut known.empty_allowance);
        known.empty_allowance |= !payload.is_empty();
        // padding is never seen by the caller, so it is given back here
        let data = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        self.release_capacity(
            stream,
            usize::try_from(flow.saturating_sub(data)).unwrap_or(0),
        );
        if !end && !free {
            self.charge(payload.len())?;
        }
        if !silent {
            self.events.push_back(Event::Data {
                stream,
                data: payload.to_vec(),
                end_stream: end,
            });
        }
        if end {
            self.finish(stream);
        }
        Ok(())
    }

    /// Data for a stream that is not there: it still counts against the connection.
    fn stray_data(&mut self, stream: u32, length: usize, flow: u32, end: bool) -> Outcome {
        let kind = self.gone(stream);
        if matches!(kind, Gone::Idle) && !self.turned_away(stream) {
            return Err(ConnectionError::Protocol);
        }
        if !self.receive.take(flow) {
            return Err(ConnectionError::FlowControl);
        }
        self.receive.give(flow);
        if !end {
            self.charge(length)?;
        }
        match kind {
            Gone::Finished => self.fault(stream, Reason::STREAM_CLOSED),
            // not a fault of ours to count: an upload answered early goes on until the peer reads the reset
            Gone::ResetSent => {
                self.write_reset(stream, Reason::STREAM_CLOSED);
                Ok(())
            }
            Gone::Idle | Gone::ResetByUs => Ok(()),
        }
    }

    /// The cost of a non-final data frame.
    fn charge(&mut self, length: usize) -> Outcome {
        if length == 0 {
            self.empty_data = self.empty_data.saturating_add(1);
            if self.empty_data > MAX_EMPTY_DATA {
                return Err(ConnectionError::TooManyDataFrames);
            }
        } else if length < SMALL_DATA {
            let cost = SMALL_DATA.saturating_sub(length);
            self.small_data = self.small_data.saturating_add(cost);
            if self.small_data > SMALL_DATA_BUDGET {
                return Err(ConnectionError::TooManyDataFrames);
            }
        } else {
            let earned = length.saturating_sub(SMALL_DATA);
            self.small_data = self.small_data.saturating_sub(earned);
        }
        Ok(())
    }

    fn reset_by_peer(&mut self, stream: u32, reason: Reason) -> Outcome {
        if !self.streams.contains_key(&stream) {
            return match self.gone(stream) {
                Gone::Idle if !self.turned_away(stream) => Err(ConnectionError::Protocol),
                Gone::Idle | Gone::ResetByUs | Gone::ResetSent | Gone::Finished => Ok(()),
            };
        }
        if self.untaken.contains(&stream) {
            if self.untaken_reset.len() >= MAX_PENDING_RESETS {
                return Err(ConnectionError::TooManyResets);
            }
            self.untaken_reset.insert(stream);
        }
        self.remove(stream);
        self.events.push_back(Event::Reset { stream, reason });
        Ok(())
    }

    fn settings(&mut self, settings: &[Setting]) -> Outcome {
        for setting in settings {
            match *setting {
                Setting::HeaderTableSize(size) => {
                    let size = usize::try_from(size).unwrap_or(usize::MAX);
                    self.encoder.set_max_table_size(size);
                }
                Setting::MaxFrameSize(size) => {
                    self.peer_frame = usize::try_from(size).unwrap_or(frame::MAX_FRAME_SIZE);
                }
                Setting::InitialWindowSize(size) => {
                    let change = i64::from(size).saturating_sub(i64::from(self.peer_window));
                    self.peer_window = size;
                    for stream in self.streams.values_mut() {
                        stream.send_window = stream.send_window.saturating_add(change);
                        if stream.send_window > i64::from(MAX_WINDOW) {
                            return Err(ConnectionError::FlowControl);
                        }
                    }
                }
            }
        }
        write_frame(&mut self.control, frame::SETTINGS, frame::ACK, 0, &[]);
        Ok(())
    }

    fn ping(&mut self, ack: bool, payload: [u8; 8]) {
        if !ack {
            write_frame(&mut self.control, frame::PING, frame::ACK, 0, &payload);
        } else if payload == SHUTDOWN_PING && self.draining == Draining::Announced {
            self.write_goaway(self.last_processed, Reason::NO_ERROR, "");
            self.draining = Draining::Last(self.last_processed);
        }
    }

    fn window_update(&mut self, stream: u32, increment: u32) -> Outcome {
        let increment = i64::from(increment);
        if stream == 0 {
            self.send_window = self.send_window.saturating_add(increment);
            return if self.send_window > i64::from(MAX_WINDOW) {
                Err(ConnectionError::FlowControl)
            } else {
                Ok(())
            };
        }
        let Some(known) = self.streams.get_mut(&stream) else {
            return match self.gone(stream) {
                Gone::Idle if !self.turned_away(stream) => Err(ConnectionError::Protocol),
                Gone::Idle | Gone::ResetByUs | Gone::ResetSent | Gone::Finished => Ok(()),
            };
        };
        known.send_window = known.send_window.saturating_add(increment);
        if known.send_window > i64::from(MAX_WINDOW) {
            return self.fault(stream, Reason::FLOW_CONTROL_ERROR);
        }
        Ok(())
    }
}

/// The one length all `content-length` fields agree on.
fn content_length(message: &Message) -> Result<Option<u64>, ()> {
    let mut known = None;
    for value in message.headers.get_all("content-length") {
        if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
            return Err(());
        }
        let length = std::str::from_utf8(value)
            .ok()
            .and_then(|text| text.parse::<u64>().ok())
            .ok_or(())?;
        if known.is_some_and(|known| known != length) {
            return Err(());
        }
        known = Some(length);
    }
    Ok(known)
}
