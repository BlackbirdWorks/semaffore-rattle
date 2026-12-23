//! The sending side.

use sr_http1::HeaderMap;

use super::{Connection, Life, Outgoing, Stream, MAX_STREAM_BUFFER};
use crate::error::SendError;
use crate::frame::{self, write_frame};
use crate::reason::Reason;
use crate::request::connection_specific;

/// One call of [`Connection::poll_write`] stops after about this many octets of body.
const WRITE_CHUNK: usize = 64 * 1024;

impl Connection {
    /// Queues the status and headers of a response; names are lowercased and HTTP/1.1 connection fields left out.
    ///
    /// # Errors
    /// [`SendError`] when the stream is gone or already has its head.
    pub fn send_response(
        &mut self,
        stream: u32,
        status: u16,
        headers: &HeaderMap,
        end_stream: bool,
    ) -> Result<(), SendError> {
        let known = self.streams.get_mut(&stream).ok_or(SendError::Closed)?;
        if !matches!(known.outgoing, Outgoing::Head) {
            return Err(SendError::State);
        }
        known.outgoing = Outgoing::Body;
        self.write_headers(stream, Some(status), headers, end_stream);
        if end_stream {
            self.sent(stream);
        }
        Ok(())
    }

    /// Queues `100 Continue`; nothing once the stream has its final head or is gone.
    pub fn send_continue(&mut self, stream: u32) {
        let waiting = self.streams.get(&stream);
        if waiting.is_some_and(|known| matches!(known.outgoing, Outgoing::Head)) {
            self.write_headers(stream, Some(100), &HeaderMap::new(), false);
        }
    }

    /// How many body octets [`Connection::send_data`] would take now.
    #[must_use]
    pub fn send_capacity(&self, stream: u32) -> usize {
        let Some(known) = self.streams.get(&stream) else {
            return 0;
        };
        if !matches!(known.outgoing, Outgoing::Body) {
            return 0;
        }
        let waiting = known.queued.len();
        let all_waiting = self
            .streams
            .values()
            .fold(0_usize, |sum, other| sum.saturating_add(other.queued.len()));
        let window = |window: i64| usize::try_from(window).unwrap_or(0);
        MAX_STREAM_BUFFER
            .saturating_sub(waiting)
            .min(window(known.send_window).saturating_sub(waiting))
            .min(window(self.send_window).saturating_sub(all_waiting))
    }

    /// Queues body octets and returns how many were taken: no more than the windows and the stream's buffer allow.
    /// The response ends only when all of `data` was taken and `end_stream` is set.
    ///
    /// # Errors
    /// [`SendError`] when the stream is gone or has no head yet or already has its end.
    pub fn send_data(
        &mut self,
        stream: u32,
        data: &[u8],
        end_stream: bool,
    ) -> Result<usize, SendError> {
        let count = self.send_capacity(stream).min(data.len());
        let known = self.streams.get_mut(&stream).ok_or(SendError::Closed)?;
        if !matches!(known.outgoing, Outgoing::Body) {
            return Err(SendError::State);
        }
        known.queued.extend(data.get(..count).unwrap_or_default());
        if end_stream && count == data.len() {
            known.outgoing = Outgoing::End(None);
        }
        Ok(count)
    }

    /// Ends the response with trailers, after the queued data.
    ///
    /// # Errors
    /// [`SendError`] as [`Connection::send_data`].
    pub fn send_trailers(&mut self, stream: u32, headers: &HeaderMap) -> Result<(), SendError> {
        let known = self.streams.get_mut(&stream).ok_or(SendError::Closed)?;
        if !matches!(known.outgoing, Outgoing::Body) {
            return Err(SendError::State);
        }
        known.outgoing = Outgoing::End(Some(headers.clone()));
        Ok(())
    }

    /// Cancels a stream and drops what was queued on it.
    pub fn reset(&mut self, stream: u32, reason: Reason) {
        if self.remove(stream).is_some() {
            self.write_reset(stream, reason);
            self.remember_reset(stream);
            self.close_if_done();
        }
    }

    /// Says the rest of the request is not wanted: the stream is reset with `NO_ERROR` once the response is out.
    pub fn abandon_request(&mut self, stream: u32) {
        if let Some(known) = self.streams.get_mut(&stream) {
            known.abandoned = true;
            if matches!(known.outgoing, Outgoing::Sent) {
                self.finish(stream);
            }
        }
    }

    /// The end of the response is in the output.
    fn sent(&mut self, stream: u32) {
        if let Some(known) = self.streams.get_mut(&stream) {
            known.outgoing = Outgoing::Sent;
            self.finish(stream);
        }
    }

    /// Takes a stream out once both directions are over.
    pub(super) fn finish(&mut self, stream: u32) {
        let Some(known) = self.streams.get(&stream) else {
            return;
        };
        if !matches!(known.outgoing, Outgoing::Sent) {
            return;
        }
        if !known.receiving {
            self.remove(stream);
        } else if known.abandoned {
            self.reset(stream, Reason::NO_ERROR);
        }
        self.close_if_done();
    }

    pub(super) fn write_too_large(&mut self, stream: u32) {
        self.write_headers(stream, Some(431), &HeaderMap::new(), true);
    }

    /// Encodes a header block into frames of the peer's size.
    fn write_headers(&mut self, stream: u32, status: Option<u16>, headers: &HeaderMap, end: bool) {
        let mut block = Vec::new();
        self.encoder.start_block(&mut block);
        if let Some(status) = status {
            let text = status.to_string();
            self.encoder.field(b":status", text.as_bytes(), &mut block);
        }
        for (name, value) in headers.iter() {
            let name = name.to_ascii_lowercase();
            if !connection_specific(name.as_bytes(), value) {
                self.encoder.field(name.as_bytes(), value, &mut block);
            }
        }
        let mut kind = frame::HEADERS;
        let mut flags = if end { frame::END_STREAM } else { 0 };
        let mut rest = block.as_slice();
        loop {
            let (part, after) = rest
                .split_at_checked(self.peer_frame)
                .unwrap_or((rest, &[]));
            if after.is_empty() {
                flags |= frame::END_HEADERS;
            }
            write_frame(&mut self.control, kind, flags, stream, part);
            if after.is_empty() {
                return;
            }
            (kind, flags, rest) = (frame::CONTINUATION, 0, after);
        }
    }

    /// Appends what is ready to be written and says whether there was anything.
    pub fn poll_write(&mut self, out: &mut Vec<u8>) -> bool {
        let before = out.len();
        if self.life == Life::Open {
            self.announce_windows();
        }
        out.append(&mut self.control);
        let limit = before.saturating_add(WRITE_CHUNK);
        while out.len() < limit {
            // streams take turns, one frame each
            let ready = |(_, stream): &(&u32, &Stream)| self.writable(stream);
            let next = self
                .streams
                .range(self.turn.saturating_add(1)..)
                .find(ready)
                .or_else(|| self.streams.iter().find(ready))
                .map(|(&id, _)| id);
            let Some(id) = next else {
                break;
            };
            self.turn = id;
            self.write_next(id, out);
            out.append(&mut self.control);
        }
        out.append(&mut self.control);
        self.close_if_done();
        out.append(&mut self.control);
        self.unwritten_resets.clear();
        out.len() > before
    }

    fn writable(&self, stream: &Stream) -> bool {
        if stream.queued.is_empty() {
            matches!(stream.outgoing, Outgoing::End(_))
        } else {
            stream.send_window > 0 && self.send_window > 0
        }
    }

    /// Writes one data frame of a stream, or the end that follows its data.
    fn write_next(&mut self, id: u32, out: &mut Vec<u8>) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.queued.is_empty() {
            let Outgoing::End(trailers) = std::mem::replace(&mut stream.outgoing, Outgoing::Sent)
            else {
                return;
            };
            match trailers {
                Some(trailers) => self.write_headers(id, None, &trailers, true),
                None => write_frame(out, frame::DATA, frame::END_STREAM, id, &[]),
            }
            self.sent(id);
            return;
        }
        let window = stream.send_window.min(self.send_window);
        let count = usize::try_from(window)
            .unwrap_or(0)
            .min(self.peer_frame)
            .min(stream.queued.len());
        let part: Vec<u8> = stream.queued.drain(..count).collect();
        let last = stream.queued.is_empty() && matches!(stream.outgoing, Outgoing::End(None));
        let flags = if last { frame::END_STREAM } else { 0 };
        write_frame(out, frame::DATA, flags, id, &part);
        let charged = i64::try_from(count).unwrap_or(i64::MAX);
        stream.send_window = stream.send_window.saturating_sub(charged);
        self.send_window = self.send_window.saturating_sub(charged);
        if last {
            self.sent(id);
        }
    }
}
