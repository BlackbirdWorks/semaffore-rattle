//! A scripted client: builds frames, feeds a connection and renders what comes out.
#![allow(dead_code)]

use sr_h2::frame::{write_frame, Head, PREFACE};
use sr_h2::{Connection, Event, HeaderMap};

pub const GET: &[u8] = b"\x82\x86\x84\x01\x01x";
pub const POST: &[u8] = b"\x83\x86\x84\x01\x01x";

pub fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    write_frame(&mut out, kind, flags, stream, payload);
    out
}

pub fn headers(stream: u32, flags: u8, block: &[u8]) -> Vec<u8> {
    frame(1, flags, stream, block)
}

pub fn get(stream: u32) -> Vec<u8> {
    headers(stream, 5, GET)
}

/// A request that stays open for a body.
pub fn open(stream: u32) -> Vec<u8> {
    headers(stream, 4, POST)
}

pub fn data(stream: u32, flags: u8, payload: &[u8]) -> Vec<u8> {
    frame(0, flags, stream, payload)
}

pub fn rst(stream: u32) -> Vec<u8> {
    frame(3, 0, stream, &8_u32.to_be_bytes())
}

pub fn settings(id: u16, value: u32) -> Vec<u8> {
    let mut payload = id.to_be_bytes().to_vec();
    payload.extend_from_slice(&value.to_be_bytes());
    frame(4, 0, 0, &payload)
}

pub fn window_update(stream: u32, increment: u32) -> Vec<u8> {
    frame(8, 0, stream, &increment.to_be_bytes())
}

/// A literal field without indexing; name and value under 127 octets.
pub fn literal(name: &[u8], value: &[u8]) -> Vec<u8> {
    let mut out = vec![0, name.len() as u8];
    out.extend_from_slice(name);
    out.push(value.len() as u8);
    out.extend_from_slice(value);
    out
}

pub fn with(base: &[u8], name: &[u8], value: &[u8]) -> Vec<u8> {
    let mut block = base.to_vec();
    block.extend(literal(name, value));
    block
}

/// `length kind flags stream payload` of each frame written.
pub fn frames(mut bytes: &[u8]) -> Vec<(Head, Vec<u8>)> {
    let mut out = Vec::new();
    while let Some(head) = bytes.get(..9) {
        let head = Head::parse(head.try_into().unwrap_or([0; 9]));
        let end = 9 + head.length;
        out.push((head, bytes[9..end].to_vec()));
        bytes = &bytes[end..];
    }
    out
}

/// One word per frame, such as `RST(1,7)` or `GOAWAY(3,0)`.
pub fn render(bytes: &[u8]) -> String {
    let word = |p: &[u8], at: usize| u32::from_be_bytes(p[at..at + 4].try_into().unwrap_or([0; 4]));
    frames(bytes)
        .iter()
        .map(|(head, p)| {
            let (s, f) = (head.stream, head.flags);
            let end = if f & 1 == 1 { ",end" } else { "" };
            match head.kind {
                0 => format!("DATA({s},{}{end})", p.len()),
                1 => format!("HEADERS({s}{end})"),
                3 => format!("RST({s},{})", word(p, 0)),
                4 if f == 1 => "ACK".into(),
                4 => "SETTINGS".into(),
                6 => format!("PING({f})"),
                7 => format!("GOAWAY({},{})", word(p, 0), word(p, 4)),
                8 => format!("WINUP({s},{})", word(p, 0)),
                9 => format!("CONT({s})"),
                other => format!("?{other}"),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn written(connection: &mut Connection) -> Vec<u8> {
    let mut out = Vec::new();
    while connection.poll_write(&mut out) {}
    out
}

pub fn events(connection: &mut Connection) -> Vec<Event> {
    std::iter::from_fn(|| connection.poll_event()).collect()
}

/// A connection after preface and settings in both directions, with nothing left to write.
pub fn connected() -> Connection {
    let mut connection = Connection::new();
    let mut hello = PREFACE.to_vec();
    hello.extend(frame(4, 0, 0, b""));
    hello.extend(frame(4, 1, 0, b""));
    connection.feed(&hello).ok();
    written(&mut connection);
    connection
}

/// Feeds everything, draining the output whenever the connection pushes back.
pub fn feed_all(connection: &mut Connection, mut bytes: &[u8], output: &mut Vec<u8>) -> bool {
    loop {
        let Ok(used) = connection.feed(bytes) else {
            output.extend(written(connection));
            return false;
        };
        bytes = &bytes[used..];
        if bytes.is_empty() {
            return true;
        }
        output.extend(written(connection));
    }
}

pub fn ok_headers() -> HeaderMap {
    let mut map = HeaderMap::new();
    map.append("Content-Type", "application/json").ok();
    map.append("Connection", "close").ok();
    map
}
