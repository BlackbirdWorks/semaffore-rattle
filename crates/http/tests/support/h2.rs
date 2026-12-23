//! A scripted HTTP/2 client over a blocking stream: frames by hand, header blocks by `sr-h2`'s HPACK.

use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};

use sr_h2::frame::{write_frame, Head, HEAD_LEN, PREFACE};
use sr_h2::hpack::{Decoder, Encoder};

pub const DATA: u8 = 0;
pub const HEADERS: u8 = 1;
pub const RST: u8 = 3;
pub const SETTINGS: u8 = 4;
pub const PING: u8 = 6;
pub const GOAWAY: u8 = 7;
pub const WINDOW_UPDATE: u8 = 8;
pub const CONTINUATION: u8 = 9;

pub const INITIAL_WINDOW: u16 = 4;

/// What a stream was answered.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Answer {
    pub status: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub ended: bool,
}

pub struct H2<S> {
    pub io: S,
    encoder: Encoder,
    decoder: Decoder,
}

impl<S: Read + Write> H2<S> {
    /// A client over `io` of which the preface is already sent.
    pub fn resume(io: S) -> Self {
        Self {
            io,
            encoder: Encoder::new(),
            decoder: Decoder::new(4096, 1 << 22),
        }
    }

    /// Sends the preface with `settings` and reads until the server has acknowledged them.
    pub fn start(io: S, settings: &[(u16, u32)]) -> Self {
        let mut client = Self {
            io,
            encoder: Encoder::new(),
            decoder: Decoder::new(4096, 1 << 22),
        };
        let mut payload = Vec::new();
        for (id, value) in settings {
            payload.extend_from_slice(&id.to_be_bytes());
            payload.extend_from_slice(&value.to_be_bytes());
        }
        let mut hello = PREFACE.to_vec();
        write_frame(&mut hello, SETTINGS, 0, 0, &payload);
        write_frame(&mut hello, SETTINGS, 1, 0, &[]);
        client.send(&hello);
        loop {
            let (head, _) = client.frame().expect("the server's settings");
            if head.kind == SETTINGS && head.flags == 1 {
                return client;
            }
        }
    }

    pub fn send(&mut self, bytes: &[u8]) {
        self.io.write_all(bytes).expect("send");
        self.io.flush().expect("flush");
    }

    pub fn put(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        let mut out = Vec::new();
        write_frame(&mut out, kind, flags, stream, payload);
        self.send(&out);
    }

    /// The header frame of a request.
    pub fn head(
        &mut self,
        stream: u32,
        method: &str,
        path: &str,
        more: &[(&str, &str)],
        end: bool,
    ) -> Vec<u8> {
        let mut block = Vec::new();
        self.encoder.start_block(&mut block);
        let pseudo = [(":method", method), (":scheme", "http"), (":path", path)];
        for (name, value) in pseudo.iter().chain(more) {
            self.encoder
                .field(name.as_bytes(), value.as_bytes(), &mut block);
        }
        let mut out = Vec::new();
        let mut rest = block.as_slice();
        let mut kind = HEADERS;
        let mut flags = u8::from(end);
        loop {
            let (part, after) = rest.split_at(rest.len().min(16_384));
            if after.is_empty() {
                flags |= 4;
            }
            write_frame(&mut out, kind, flags, stream, part);
            if after.is_empty() {
                return out;
            }
            (kind, flags, rest) = (CONTINUATION, 0, after);
        }
    }

    pub fn request(&mut self, stream: u32, method: &str, path: &str, end: bool) {
        let head = self.head(stream, method, path, &[], end);
        self.send(&head);
    }

    pub fn get(&mut self, stream: u32, path: &str) {
        self.request(stream, "GET", path, true);
    }

    pub fn data(&mut self, stream: u32, body: &[u8], end: bool) {
        self.put(DATA, u8::from(end), stream, body);
    }

    pub fn window(&mut self, stream: u32, increment: u32) {
        self.put(WINDOW_UPDATE, 0, stream, &increment.to_be_bytes());
    }

    pub fn reset(&mut self, stream: u32) {
        self.put(RST, 0, stream, &8_u32.to_be_bytes());
    }

    /// The next frame; none once the connection has ended.
    pub fn frame(&mut self) -> Option<(Head, Vec<u8>)> {
        let mut head = [0; HEAD_LEN];
        if let Err(error) = self.io.read_exact(&mut head) {
            assert!(
                matches!(
                    error.kind(),
                    ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                ),
                "{error}"
            );
            return None;
        }
        let head = Head::parse(head);
        let mut payload = vec![0; head.length];
        self.io.read_exact(&mut payload).expect("payload");
        Some((head, payload))
    }

    /// The next frame as a word, past settings and window updates; header blocks are decoded.
    pub fn word(&mut self) -> Option<String> {
        loop {
            let (head, payload) = self.frame()?;
            if head.kind == HEADERS {
                self.decoder.decode(&payload).expect("block");
            }
            if head.kind != SETTINGS && head.kind != WINDOW_UPDATE {
                return Some(word(head, &payload));
            }
        }
    }

    /// The status of the next header block, past settings and window updates.
    pub fn status_of(&mut self, stream: u32) -> String {
        loop {
            let (head, payload) = self.frame().expect("a header block");
            if head.kind == HEADERS {
                assert_eq!(head.stream, stream);
                let fields = self.decoder.decode(&payload).expect("block").fields;
                let status = fields.iter().find(|field| field.name == b":status");
                return String::from_utf8(status.expect("status").value.clone()).expect("value");
            }
        }
    }

    /// Every word until the connection ends.
    pub fn rest(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.word()).collect()
    }

    /// A ping of this side, answered: what the server had to say before it has arrived.
    pub fn round_trip(&mut self) {
        self.put(PING, 0, 0, b"roundtr!");
        assert_eq!(self.word().as_deref(), Some("PING(ack)"));
    }

    /// Reads until `count` streams are answered to their ends.
    pub fn answers(&mut self, count: usize) -> BTreeMap<u32, Answer> {
        let mut answers: BTreeMap<u32, Answer> = BTreeMap::new();
        while answers.values().filter(|answer| answer.ended).count() < count {
            let (head, payload) = self.frame().expect("an answer");
            match head.kind {
                HEADERS => {
                    let answer = answers.entry(head.stream).or_default();
                    for field in self.decoder.decode(&payload).expect("block").fields {
                        let name = String::from_utf8(field.name).expect("name");
                        let value = String::from_utf8(field.value).expect("value");
                        if name == ":status" {
                            answer.status = value;
                        } else {
                            answer.headers.insert(name, value);
                        }
                    }
                    answer.ended = head.flags & 1 == 1;
                }
                DATA => {
                    let answer = answers.entry(head.stream).or_default();
                    answer.body.extend_from_slice(&payload);
                    answer.ended = head.flags & 1 == 1;
                }
                SETTINGS | WINDOW_UPDATE => {}
                _ => panic!("{}", word(head, &payload)),
            }
        }
        answers
    }
}

fn number(payload: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(payload[at..at + 4].try_into().expect("four octets"))
}

fn word(head: Head, payload: &[u8]) -> String {
    let (stream, end) = (head.stream, if head.flags & 1 == 1 { ",end" } else { "" });
    match head.kind {
        DATA => format!("DATA({stream},{}{end})", payload.len()),
        HEADERS => format!("HEADERS({stream}{end})"),
        RST => format!("RST({stream},{})", number(payload, 0)),
        PING if head.flags == 1 => "PING(ack)".to_owned(),
        PING => "PING".to_owned(),
        GOAWAY => format!("GOAWAY({},{})", number(payload, 0), number(payload, 4)),
        other => format!("?{other}"),
    }
}

/// The kinds of the whole frames in `bytes`.
pub fn kinds(mut bytes: &[u8]) -> Vec<u8> {
    let mut found = Vec::new();
    while let Some((&[a, b, c, kind, ..], rest)) = bytes.split_first_chunk::<HEAD_LEN>() {
        let length = usize::from(a) << 16 | usize::from(b) << 8 | usize::from(c);
        found.push(kind);
        bytes = rest.get(length..).unwrap_or_default();
    }
    found
}
