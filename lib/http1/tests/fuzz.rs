//! Mutated messages: the parsers return, keep their bounds and make progress.
#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use sr_http1::{Event, Limits, ParseError, RequestParser, ResponseParser};

const SEEDS: [&[u8]; 6] = [
    b"GET /a?b=c HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    b"POST /a HTTP/1.1\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\nhello",
    b"POST http://h:1/a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;x=1\r\nabc\r\n0\r\nT: 1\r\n\r\n",
    b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n0\r\n\r\n",
    b"HTTP/1.0 200 OK\r\n\r\nuntil close",
];

struct Xorshift(u64);

impl Xorshift {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % (bound.max(1) as u64)).unwrap()
    }
}

fn mutate(rng: &mut Xorshift, message: &mut Vec<u8>) {
    const MARKS: &[u8] = b"\r\n :;,0123456789abcdefxHTP/\0\t\xff";
    for _ in 0..=rng.below(5) {
        let at = rng.below(message.len());
        let byte = if rng.below(2) == 0 {
            MARKS[rng.below(MARKS.len())]
        } else {
            rng.below(256) as u8
        };
        match rng.below(4) {
            0 if !message.is_empty() => message[at] = byte,
            1 => message.insert(at, byte),
            2 if !message.is_empty() => {
                message.remove(at);
            }
            _ => {
                let again = message[at..].to_vec();
                message.extend_from_slice(&again[..again.len().min(40)]);
            }
        }
    }
}

type Step<'a> = Result<(usize, Option<usize>, bool), ParseError>;

fn run<'a>(message: &'a [u8], piece: usize, mut feed: impl FnMut(&'a [u8]) -> Step<'a>) {
    let mut body = 0;
    let mut turns = 0;
    for mut rest in message.chunks(piece) {
        loop {
            turns += 1;
            assert!(turns <= 3 * message.len() + 16, "no progress");
            let Ok((used, data, done)) = feed(rest) else {
                return;
            };
            body += data.unwrap_or(0);
            assert!(body <= message.len().min(64), "the body is bounded");
            rest = &rest[used..];
            if done {
                return;
            }
            if rest.is_empty() && data.is_none() {
                break;
            }
        }
    }
}

fn step<'a, H>((used, event): (usize, Option<Event<'a, H>>)) -> (usize, Option<usize>, bool) {
    match event {
        Some(Event::Data(data)) => (used, Some(data.len()), false),
        Some(Event::End(_)) => (used, Some(0), true),
        Some(Event::Head(_)) => (used, Some(0), false),
        None => (used, None, false),
    }
}

#[test]
fn mutated_messages_never_panic() {
    let limits = Limits::new(256, 64)
        .with_max_headers(8)
        .with_max_chunk_extensions(16)
        .with_max_trailers(32)
        .with_max_interim(2);
    let mut rng = Xorshift(0x9e37_79b9_7f4a_7c15);
    for turn in 0..200_000_usize {
        let mut message = SEEDS[turn % SEEDS.len()].to_vec();
        mutate(&mut rng, &mut message);
        let piece = 1 + rng.below(message.len() + 1);
        let mut server = RequestParser::new(limits);
        run(&message, piece, |input| server.feed(input).map(step));
        let _ = server.eof();
        let mut client = ResponseParser::new(limits, "GET");
        run(&message, piece, |input| client.feed(input).map(step));
        let _ = client.eof();
    }
}
