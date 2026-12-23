//! The limits against hostile peers, and mutated conversations.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use common::*;
use sr_h2::{ConnectionError, Event};

/// What the last of `count` repetitions led to, the events left unread.
fn flood(count: u32, each: impl Fn(u32) -> Vec<u8>) -> Option<ConnectionError> {
    let mut connection = connected();
    let bytes: Vec<u8> = (0..count).flat_map(each).collect();
    let mut out = Vec::new();
    feed_all(&mut connection, &bytes, &mut out);
    connection.feed(b"").err()
}

fn continuation_flood(count: u32) -> Vec<u8> {
    let mut bytes = headers(1, 1, GET);
    for _ in 0..count {
        bytes.extend(frame(9, 0, 1, b""));
    }
    bytes.extend(frame(9, 4, 1, b""));
    bytes
}

#[test]
fn each_limit_allows_its_bound_and_refuses_one_more() {
    let id = |n: u32| 2 * n + 1;
    let bad = move |n: u32| headers(id(n), 5, &with(GET, b"connection", b"x"));
    type Flood = Box<dyn Fn(u32) -> Vec<u8>>;
    let cases: Vec<(&str, u32, ConnectionError, Flood)> = vec![
        (
            "rapid reset",
            20,
            ConnectionError::TooManyResets,
            Box::new(move |n| {
                (0..n)
                    .flat_map(|i| [get(id(i)), rst(id(i))].concat())
                    .collect()
            }),
        ),
        (
            "local error resets",
            1024,
            ConnectionError::TooManyInternalResets,
            Box::new(move |n| (0..n).flat_map(bad).collect()),
        ),
        (
            "refused streams",
            1024,
            ConnectionError::TooManyInternalResets,
            Box::new(move |n| (0..250 + n).flat_map(|i| get(id(i))).collect()),
        ),
        (
            "continuation",
            80,
            ConnectionError::TooManyContinuations,
            Box::new(continuation_flood),
        ),
        (
            "empty data, the first one free",
            101,
            ConnectionError::TooManyDataFrames,
            Box::new(|n| {
                (0..n).fold(open(1), |mut all, _| {
                    all.extend(data(1, 0, b""));
                    all
                })
            }),
        ),
        (
            "tiny data",
            2056,
            ConnectionError::TooManyDataFrames,
            Box::new(|n| {
                (0..n).fold(open(1), |mut all, _| {
                    all.extend(data(1, 0, b"x"));
                    all
                })
            }),
        ),
    ];
    for (name, bound, error, make) in cases {
        assert_eq!(flood(1, |_| make(bound)), None, "{name}: at the bound");
        assert_eq!(
            flood(1, |_| make(bound + 1)),
            Some(error),
            "{name}: past it"
        );
    }
}

#[test]
fn control_floods_stop_the_reading_until_the_output_is_taken() {
    let cases: [(&str, Vec<u8>); 4] = [
        ("ping", frame(6, 0, 0, b"12345678")),
        ("settings", frame(4, 0, 0, b"")),
        ("window update", window_update(0, 1)),
        ("priority", frame(2, 0, 1, b"\0\0\0\x03\x10")),
    ];
    for (name, one) in cases {
        let mut connection = connected();
        let bytes: Vec<u8> = std::iter::repeat_n(one, 20_000).flatten().collect();
        let used = connection.feed(&bytes).unwrap();
        assert!(connection.queued_bytes() <= 65_536 + 64, "{name}");
        let mut out = Vec::new();
        assert!(
            feed_all(&mut connection, &bytes[used..], &mut out),
            "{name}"
        );
    }
}

#[test]
fn unread_events_stop_the_reading() {
    let mut connection = connected();
    connection.feed(&open(1)).unwrap();
    let bytes: Vec<u8> = std::iter::repeat_n(data(1, 0, &[0; 256]), 4_000)
        .flatten()
        .collect();
    connection.feed(&bytes).unwrap();
    assert!(connection.pending_events() <= 4096);
}

#[test]
fn resets_after_the_request_was_taken_are_not_counted() {
    let mut connection = connected();
    for n in 0..200 {
        connection.feed(&get(2 * n + 1)).unwrap();
        events(&mut connection);
        connection.feed(&rst(2 * n + 1)).unwrap();
        assert!(matches!(events(&mut connection)[..], [Event::Reset { .. }]));
    }
    assert_eq!(connection.streams_open(), 0);
}

fn next(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

fn pick(seed: &mut u64, below: usize) -> usize {
    (next(seed) % below.max(1) as u64) as usize
}

fn mutate(seed: &mut u64, bytes: &mut Vec<u8>) {
    for _ in 0..=pick(seed, 4) {
        let at = pick(seed, bytes.len());
        match pick(seed, 5) {
            0 => bytes[at] ^= 1 << pick(seed, 8),
            1 => bytes[at] = next(seed) as u8,
            2 => bytes.truncate(at.max(1)),
            3 => {
                let end = (at + pick(seed, 40)).min(bytes.len());
                let copy = bytes[at..end].to_vec();
                bytes.splice(at..at, copy);
            }
            _ => {
                let end = (at + pick(seed, 12)).min(bytes.len());
                bytes.drain(at..end);
            }
        }
        if bytes.is_empty() {
            bytes.push(0);
        }
    }
}

#[test]
fn mutated_conversations_stay_bounded() {
    let base = [
        open(1),
        data(1, 8, b"\x02hi\0\0"),
        headers(1, 5, &literal(b"x-t", b"1")),
        settings(4, 100),
        headers(3, 1, &GET[..2]),
        frame(9, 4, 3, &GET[2..]),
        headers(5, 5, &with(GET, b"content-type", b"a")),
        window_update(5, 50),
        frame(6, 0, 0, b"12345678"),
        rst(3),
        open(7),
        data(7, 1, b"abc"),
    ]
    .concat();
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    for round in 0..200_000 {
        let mut bytes = base.clone();
        mutate(&mut seed, &mut bytes);
        let mut connection = connected();
        let chunk = 1 + pick(&mut seed, 200);
        let mut output = 0;
        for piece in bytes.chunks(chunk) {
            let mut out = Vec::new();
            let alive = feed_all(&mut connection, piece, &mut out);
            for event in events(&mut connection) {
                match event {
                    Event::Request { stream, .. } => {
                        connection
                            .send_response(stream, 200, &ok_headers(), false)
                            .ok();
                        connection.send_data(stream, b"body", round % 2 == 0).ok();
                    }
                    Event::Data { stream, data, .. } => {
                        connection.release_capacity(stream, data.len());
                    }
                    Event::Trailers { .. } | Event::Reset { .. } => {}
                }
            }
            out.extend(written(&mut connection));
            output += out.len();
            if !alive {
                break;
            }
        }
        assert!(output <= 8 * bytes.len() + 1024, "round {round}: {output}");
        assert!(connection.streams_open() <= 250, "round {round}");
        assert!(connection.queued_bytes() <= 4 * 250, "round {round}");
        assert!(connection.dynamic_table_size() <= 2 * 4096, "round {round}");
        assert!(connection.pending_events() == 0, "round {round}");
    }
}
