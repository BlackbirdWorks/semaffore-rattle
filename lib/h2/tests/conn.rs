//! Scripted conversations. Expected frames are what a hyper server with semaffore's settings answered to the same
//! bytes.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use common::*;
use sr_h2::frame::PREFACE;
use sr_h2::{Connection, Event, HeaderMap, Reason, SendError};

#[test]
fn the_handshake_is_semaffores() {
    let mut connection = Connection::new();
    let mut hello = PREFACE.to_vec();
    hello.extend(frame(4, 0, 0, b""));
    connection.feed(&hello).unwrap();
    let out = written(&mut connection);
    let all = frames(&out);
    assert_eq!(render(&out), "SETTINGS ACK WINUP(0,983041)");
    assert_eq!(
        all[0].1,
        b"\0\x03\0\0\0\xfa\0\x04\0\x10\0\0\0\x05\0\0\x40\0\0\x06\0\x10\0\0"
    );
}

/// Feeds the chunks, answering each request once its body ends with `200` and the body back.
fn echo(chunks: &[Vec<u8>], step: usize) -> (Vec<Event>, Vec<u8>) {
    let mut connection = Connection::new();
    let (mut seen, mut out) = (Vec::new(), Vec::new());
    let mut bodies = std::collections::BTreeMap::<u32, Vec<u8>>::new();
    for chunk in chunks {
        for piece in chunk.chunks(step) {
            connection.feed(piece).unwrap();
        }
        for event in events(&mut connection) {
            let done = match &event {
                Event::Request {
                    stream, end_stream, ..
                } => end_stream.then_some(*stream),
                Event::Data {
                    stream,
                    data,
                    end_stream,
                } => {
                    bodies.entry(*stream).or_default().extend_from_slice(data);
                    connection.release_capacity(*stream, data.len());
                    end_stream.then_some(*stream)
                }
                Event::Trailers { stream, .. } => Some(*stream),
                Event::Reset { .. } => None,
            };
            seen.push(event);
            if let Some(stream) = done {
                let body = bodies.remove(&stream).unwrap_or_else(|| b"ok".to_vec());
                connection
                    .send_response(stream, 200, &ok_headers(), false)
                    .unwrap();
                assert_eq!(connection.send_data(stream, &body, true), Ok(body.len()));
            }
        }
        out.extend(written(&mut connection));
    }
    assert_eq!(connection.streams_open(), 0);
    assert_eq!(connection.queued_bytes(), 0);
    (seen, out)
}

#[test]
fn accepted_conversations_do_not_depend_on_chunking() {
    let mut hello = PREFACE.to_vec();
    hello.extend(frame(4, 0, 0, b""));
    hello.extend(frame(4, 1, 0, b""));
    let split = [frame(1, 1, 1, &GET[..2]), frame(9, 4, 1, &GET[2..])].concat();
    let cases: [(&str, Vec<Vec<u8>>, &str); 7] = [
        ("get", vec![get(1)], "HEADERS(1) DATA(1,2,end)"),
        (
            "post",
            vec![open(1), data(1, 1, b"hello")],
            "HEADERS(1) DATA(1,5,end)",
        ),
        (
            "padded data and trailers",
            vec![
                open(1),
                data(1, 8, b"\x02hi\0\0"),
                headers(1, 5, &literal(b"x-t", b"1")),
            ],
            "HEADERS(1) DATA(1,2,end)",
        ),
        (
            "concurrent streams, answered as they end",
            vec![
                [open(1), open(3)].concat(),
                data(3, 1, b"b"),
                data(1, 1, b"a"),
            ],
            "HEADERS(3) DATA(3,1,end) HEADERS(1) DATA(1,1,end)",
        ),
        ("continuation", vec![split], "HEADERS(1) DATA(1,2,end)"),
        (
            "unknown frame, priority and ping",
            vec![[
                frame(0x63, 0, 0, b"zz"),
                frame(2, 0, 1, b"\0\0\0\x03\x10"),
                frame(6, 0, 0, b"12345678"),
                get(1),
            ]
            .concat()],
            "PING(1) HEADERS(1) DATA(1,2,end)",
        ),
        (
            "trailers te and matching length",
            vec![
                headers(
                    1,
                    4,
                    &with(&with(POST, b"te", b"trailers"), b"content-length", b"2"),
                ),
                data(1, 1, b"ab"),
            ],
            "HEADERS(1) DATA(1,2,end)",
        ),
    ];
    for (name, script, want) in cases {
        let mut chunks = vec![hello.clone()];
        chunks.extend(script);
        let whole = echo(&chunks, usize::MAX);
        assert_eq!(
            render(&whole.1),
            format!("SETTINGS ACK WINUP(0,983041) {want}"),
            "{name}"
        );
        assert_eq!(echo(&chunks, 1), whole, "{name}: one byte at a time");
    }
}

#[test]
fn a_request_head_carries_its_parts() {
    let mut connection = connected();
    let block = with(b"\x82\x87\x04\x06/a?b#c\x01\x01h", b"x-k", b" v ");
    connection.feed(&headers(1, 5, &block)).unwrap();
    let Some(Event::Request {
        stream: 1,
        head,
        end_stream: true,
    }) = connection.poll_event()
    else {
        panic!("no request");
    };
    assert_eq!(head.method(), "GET");
    assert_eq!(head.scheme(), Some("https"));
    assert_eq!(head.authority(), Some("h"));
    assert_eq!(head.path(), "/a?b");
    assert_eq!(head.headers().get("x-k"), Some(&b" v "[..]));
}

/// The frames answered to `bytes` on a fresh connection, events left unread.
fn answer(bytes: &[u8]) -> String {
    let mut connection = connected();
    let mut out = Vec::new();
    feed_all(&mut connection, bytes, &mut out);
    out.extend(written(&mut connection));
    render(&out)
}

#[test]
fn connection_errors() {
    let cont = |stream, flags| frame(9, flags, stream, &GET[2..]);
    let part = frame(1, 1, 1, &GET[..2]);
    let bad = |name: &[u8], value: &[u8]| headers(1, 5, &with(GET, name, value));
    let cases: Vec<(&str, Vec<u8>, u32, u32)> = vec![
        ("unexpected settings ack", frame(4, 1, 0, b""), 0, 1),
        ("even id", get(2), 0, 1),
        ("zero id", get(0), 0, 1),
        ("decreasing id", [get(5), get(3)].concat(), 5, 1),
        ("data on idle", data(1, 0, b"x"), 0, 1),
        ("data after end", [get(1), data(1, 0, b"x")].concat(), 1, 1),
        ("data on zero", data(0, 0, b"x"), 0, 1),
        ("headers after end", [get(1), get(1)].concat(), 1, 1),
        ("rst on idle", rst(1), 0, 1),
        ("window update on idle", window_update(1, 1), 0, 1),
        ("zero window update", window_update(0, 0), 0, 1),
        (
            "zero stream window update",
            [open(1), window_update(1, 0)].concat(),
            1,
            1,
        ),
        (
            "connection window overflow",
            window_update(0, 0x7fff_ffff),
            0,
            3,
        ),
        ("frame too large", data(1, 0, &[0; 16_385]), 0, 6),
        (
            "unknown frame too large",
            frame(99, 0, 0, &[0; 16_385]),
            0,
            6,
        ),
        ("push promise", frame(5, 4, 1, b"\0\0\0\x02\x82"), 0, 1),
        (
            "interrupted block",
            [part.clone(), frame(6, 0, 0, b"12345678")].concat(),
            0,
            1,
        ),
        (
            "continuation of another",
            [part.clone(), cont(3, 4)].concat(),
            0,
            1,
        ),
        ("continuation alone", cont(1, 4), 0, 1),
        ("uppercase name", bad(b"X-A", b"1"), 0, 1),
        ("space in name", bad(b"a b", b"1"), 0, 1),
        ("empty name", bad(b"", b"1"), 0, 1),
        ("unknown pseudo", bad(b":foo", b"1"), 0, 1),
        ("newline in value", bad(b"a", b"x\ny"), 0, 1),
        ("nul in value", bad(b"a", b"x\0y"), 0, 1),
        ("bad method", headers(1, 5, b"\x02\x03G T\x86\x84"), 0, 1),
        ("empty method", headers(1, 5, b"\x02\x00\x86\x84"), 0, 1),
        ("hpack index zero", headers(1, 5, b"\x80"), 0, 1),
        (
            "hpack size too large",
            headers(1, 5, b"\x3f\xe2\x1f\x82\x86\x84"),
            0,
            1,
        ),
    ];
    for (name, bytes, last, code) in cases {
        let got = answer(&bytes);
        assert!(
            got.ends_with(&format!("GOAWAY({last},{code})")),
            "{name}: {got}"
        );
    }
}

#[test]
fn a_bad_preface_ends_the_connection_for_good() {
    let mut connection = Connection::new();
    let error = connection.feed(b"GET / HTTP/1.1\r\n").unwrap_err();
    assert_eq!(error.reason(), Reason::PROTOCOL_ERROR);
    assert_eq!(connection.feed(b""), Err(error));
    assert_eq!(render(&written(&mut connection)), "SETTINGS GOAWAY(0,1)");
    assert!(connection.is_closed());
}

#[test]
fn stream_errors() {
    let block = |b: &[u8]| headers(1, 5, b);
    let extra = |name: &[u8], value: &[u8]| block(&with(GET, name, value));
    let posted = |length: &[u8]| headers(1, 4, &with(POST, b"content-length", length));
    let cases: Vec<(&str, Vec<u8>, u32)> = vec![
        ("no method", block(b"\x86\x84\x01\x01x"), 1),
        ("no path", block(b"\x82\x86\x01\x01x"), 1),
        ("no scheme", block(b"\x82\x84\x01\x01x"), 1),
        ("status in a request", block(&[GET, b"\x88"].concat()), 1),
        ("two methods", block(&[b"\x82", GET].concat()), 1),
        (
            "pseudo after a field",
            block(&[&with(b"\x82\x86\x84", b"a", b"b")[..], b"\x01\x01x"].concat()),
            1,
        ),
        ("connection", extra(b"connection", b"close"), 1),
        ("keep-alive", extra(b"keep-alive", b"1"), 1),
        ("proxy-connection", extra(b"proxy-connection", b"1"), 1),
        (
            "transfer-encoding",
            extra(b"transfer-encoding", b"chunked"),
            1,
        ),
        ("upgrade", extra(b"upgrade", b"h2c"), 1),
        ("te gzip", extra(b"te", b"gzip"), 1),
        ("protocol", extra(b":protocol", b"websocket"), 1),
        ("empty path", block(b"\x82\x86\x04\x00\x01\x01x"), 1),
        (
            "path without slash",
            block(b"\x82\x86\x04\x01a\x01\x01x"),
            1,
        ),
        ("space in path", block(b"\x82\x86\x04\x03/ a\x01\x01x"), 1),
        ("bad authority", block(b"\x82\x86\x84\x01\x03a b"), 1),
        ("empty authority", block(b"\x82\x86\x84\x01\x00"), 1),
        ("bad scheme", block(b"\x82\x06\x02 !\x84"), 1),
        ("bad length", posted(b"x"), 1),
        (
            "two lengths",
            headers(
                1,
                4,
                &with(
                    &with(POST, b"content-length", b"1"),
                    b"content-length",
                    b"2",
                ),
            ),
            1,
        ),
        (
            "length and no body",
            block(&with(POST, b"content-length", b"3")),
            1,
        ),
        (
            "body too short",
            [posted(b"3"), data(1, 1, b"ab")].concat(),
            1,
        ),
        (
            "body too long",
            [posted(b"1"), data(1, 1, b"ab")].concat(),
            1,
        ),
        (
            "trailers without end",
            [open(1), headers(1, 4, &literal(b"a", b"b"))].concat(),
            1,
        ),
        (
            "connection in trailers",
            [open(1), headers(1, 5, &literal(b"connection", b"a"))].concat(),
            1,
        ),
        ("priority on itself", frame(2, 0, 1, b"\0\0\0\x01\x10"), 1),
        (
            "headers on itself",
            headers(1, 0x25, &[b"\0\0\0\x01\x10", GET].concat()),
            1,
        ),
        (
            "stream window overflow",
            [open(1), window_update(1, 0x7fff_ffff)].concat(),
            3,
        ),
    ];
    for (name, bytes, code) in cases {
        assert_eq!(answer(&bytes), format!("RST(1,{code})"), "{name}");
    }
}

#[test]
fn accepted_oddities_and_ignored_frames() {
    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        ("no authority", headers(1, 5, b"\x82\x86\x84"), ""),
        ("userinfo", headers(1, 5, b"\x82\x86\x84\x01\x03a@b"), ""),
        ("star path", headers(1, 5, b"\x82\x86\x04\x01*"), ""),
        ("other scheme", headers(1, 5, b"\x82\x06\x03ftp\x84"), ""),
        ("connect", headers(1, 5, b"\x02\x07CONNECT\x01\x01x"), ""),
        (
            "pseudo in trailers",
            [open(1), headers(1, 5, b"\x82")].concat(),
            "",
        ),
        ("unknown setting", settings(99, 1), "ACK"),
        ("unsolicited ping ack", frame(6, 1, 0, b"12345678"), ""),
        (
            "rst after rst",
            [open(1), rst(1), rst(1), window_update(1, 1)].concat(),
            "",
        ),
        (
            "data after rst",
            [open(1), rst(1), data(1, 0, b"x")].concat(),
            "RST(1,5)",
        ),
        (
            "frames after our rst",
            [
                headers(1, 4, &with(GET, b"connection", b"x")),
                data(1, 0, b"abc"),
                get(1),
            ]
            .concat(),
            "RST(1,1)",
        ),
    ];
    for (name, bytes, want) in cases {
        assert_eq!(answer(&bytes), want, "{name}");
    }
    assert!(
        answer(&[open(1), rst(1), get(1)].concat()).ends_with("GOAWAY(1,1)"),
        "headers after the peer's rst"
    );
}

#[test]
fn a_response_is_cut_by_frame_size_and_windows() {
    let mut connection = connected();
    let script = [settings(4, 10), settings(5, 16_384), get(1)].concat();
    connection.feed(&script).unwrap();
    events(&mut connection);
    let body = vec![b'x'; 40_000];
    connection
        .send_response(1, 200, &HeaderMap::new(), false)
        .unwrap();
    assert_eq!(connection.send_capacity(1), 10, "the stream window");
    assert_eq!(connection.send_data(1, &body, true), Ok(10));
    assert_eq!(
        render(&written(&mut connection)),
        "ACK ACK HEADERS(1) DATA(1,10)"
    );
    assert_eq!(connection.send_capacity(1), 0);
    connection.feed(&window_update(1, 100_000)).unwrap();
    assert_eq!(connection.send_capacity(1), 65_525, "the connection window");
    assert_eq!(connection.send_data(1, &body, true), Ok(40_000));
    assert_eq!(connection.queued_bytes(), 40_000);
    assert_eq!(
        render(&written(&mut connection)),
        "DATA(1,16384) DATA(1,16384) DATA(1,7232,end)"
    );
    assert_eq!(connection.streams_open(), 0);
}

#[test]
fn a_settings_change_moves_open_windows() {
    let mut connection = connected();
    connection.feed(&[settings(4, 0), get(1)].concat()).unwrap();
    events(&mut connection);
    connection
        .send_response(1, 200, &HeaderMap::new(), false)
        .unwrap();
    assert_eq!(connection.send_capacity(1), 0);
    connection.feed(&settings(4, 9)).unwrap();
    assert_eq!(connection.send_capacity(1), 9);
}

#[test]
fn the_send_buffer_of_a_stream_is_capped() {
    let mut connection = connected();
    let wide = [
        settings(4, 0x7fff_ffff),
        window_update(0, 0x7000_0000),
        get(1),
    ]
    .concat();
    connection.feed(&wide).unwrap();
    events(&mut connection);
    connection
        .send_response(1, 200, &HeaderMap::new(), false)
        .unwrap();
    assert_eq!(
        connection.send_data(1, &vec![0; 500_000], false),
        Ok(409_600)
    );
    assert_eq!(connection.send_data(1, b"more", false), Ok(0));
}

#[test]
fn trailers_follow_the_queued_data() {
    let mut connection = connected();
    connection.feed(&get(1)).unwrap();
    events(&mut connection);
    let none = HeaderMap::new();
    assert_eq!(connection.send_data(1, b"a", false), Err(SendError::State));
    connection.send_response(1, 200, &none, false).unwrap();
    assert_eq!(
        connection.send_response(1, 200, &none, false),
        Err(SendError::State)
    );
    connection.send_data(1, b"a", false).unwrap();
    connection.send_trailers(1, &ok_headers()).unwrap();
    assert_eq!(connection.send_data(1, b"b", false), Err(SendError::State));
    assert_eq!(
        render(&written(&mut connection)),
        "HEADERS(1) DATA(1,1) HEADERS(1,end)"
    );
    assert_eq!(connection.send_trailers(1, &none), Err(SendError::Closed));
}

#[test]
fn request_bodies_are_paced_by_released_capacity() {
    let mut connection = connected();
    connection.feed(&open(1)).unwrap();
    for _ in 0..32 {
        connection.feed(&data(1, 0, &[0; 16_384])).unwrap();
    }
    assert_eq!(render(&written(&mut connection)), "", "nothing released");
    for event in events(&mut connection) {
        if let Event::Data { stream, data, .. } = event {
            connection.release_capacity(stream, data.len());
        }
    }
    assert_eq!(
        render(&written(&mut connection)),
        "WINUP(0,524288) WINUP(1,524288)"
    );
}

#[test]
fn a_body_past_the_window_ends_the_connection() {
    let mut bytes = open(1);
    for _ in 0..65 {
        bytes.extend(data(1, 0, &[0; 16_384]));
    }
    assert_eq!(answer(&bytes), "GOAWAY(1,3)");
}

#[test]
fn an_unwanted_body_is_cancelled_after_the_response() {
    let mut connection = connected();
    connection.feed(&open(1)).unwrap();
    events(&mut connection);
    connection.abandon_request(1);
    connection
        .send_response(1, 200, &HeaderMap::new(), true)
        .unwrap();
    assert_eq!(render(&written(&mut connection)), "HEADERS(1,end) RST(1,0)");
    assert_eq!(connection.streams_open(), 0);
}

#[test]
fn an_oversized_header_list_is_answered_431() {
    // one entry of 4000 octets, referenced until the list passes 1 MiB
    let mut block = [GET, b"\x40\x01a\x7f\xa1\x1e"].concat();
    block.extend(std::iter::repeat_n(b'v', 4000));
    block.extend(std::iter::repeat_n(0xbe, 300));
    assert_eq!(answer(&headers(1, 5, &block)), "HEADERS(1,end)", "ended");
    assert_eq!(
        answer(&headers(1, 4, &block)),
        "HEADERS(1,end) RST(1,1)",
        "open"
    );
    block.extend(std::iter::repeat_n(0xbe, 800));
    assert_eq!(answer(&headers(1, 5, &block)), "GOAWAY(0,11)", "far over");
}

#[test]
fn a_graceful_shutdown_takes_late_streams_then_closes() {
    let mut connection = connected();
    connection.shutdown();
    let out = written(&mut connection);
    assert_eq!(render(&out), "GOAWAY(2147483647,0) PING(0)");
    connection.feed(&get(1)).unwrap();
    connection
        .feed(&frame(6, 1, 0, &frames(&out)[1].1))
        .unwrap();
    assert_eq!(render(&written(&mut connection)), "GOAWAY(1,0)");
    connection.feed(&get(3)).unwrap();
    assert_eq!(
        events(&mut connection).len(),
        1,
        "the late stream is ignored"
    );
    assert!(!connection.is_closed());
    connection
        .send_response(1, 200, &HeaderMap::new(), true)
        .unwrap();
    written(&mut connection);
    assert!(connection.is_closed());
}

#[test]
fn a_client_goaway_lets_streams_finish() {
    let mut connection = connected();
    let goaway = frame(7, 0, 0, &[0; 8]);
    connection
        .feed(&[open(1), goaway.clone(), get(3)].concat())
        .unwrap();
    assert_eq!(events(&mut connection).len(), 2);
    for stream in [3, 1] {
        connection
            .send_response(stream, 200, &HeaderMap::new(), true)
            .unwrap();
    }
    connection.feed(&data(1, 1, b"")).unwrap();
    assert_eq!(
        render(&written(&mut connection)),
        "HEADERS(3,end) HEADERS(1,end) GOAWAY(3,0)"
    );
    assert!(connection.is_closed());
    assert_eq!(answer(&goaway), "GOAWAY(0,0)", "idle");
}

#[test]
fn debug_output_holds_no_request_bytes() {
    let mut connection = connected();
    // indexed into the table, so the decoder keeps it
    let block = [GET, b"\x40\x01k\x04SEEN"].concat();
    connection.feed(&headers(1, 4, &block)).unwrap();
    connection.feed(&data(1, 0, b"SEEN")).unwrap();
    let state = format!("{connection:?}");
    let all = format!("{state} {:?}", events(&mut connection));
    // "SEEN" as text and as a list of octets
    assert!(
        !all.contains("SEEN") && !all.contains("83, 69, 69, 78"),
        "{all}"
    );
}

/// As the `http2` server of Go: frames of a reset stream are ignored only until the reset is written.
#[test]
fn a_reset_stream_is_forgotten_once_the_reset_is_written() {
    let mut connection = connected();
    connection.feed(&open(1)).unwrap();
    events(&mut connection);
    connection.reset(1, Reason::CANCEL);
    connection.feed(&data(1, 0, b"ab")).unwrap();
    assert_eq!(render(&written(&mut connection)), "RST(1,8)", "unwritten");
    for _ in 0..2 {
        connection.feed(&data(1, 0, b"ab")).unwrap();
        assert_eq!(render(&written(&mut connection)), "RST(1,5)", "written");
    }
    assert!(connection.feed(&headers(1, 5, GET)).is_err());
    assert_eq!(render(&written(&mut connection)), "GOAWAY(1,1)");
}

/// As `net/http`: a window is announced once 4096 octets of it are released.
#[test]
fn a_window_is_announced_from_4096_released_octets() {
    let mut connection = connected();
    connection.feed(&open(1)).unwrap();
    connection.feed(&data(1, 0, &[0; 8192])).unwrap();
    events(&mut connection);
    connection.release_capacity(1, 4095);
    assert_eq!(render(&written(&mut connection)), "");
    connection.release_capacity(1, 1);
    assert_eq!(
        render(&written(&mut connection)),
        "WINUP(0,4096) WINUP(1,4096)"
    );
}

#[test]
fn the_preface_is_told_once_whole() {
    let mut connection = sr_h2::Connection::new();
    let whole = sr_h2::frame::PREFACE;
    let (first, rest) = whole.split_at(5);
    assert_eq!(connection.feed(first), Ok(5));
    assert!(!connection.preface_received());
    assert_eq!(connection.feed(rest), Ok(rest.len()));
    assert!(connection.preface_received());
}
