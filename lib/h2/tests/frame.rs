//! Frame parsing and writing, RFC 9113 sections 4 and 6, with the error codes `h2` answers.

use sr_h2::frame::{parse, write_frame, Frame, FrameError, Head, Setting, PREFACE};
use sr_h2::Reason;

fn head(kind: u8, flags: u8, stream: u32, length: usize) -> Head {
    Head {
        length,
        kind,
        flags,
        stream,
    }
}

fn check(
    name: &str,
    kind: u8,
    flags: u8,
    stream: u32,
    payload: &[u8],
    want: Result<Frame<'_>, FrameError>,
) {
    let got = parse(head(kind, flags, stream, payload.len()), payload);
    assert_eq!(got, want, "{name}");
}

const PROTOCOL: FrameError = FrameError::Connection(Reason::PROTOCOL_ERROR);

#[test]
fn accepted_frames() {
    let data = |payload, flow, end_stream| Frame::Data {
        stream: 1,
        payload,
        flow,
        end_stream,
    };
    check("data", 0, 0, 1, b"ab", Ok(data(b"ab", 2, false)));
    check(
        "data end, padded",
        0,
        0x9,
        1,
        b"\x02ab\0\0",
        Ok(data(b"ab", 5, true)),
    );
    let headers = |fragment, end_stream, end_headers, self_dependency| Frame::Headers {
        stream: 1,
        fragment,
        end_stream,
        end_headers,
        self_dependency,
    };
    check(
        "headers",
        1,
        0x5,
        1,
        b"\x82",
        Ok(headers(b"\x82", true, true, false)),
    );
    check(
        "headers with padding and priority",
        1,
        0x2c,
        1,
        b"\x01\0\0\0\x03\x10\x82\0",
        Ok(headers(b"\x82", false, true, false)),
    );
    check(
        "headers depending on itself",
        1,
        0x24,
        1,
        b"\0\0\0\x01\x10\x82",
        Ok(headers(b"\x82", false, true, true)),
    );
    check("priority", 2, 0, 1, b"\0\0\0\x03\x10", Ok(Frame::Ignored));
    check(
        "rst",
        3,
        0,
        5,
        b"\0\0\0\x08",
        Ok(Frame::Reset {
            stream: 5,
            reason: Reason::CANCEL,
        }),
    );
    check(
        "settings",
        4,
        0,
        0,
        b"\0\x04\0\0\0\x09\0\x63\0\0\0\x01",
        Ok(Frame::Settings(vec![Setting::InitialWindowSize(9)])),
    );
    check("settings ack", 4, 1, 0, b"", Ok(Frame::SettingsAck));
    check(
        "ping",
        6,
        0,
        0,
        b"12345678",
        Ok(Frame::Ping {
            ack: false,
            payload: *b"12345678",
        }),
    );
    check(
        "goaway",
        7,
        0,
        0,
        b"\x80\0\0\x03\0\0\0\x02why",
        Ok(Frame::GoAway {
            last_stream: 3,
            reason: Reason::INTERNAL_ERROR,
        }),
    );
    check(
        "window update, reserved bit dropped",
        8,
        0,
        0,
        b"\x80\0\0\x07",
        Ok(Frame::WindowUpdate {
            stream: 0,
            increment: 7,
        }),
    );
    check(
        "continuation",
        9,
        0x4,
        1,
        b"xy",
        Ok(Frame::Continuation {
            stream: 1,
            fragment: b"xy",
            end_headers: true,
        }),
    );
    check("unknown type", 0x63, 0xff, 7, b"zz", Ok(Frame::Ignored));
}

#[test]
fn refused_frames() {
    let cases: [(&str, u8, u8, u32, &[u8]); 26] = [
        ("data on stream zero", 0, 0, 0, b"x"),
        ("data padding too long", 0, 8, 1, b"\x03ab"),
        ("data padded and empty", 0, 8, 1, b""),
        ("headers on stream zero", 1, 4, 0, b"\x82"),
        ("headers padding too long", 1, 0x0c, 1, b"\x40\x82"),
        ("headers priority cut", 1, 0x24, 1, b"\0\0\0\x03"),
        ("priority on stream zero", 2, 0, 0, b"\0\0\0\x03\x10"),
        ("priority short", 2, 0, 1, b"\0\0\0\x03"),
        ("rst on stream zero", 3, 0, 0, b"\0\0\0\x08"),
        ("rst short", 3, 0, 1, b"\0\0\x08"),
        ("settings on a stream", 4, 0, 1, b""),
        ("settings length", 4, 0, 0, b"12345"),
        ("settings ack with payload", 4, 1, 0, b"123456"),
        ("enable push 2", 4, 0, 0, b"\0\x02\0\0\0\x02"),
        ("window too large", 4, 0, 0, b"\0\x04\x80\0\0\0"),
        ("frame size too small", 4, 0, 0, b"\0\x05\0\0\x3f\xff"),
        ("frame size too large", 4, 0, 0, b"\0\x05\x01\0\0\0"),
        ("push promise", 5, 4, 1, b"\0\0\0\x02\x82"),
        ("ping length", 6, 0, 0, b"1234567"),
        ("ping on a stream", 6, 0, 1, b"12345678"),
        ("goaway on a stream", 7, 0, 1, b"\0\0\0\0\0\0\0\0"),
        ("goaway short", 7, 0, 0, b"\0\0\0\0\0\0\0"),
        ("window update short", 8, 0, 0, b"\0\0\x01"),
        ("window update zero", 8, 0, 0, b"\0\0\0\0"),
        ("window update zero on a stream", 8, 0, 1, b"\0\0\0\0"),
        ("continuation on stream zero", 9, 4, 0, b"x"),
    ];
    for (name, kind, flags, stream, payload) in cases {
        check(name, kind, flags, stream, payload, Err(PROTOCOL));
    }
    check(
        "priority on itself is a stream error",
        2,
        0,
        3,
        b"\0\0\0\x03\x10",
        Err(FrameError::Stream(3, Reason::PROTOCOL_ERROR)),
    );
}

#[test]
fn head_round_trip_and_preface() {
    let mut out = Vec::new();
    write_frame(&mut out, 1, 5, 0x0102_0304, b"abc");
    assert_eq!(out, b"\0\0\x03\x01\x05\x01\x02\x03\x04abc");
    let mut bytes = [0_u8; 9];
    bytes.copy_from_slice(out.get(..9).unwrap_or(&[0; 9]));
    assert_eq!(Head::parse(bytes), head(1, 5, 0x0102_0304, 3));
    assert_eq!(PREFACE, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
}
