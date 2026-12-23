//! The client side: answers of S3, STS and OTLP collectors, framed as hyper's client frames them.
#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use common::{all_splits, client, drive};
use sr_http1::ParseError;

struct Case {
    name: &'static str,
    method: &'static str,
    input: &'static [u8],
    /// Whether the stream ends after the input.
    closes: bool,
    head: &'static str,
    body: &'static [u8],
    rest: usize,
}

const fn case(
    name: &'static str,
    input: &'static [u8],
    head: &'static str,
    body: &'static [u8],
) -> Case {
    Case {
        name,
        method: "GET",
        input,
        closes: false,
        head,
        body,
        rest: 0,
    }
}

#[test]
fn answers() {
    let cases = [
        case("length", b"HTTP/1.1 200 OK\r\nETag: \"e\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}", "200 Http11 ka=false Length(2) {ETag=\\\"e\\\";Content-Length=2;Connection=close}", b"{}"),
        case("chunked", b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n0\r\n\r\n", "200 Http11 ka=true Chunked {Transfer-Encoding=chunked}", b"ab"),
        case("no reason", b"HTTP/1.1 500\r\nContent-Length: 0\r\n\r\n", "500 Http11 ka=true Empty {Content-Length=0}", b""),
        case("empty reason", b"HTTP/1.1 200 \r\nContent-Length: 0\r\n\r\n", "200 Http11 ka=true Empty {Content-Length=0}", b""),
        case("1.0 keep-alive", b"HTTP/1.0 200 OK\r\nConnection: keep-alive\r\nContent-Length: 0\r\n\r\n", "200 Http10 ka=true Empty {Connection=keep-alive;Content-Length=0}", b""),
        case("interim skipped", b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\nA: b\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx", "200 Http11 ka=true Length(1) {Content-Length=1}", b"x"),
        case("304 has no body", b"HTTP/1.1 304 Not Modified\r\nContent-Length: 10\r\n\r\n", "304 Http11 ka=true Empty {Content-Length=10}", b""),
        case("204", b"HTTP/1.1 204 No Content\r\n\r\n", "204 Http11 ka=true Empty {}", b""),
        case("switching protocols", b"HTTP/1.1 101 Switching Protocols\r\n\r\n", "101 Http11 ka=false Empty {}", b""),
        case("equal length list", b"HTTP/1.1 200 OK\r\nContent-Length: 1, 1\r\n\r\nx", "200 Http11 ka=true Length(1) {Content-Length=1, 1}", b"x"),
        Case { name: "head request", method: "HEAD", input: b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n", closes: false, head: "200 Http11 ka=true Empty {Content-Length=10}", body: b"", rest: 0 },
        Case { name: "until close", method: "GET", input: b"HTTP/1.1 200 OK\r\n\r\nabc", closes: true, head: "200 Http11 ka=false Close {}", body: b"abc", rest: 0 },
        Case { name: "next answer left", method: "GET", input: b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nHTTP", closes: false, head: "200 Http11 ka=true Empty {Content-Length=0}", body: b"", rest: 4 },
    ];
    for case in cases {
        let make = || client(case.method);
        let mut seen = all_splits(case.name, make, case.input);
        if case.closes {
            let mut parser = make();
            seen = drive(&mut parser, &[case.input]);
            assert!(!seen.done, "{}", case.name);
            assert!(
                matches!(parser.eof(), Ok(Some(sr_http1::Event::End(_)))),
                "{}",
                case.name
            );
        } else {
            assert!(seen.done, "{}", case.name);
        }
        assert_eq!(seen.error, None, "{}", case.name);
        assert_eq!(seen.head, case.head, "{}", case.name);
        assert_eq!(seen.body, case.body, "{}", case.name);
        assert_eq!(case.input.len() - seen.consumed, case.rest, "{}", case.name);
    }
}

#[test]
fn refused_answers() {
    let row = |name, input: &'static [u8], want| (name, input, want);
    let cases = [
        row("not http", b"SSH-2.0\r\n\r\n", ParseError::Version),
        row(
            "two digit status",
            b"HTTP/1.1 20 OK\r\n\r\n",
            ParseError::Status,
        ),
        row("status 099", b"HTTP/1.1 099 X\r\n\r\n", ParseError::Status),
        row(
            "control in reason",
            b"HTTP/1.1 200 O\x00K\r\n\r\n",
            ParseError::Status,
        ),
        row(
            "folded header",
            b"HTTP/1.1 200 OK\r\nA: b\r\n c\r\n\r\n",
            ParseError::HeaderName,
        ),
        row(
            "two lengths",
            b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
            ParseError::ContentLength,
        ),
        row(
            "bad length",
            b"HTTP/1.1 200 OK\r\nContent-Length: x\r\n\r\n",
            ParseError::ContentLength,
        ),
        row(
            "length and chunked",
            b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
            ParseError::AmbiguousFraming,
        ),
        row(
            "encoding other than chunked",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n",
            ParseError::TransferEncoding,
        ),
        row(
            "encoding on 1.0",
            b"HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
            ParseError::TransferEncodingOnHttp10,
        ),
    ];
    for (name, input, want) in cases {
        let seen = all_splits(name, || client("GET"), input);
        assert_eq!(seen.error, Some(want), "{name}");
    }
}

#[test]
fn caps_and_truncation() {
    use sr_http1::{Limits, ResponseParser};
    let row = |name, limits, input: &'static [u8], want| (name, limits, input, want);
    let base = common::limits();
    let cases = [
        row(
            "body until close over",
            Limits::new(100, 2),
            b"HTTP/1.1 200 OK\r\n\r\nabc",
            Some(ParseError::BodyTooLarge),
        ),
        row(
            "head over",
            Limits::new(18, 2),
            b"HTTP/1.1 200 OK\r\n\r\n",
            Some(ParseError::HeadTooLarge),
        ),
        row(
            "interim heads share the head cap",
            Limits::new(40, 2),
            b"HTTP/1.1 100 C\r\n\r\nHTTP/1.1 100 C\r\n\r\nHTTP/1.1 200 OK\r\n\r\n",
            Some(ParseError::HeadTooLarge),
        ),
        row(
            "interim count at",
            base.with_max_interim(1),
            b"HTTP/1.1 100 C\r\n\r\nHTTP/1.1 204 N\r\n\r\n",
            None,
        ),
        row(
            "interim count over",
            base.with_max_interim(1),
            b"HTTP/1.1 100 C\r\n\r\nHTTP/1.1 100 C\r\n\r\n",
            Some(ParseError::TooManyInterim),
        ),
    ];
    for (name, limits, input, want) in cases {
        let seen = all_splits(name, || ResponseParser::new(limits, "GET"), input);
        assert_eq!(seen.error, want, "{name}");
    }
    for (name, input) in [
        (
            "short body",
            &b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\na"[..],
        ),
        (
            "short chunk",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\na",
        ),
        ("part of the head", b"HTTP/1.1 200 OK\r\n"),
        ("interim only", b"HTTP/1.1 100 Continue\r\n\r\n"),
        ("nothing", b""),
    ] {
        let mut parser = client("GET");
        let _ = drive(&mut parser, &[input]);
        assert_eq!(parser.eof().err(), Some(ParseError::Incomplete), "{name}");
    }
}
