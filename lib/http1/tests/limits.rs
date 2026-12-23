//! Every cap, at it and one over. The head rows are semaffore's
//! `the_header_limits_are_those_of_semaphore` (`crates/semaffore-http/tests/limits.rs`).
#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use common::{all_splits, drive, limits, server};
use sr_http1::{Limits, ParseError, RequestParser};

const HEAD_LIMIT: usize = (1 << 20) + 4096;

fn head_of_lines(lines: usize) -> Vec<u8> {
    format!(
        "GET /ok HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{}\r\n",
        "a: v\r\n".repeat(lines - 2)
    )
    .into_bytes()
}

fn head_of_bytes(bytes: usize) -> Vec<u8> {
    let start = "GET /ok HTTP/1.1\r\nHost: x\r\nConnection: close\r\nv: ";
    format!("{start}{}\r\n\r\n", "a".repeat(bytes - start.len() - 4)).into_bytes()
}

fn unfinished_head(bytes: usize) -> Vec<u8> {
    let start = "GET /ok HTTP/1.1\r\nv: ";
    format!("{start}{}", "a".repeat(bytes - start.len())).into_bytes()
}

fn uri_of_bytes(bytes: usize) -> Vec<u8> {
    format!("GET /{} HTTP/1.1\r\n\r\n", "a".repeat(bytes - 1)).into_bytes()
}

#[test]
fn head_limits() {
    struct Case {
        name: &'static str,
        input: Vec<u8>,
        want: Option<(ParseError, u16)>,
    }
    let case = |name, input, want| Case { name, input, want };
    let cases = [
        case("50 lines", head_of_lines(50), None),
        case("101 lines", head_of_lines(101), None),
        case("500 lines", head_of_lines(500), None),
        case(
            "501 lines",
            head_of_lines(501),
            Some((ParseError::TooManyHeaders, 431)),
        ),
        case(
            "2000 lines",
            head_of_lines(2000),
            Some((ParseError::TooManyHeaders, 431)),
        ),
        case("64 KiB head", head_of_bytes(64 << 10), None),
        case("head at the limit", head_of_bytes(HEAD_LIMIT), None),
        case(
            "head one over",
            head_of_bytes(HEAD_LIMIT + 1),
            Some((ParseError::HeadTooLarge, 431)),
        ),
        case(
            "unfinished head at the limit",
            unfinished_head(HEAD_LIMIT),
            Some((ParseError::HeadTooLarge, 431)),
        ),
        case("uri at the limit", uri_of_bytes(65_534), None),
        case(
            "uri one over",
            uri_of_bytes(65_535),
            Some((ParseError::UriTooLong, 414)),
        ),
    ];
    for case in cases {
        let seen = drive(&mut server(), &[&case.input]);
        assert_eq!(seen.done, case.want.is_none(), "{}", case.name);
        let got = seen
            .error
            .map(|error| (error.clone(), error.status().unwrap()));
        assert_eq!(got, case.want, "{}", case.name);
        let pieces: Vec<&[u8]> = case.input.chunks(997).collect();
        assert_eq!(
            drive(&mut server(), &pieces)
                .error
                .map(|e| e.status().unwrap()),
            case.want.map(|w| w.1),
            "{}",
            case.name
        );
    }
    let unfinished = unfinished_head(HEAD_LIMIT - 1);
    let seen = drive(&mut server(), &[&unfinished]);
    assert_eq!(
        (seen.error, seen.done),
        (None, false),
        "one under the limit waits"
    );
}

#[test]
fn small_limits_at_and_over() {
    const CHUNKED: &str = "POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n";
    struct Case {
        name: &'static str,
        limits: Limits,
        input: String,
        want: Option<ParseError>,
    }
    let small = |name, limits, input: String, want| Case {
        name,
        limits,
        input,
        want,
    };
    let base = limits();
    let body = Limits::new(HEAD_LIMIT, 4);
    let cases = [
        small(
            "head at",
            Limits::new(18, 4),
            "GET / HTTP/1.1\r\n\r\n".into(),
            None,
        ),
        small(
            "head over",
            Limits::new(17, 4),
            "GET / HTTP/1.1\r\n\r\n".into(),
            Some(ParseError::HeadTooLarge),
        ),
        small(
            "empty lines count",
            Limits::new(19, 4),
            "\r\nGET / HTTP/1.1\r\n\r\n".into(),
            Some(ParseError::HeadTooLarge),
        ),
        small(
            "headers at",
            base.with_max_headers(1),
            "GET / HTTP/1.1\r\na: 1\r\n\r\n".into(),
            None,
        ),
        small(
            "headers over",
            base.with_max_headers(1),
            "GET / HTTP/1.1\r\na: 1\r\nb: 2\r\n\r\n".into(),
            Some(ParseError::TooManyHeaders),
        ),
        small(
            "length at",
            body,
            "POST / HTTP/1.1\r\nContent-Length: 4\r\n\r\nabcd".into(),
            None,
        ),
        small(
            "length over",
            body,
            "POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nabcde".into(),
            Some(ParseError::BodyTooLarge),
        ),
        small(
            "chunks at",
            body,
            format!("{CHUNKED}2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n"),
            None,
        ),
        small(
            "chunks over",
            body,
            format!("{CHUNKED}2\r\nab\r\n3\r\ncde\r\n0\r\n\r\n"),
            Some(ParseError::BodyTooLarge),
        ),
        small(
            "huge chunk",
            body,
            format!("{CHUNKED}ffffffffffffffff\r\n"),
            Some(ParseError::BodyTooLarge),
        ),
        small(
            "extensions at",
            base.with_max_chunk_extensions(4),
            format!("{CHUNKED}1;ab\r\nx\r\n0;cd\r\n\r\n"),
            None,
        ),
        small(
            "extensions over",
            base.with_max_chunk_extensions(4),
            format!("{CHUNKED}1;ab\r\nx\r\n0;cde\r\n\r\n"),
            Some(ParseError::ChunkExtensionsTooLong),
        ),
        small(
            "default extensions at",
            base,
            format!("{CHUNKED}0;{}\r\n\r\n", "e".repeat(16_383)),
            None,
        ),
        small(
            "default extensions over",
            base,
            format!("{CHUNKED}0;{}\r\n\r\n", "e".repeat(16_384)),
            Some(ParseError::ChunkExtensionsTooLong),
        ),
        small(
            "trailer bytes at",
            base.with_max_trailers(8),
            format!("{CHUNKED}0\r\na: 1\r\n\r\n"),
            None,
        ),
        small(
            "trailer bytes over",
            base.with_max_trailers(7),
            format!("{CHUNKED}0\r\na: 1\r\n\r\n"),
            Some(ParseError::TrailersTooLarge),
        ),
        small(
            "trailer lines over",
            base.with_max_headers(1),
            format!("{CHUNKED}0\r\na: 1\r\nb: 2\r\n\r\n"),
            Some(ParseError::TrailersTooLarge),
        ),
        small(
            "size zeros are bounded by the body",
            body,
            format!("{CHUNKED}{}1\r\n", "0".repeat(100)),
            Some(ParseError::ChunkSize),
        ),
    ];
    for case in cases {
        let seen = all_splits(
            case.name,
            || RequestParser::new(case.limits),
            case.input.as_bytes(),
        );
        assert_eq!(seen.done, case.want.is_none(), "{}", case.name);
        assert_eq!(seen.error, case.want, "{}", case.name);
    }
}

#[test]
fn a_declared_body_over_the_limit_still_gives_the_head() {
    // semaffore authenticates before it refuses the body, so the head must come first
    let mut parser = RequestParser::new(Limits::new(HEAD_LIMIT, 4));
    let input = b"POST / HTTP/1.1\r\nContent-Length: 100\r\n\r\n";
    let (used, event) = parser.feed(input).unwrap();
    assert_eq!(used, input.len());
    assert!(matches!(event, Some(sr_http1::Event::Head(_))));
    assert_eq!(parser.feed(b"x").err(), Some(ParseError::BodyTooLarge));
}
