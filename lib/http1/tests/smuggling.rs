//! Everything ambiguous is refused, and the connection is closed. The status is what the peer is answered; `None` is a
//! close with no answer.
#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use common::{all_splits, server};
use sr_http1::ParseError;
use sr_http1::ParseError::{
    AmbiguousFraming, ChunkFraming, ChunkSize, ContentLength, ContentLengthTooLarge, DuplicateHost,
    Expectation, H2Preface, HeaderName, HeaderValue, LineEnding, Method, Target, Trailer,
    TransferEncoding, TransferEncodingOnHttp10, Version,
};

struct Case {
    name: &'static str,
    input: &'static [u8],
    want: ParseError,
    status: Option<u16>,
}

fn run(cases: &[Case]) {
    for case in cases {
        let seen = all_splits(case.name, server, case.input);
        assert_eq!(seen.error, Some(case.want.clone()), "{}", case.name);
        assert!(!seen.done, "{}", case.name);
        assert_eq!(case.want.status(), case.status, "{}", case.name);
        let mut parser = server();
        let _ = common::drive(&mut parser, &[case.input]);
        assert_eq!(
            parser.feed(b"GET / HTTP/1.1\r\n\r\n").err(),
            Some(case.want.clone()),
            "{}: the error stays",
            case.name
        );
    }
}

const fn bad(name: &'static str, input: &'static [u8], want: ParseError) -> Case {
    let status = match want {
        TransferEncoding => 501,
        Expectation => 417,
        _ => 400,
    };
    Case {
        name,
        input,
        want,
        status: Some(status),
    }
}

#[test]
fn request_lines() {
    run(&[
        bad("bad method", b"G(T /a HTTP/1.1\r\n\r\n", Method),
        bad("no method", b" /a HTTP/1.1\r\n\r\n", Method),
        bad("tls hello", b"\x16\x03\x01\x02\x00\x01\x00", Method),
        bad("two spaces", b"GET  /a HTTP/1.1\r\n\r\n", Target),
        bad("less-than in path", b"GET /<a> HTTP/1.1\r\n\r\n", Target),
        bad("quote in query", b"GET /a?\" HTTP/1.1\r\n\r\n", Target),
        bad("control in target", b"GET /a\x7f HTTP/1.1\r\n\r\n", Target),
        bad("relative", b"GET a/b HTTP/1.1\r\n\r\n", Target),
        bad("not utf-8", b"GET /\xff HTTP/1.1\r\n\r\n", Target),
        bad("authority after at", b"GET a@ HTTP/1.1\r\n\r\n", Target),
        bad("two ports", b"GET a:1:2 HTTP/1.1\r\n\r\n", Target),
        bad("open bracket", b"GET [a HTTP/1.1\r\n\r\n", Target),
        bad("percent in host", b"GET a%41 HTTP/1.1\r\n\r\n", Target),
        bad(
            "absolute without host",
            b"GET http:///p HTTP/1.1\r\n\r\n",
            Target,
        ),
        bad("no version", b"GET /a\r\n\r\n", Target),
        bad("http 2.0", b"GET /a HTTP/2.0\r\n\r\n", Version),
        bad("http 1.2", b"GET /a HTTP/1.2\r\n\r\n", Version),
        bad("trailing space", b"GET /a HTTP/1.1 \r\n\r\n", Version),
        Case {
            name: "h2 preface",
            input: b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
            want: H2Preface,
            status: Some(400),
        },
    ]);
}

#[test]
fn header_lines() {
    run(&[
        bad(
            "bare cr ends the request line",
            b"GET /a HTTP/1.1\rHost: x\r\n\r\n",
            LineEnding,
        ),
        bad(
            "bare cr in a value",
            b"GET /a HTTP/1.1\r\nA: b\rc\r\n\r\n",
            LineEnding,
        ),
        bad(
            "bare cr before the request",
            b"\rGET /a HTTP/1.1\r\n\r\n",
            LineEnding,
        ),
        bad(
            "line folding",
            b"GET /a HTTP/1.1\r\nA: b\r\n c\r\n\r\n",
            HeaderName,
        ),
        bad(
            "space before the first header",
            b"GET /a HTTP/1.1\r\n A: b\r\n\r\n",
            HeaderName,
        ),
        bad(
            "folded transfer-encoding",
            b"POST /a HTTP/1.1\r\nX: y\r\n Transfer-Encoding: chunked\r\n\r\n",
            HeaderName,
        ),
        bad(
            "space before colon",
            b"POST /a HTTP/1.1\r\nTransfer-Encoding : chunked\r\n\r\n",
            HeaderName,
        ),
        bad("no colon", b"GET /a HTTP/1.1\r\nabc\r\n\r\n", HeaderName),
        bad("empty name", b"GET /a HTTP/1.1\r\n: b\r\n\r\n", HeaderName),
        bad(
            "nul in value",
            b"GET /a HTTP/1.1\r\nA: b\x00\r\n\r\n",
            HeaderValue,
        ),
        bad(
            "nul in name",
            b"GET /a HTTP/1.1\r\nA\x00: b\r\n\r\n",
            HeaderName,
        ),
        bad(
            "vertical tab before chunked",
            b"POST /a HTTP/1.1\r\nTransfer-Encoding:\x0bchunked\r\n\r\n",
            HeaderValue,
        ),
        bad(
            "two hosts",
            b"GET /a HTTP/1.1\r\nHost: x\r\nhost: y\r\n\r\n",
            DuplicateHost,
        ),
        bad(
            "same host twice",
            b"GET /a HTTP/1.1\r\nHost: x\r\nHost: x\r\n\r\n",
            DuplicateHost,
        ),
    ]);
}

#[test]
fn framing() {
    run(&[
        bad("cl.te", b"POST /a HTTP/1.1\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", AmbiguousFraming),
        bad("te.cl", b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 3\r\n\r\n0\r\n\r\n", AmbiguousFraming),
        bad("xchunked", b"POST /a HTTP/1.1\r\nTransfer-Encoding: xchunked\r\n\r\n", TransferEncoding),
        bad("chunked, identity", b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked, identity\r\n\r\n", TransferEncoding),
        bad("gzip, chunked", b"POST /a HTTP/1.1\r\nTransfer-Encoding: gzip, chunked\r\n\r\n", TransferEncoding),
        bad("chunked twice", b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n", TransferEncoding),
        bad("chunked then identity", b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: identity\r\n\r\n", TransferEncoding),
        bad("empty encoding", b"POST /a HTTP/1.1\r\nTransfer-Encoding:\r\n\r\n", TransferEncoding),
        bad("encoding on 1.0", b"POST /a HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", TransferEncodingOnHttp10),
        bad("two lengths", b"POST /a HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd", ContentLength),
        bad("length list", b"POST /a HTTP/1.1\r\nContent-Length: 3, 3\r\n\r\nabc", ContentLength),
        bad("plus sign", b"POST /a HTTP/1.1\r\nContent-Length: +5\r\n\r\n", ContentLength),
        bad("minus sign", b"POST /a HTTP/1.1\r\nContent-Length: -1\r\n\r\n", ContentLength),
        bad("hex length", b"POST /a HTTP/1.1\r\nContent-Length: 0x10\r\n\r\n", ContentLength),
        bad("empty length", b"POST /a HTTP/1.1\r\nContent-Length:\r\n\r\n", ContentLength),
        bad("length over u64", b"POST /a HTTP/1.1\r\nContent-Length: 99999999999999999999\r\n\r\n", ContentLength),
        Case { name: "length hyper keeps for itself", input: b"POST /a HTTP/1.1\r\nContent-Length: 18446744073709551614\r\n\r\n", want: ContentLengthTooLarge, status: Some(431) },
    ]);
}

#[test]
fn chunks() {
    macro_rules! chunked {
        ($name:literal, $body:literal, $want:expr) => {
            bad($name, concat_bytes($body), $want)
        };
    }
    fn concat_bytes(body: &[u8]) -> &'static [u8] {
        let mut all = b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        all.extend_from_slice(body);
        all.leak()
    }
    run(&[
        chunked!("no digit", b"zz\r\n", ChunkSize),
        chunked!("empty size", b"\r\n", ChunkSize),
        chunked!("0x size", b"0x3\r\nabc\r\n", ChunkSize),
        chunked!("signed size", b"+3\r\nabc\r\n", ChunkSize),
        chunked!("size over u64", b"10000000000000000\r\n", ChunkSize),
        chunked!("digit after space", b"1 2\r\n", ChunkSize),
        chunked!("bare lf after size", b"3\nabc\r\n0\r\n\r\n", ChunkSize),
        chunked!("bare cr after size", b"3\rabc", ChunkFraming),
        chunked!("lf in extension", b"3;a\nxx\r\n", ChunkFraming),
        chunked!("data too long", b"3\r\nabcd\r\n0\r\n\r\n", ChunkFraming),
        chunked!("bare lf after data", b"3\r\nabc\n0\r\n\r\n", ChunkFraming),
        chunked!("cr without lf after data", b"3\r\nabc\rX", ChunkFraming),
        chunked!("bare lf ends the body", b"0\r\n\n", Trailer),
        chunked!("bare lf ends a trailer", b"0\r\nA: b\n\r\n", Trailer),
        chunked!("cr without lf in a trailer", b"0\r\nA: b\rc", Trailer),
        chunked!("folded trailer", b"0\r\nA: b\r\n c\r\n\r\n", Trailer),
        chunked!("trailer without colon", b"0\r\nabc\r\n\r\n", Trailer),
        chunked!("cr without lf at the end", b"0\r\n\rX", ChunkFraming),
    ]);
}

/// As `net/http`: any other first expectation is refused, on HTTP/1.0 too.
#[test]
fn expectations() {
    run(&[
        bad(
            "another",
            b"GET /a HTTP/1.1\r\nExpect: foo\r\n\r\n",
            Expectation,
        ),
        bad(
            "another on 1.0",
            b"GET /a HTTP/1.0\r\nExpect: foo\r\n\r\n",
            Expectation,
        ),
        bad(
            "the first field counts",
            b"GET /a HTTP/1.1\r\nExpect: foo\r\nExpect: 100-continue\r\n\r\n",
            Expectation,
        ),
        bad(
            "a longer word",
            b"GET /a HTTP/1.1\r\nExpect: 100-continued\r\n\r\n",
            Expectation,
        ),
    ]);
}
