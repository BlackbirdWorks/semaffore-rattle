//! Requests semaffore accepts. The rows are the answers of hyper 1.13.1, set up as semaffore's `listen.rs` sets it up,
//! and the examples of RFC 9112.
#![allow(
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use common::{all_splits, server};

struct Case {
    name: &'static str,
    input: &'static [u8],
    head: &'static str,
    body: &'static [u8],
    trailers: &'static str,
    /// Bytes left for the next request.
    rest: usize,
}

const fn get(name: &'static str, input: &'static [u8], head: &'static str) -> Case {
    Case {
        name,
        input,
        head,
        body: b"",
        trailers: "",
        rest: 0,
    }
}

fn run(cases: &[Case]) {
    for case in cases {
        let seen = all_splits(case.name, server, case.input);
        assert_eq!(seen.error, None, "{}", case.name);
        assert!(seen.done, "{}", case.name);
        assert_eq!(seen.head, case.head, "{}", case.name);
        assert_eq!(seen.body, case.body, "{}", case.name);
        assert_eq!(seen.trailers, case.trailers, "{}", case.name);
        assert_eq!(case.input.len() - seen.consumed, case.rest, "{}", case.name);
    }
}

#[test]
fn heads() {
    run(&[
        get("plain", b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n", "GET /a Http11 [-] ka=true expect=false Empty {Host=x}"),
        get("no host", b"GET /a HTTP/1.1\r\n\r\n", "GET /a Http11 [-] ka=true expect=false Empty {}"),
        get("http 1.0", b"GET /a HTTP/1.0\r\n\r\n", "GET /a Http10 [-] ka=false expect=false Empty {}"),
        get("http 1.0 keep-alive", b"GET /a HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n", "GET /a Http10 [-] ka=true expect=false Empty {Connection=Keep-Alive}"),
        get("close", b"GET /a HTTP/1.1\r\nConnection: x , CLOSE\r\n\r\n", "GET /a Http11 [-] ka=false expect=false Empty {Connection=x , CLOSE}"),
        get("close then keep-alive", b"GET /a HTTP/1.0\r\nConnection: close\r\nConnection: keep-alive\r\n\r\n", "GET /a Http10 [-] ka=false expect=false Empty {Connection=close;Connection=keep-alive}"),
        get("leading empty lines", b"\r\n\n\r\nGET /a HTTP/1.1\r\n\r\n", "GET /a Http11 [-] ka=true expect=false Empty {}"),
        get("bare lf", b"GET /a HTTP/1.1\nHost: x\n\n", "GET /a Http11 [-] ka=true expect=false Empty {Host=x}"),
        get("padded value", b"GET /a HTTP/1.1\r\nA: \t b c \t \r\nB:\r\n\r\n", "GET /a Http11 [-] ka=true expect=false Empty {A=b c;B=}"),
        get("obs-text value", b"GET /\xc3\xa9 HTTP/1.1\r\nA: \xff\r\n\r\n", "GET /\u{e9} Http11 [-] ka=true expect=false Empty {A=\\xff}"),
        get("query", b"GET /a?x=1&y=%20 HTTP/1.1\r\n\r\n", "GET /a Http11 [x=1&y=%20] ka=true expect=false Empty {}"),
        get("fragment", b"GET /a?q#f<> HTTP/1.1\r\n\r\n", "GET /a Http11 [q] ka=true expect=false Empty {}"),
        get("asterisk", b"OPTIONS * HTTP/1.1\r\n\r\n", "OPTIONS * Http11 [-] ka=true expect=false Empty {}"),
        get("absolute", b"GET http://h:1/p?q=1 HTTP/1.1\r\n\r\n", "GET /p Http11 [q=1] ka=true expect=false Empty {}"),
        get("absolute without path", b"GET HTTPS://h HTTP/1.1\r\n\r\n", "GET / Http11 [-] ka=true expect=false Empty {}"),
        get("authority", b"CONNECT [::1]:443 HTTP/1.1\r\n\r\n", "CONNECT  Http11 [-] ka=true expect=false Empty {}"),
        get("quote and braces in path", b"GET /{\"a\"}|\\^ HTTP/1.1\r\n\r\n", "GET /{\"a\"}|\\^ Http11 [-] ka=true expect=false Empty {}"),
        get("other method", b"PURGE /a HTTP/1.1\r\n\r\n", "PURGE /a Http11 [-] ka=true expect=false Empty {}"),
        get("h2c upgrade is ignored", b"GET /a HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n", "GET /a Http11 [-] ka=true expect=false Empty {Connection=Upgrade;Upgrade=h2c}"),
        // RFC 9112 3.2.1 and 3.2.2
        get("rfc origin", b"GET /where?q=now HTTP/1.1\r\nHost: www.example.org\r\n\r\n", "GET /where Http11 [q=now] ka=true expect=false Empty {Host=www.example.org}"),
        get("rfc absolute", b"GET http://www.example.org/pub/WWW/TheProject.html HTTP/1.1\r\n\r\n", "GET /pub/WWW/TheProject.html Http11 [-] ka=true expect=false Empty {}"),
        get("rfc connect", b"CONNECT www.example.com:80 HTTP/1.1\r\n\r\n", "CONNECT  Http11 [-] ka=true expect=false Empty {}"),
    ]);
}

#[test]
fn bodies() {
    run(&[
        Case { name: "length", input: b"POST /a HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc", head: "POST /a Http11 [-] ka=true expect=false Length(3) {Content-Length=3}", body: b"abc", trailers: "", rest: 0 },
        Case { name: "zero length", input: b"POST /a HTTP/1.1\r\nContent-Length: 0\r\n\r\n", head: "POST /a Http11 [-] ka=true expect=false Empty {Content-Length=0}", body: b"", trailers: "", rest: 0 },
        Case { name: "equal duplicate length", input: b"POST /a HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 03\r\n\r\nabc", head: "POST /a Http11 [-] ka=true expect=false Length(3) {Content-Length=3;Content-Length=03}", body: b"abc", trailers: "", rest: 0 },
        Case { name: "pipelined", input: b"POST /a HTTP/1.1\r\nContent-Length: 1\r\n\r\naGET /b HTTP/1.1\r\n\r\n", head: "POST /a Http11 [-] ka=true expect=false Length(1) {Content-Length=1}", body: b"a", trailers: "", rest: 19 },
        Case { name: "pipelined after get", input: b"GET /a HTTP/1.1\r\n\r\nGET /b HTTP/1.1\r\n\r\n", head: "GET /a Http11 [-] ka=true expect=false Empty {}", body: b"", trailers: "", rest: 19 },
        Case { name: "chunked", input: b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n", head: "POST /a Http11 [-] ka=true expect=false Chunked {Transfer-Encoding=chunked}", body: b"abc", trailers: "", rest: 0 },
        Case { name: "chunked padded, extension, trailer", input: b"POST /a HTTP/1.1\r\nTransfer-Encoding: \t CHUNKED \r\n\r\n3 \t;x=\"y\"\r\nabc\r\nA;z\r\n0123456789\r\n000\r\nT: 1\r\nU:2\r\n\r\nrest", head: "POST /a Http11 [-] ka=true expect=false Chunked {Transfer-Encoding=CHUNKED}", body: b"abc0123456789", trailers: "T=1;U=2", rest: 4 },
        // RFC 9112 7.1
        Case { name: "rfc chunked", input: b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n", head: "POST /a Http11 [-] ka=true expect=false Chunked {Transfer-Encoding=chunked}", body: b"Wikipedia", trailers: "", rest: 0 },
        Case { name: "expect", input: b"POST /a HTTP/1.1\r\nExpect: 100-Continue\r\nContent-Length: 3\r\n\r\nabc", head: "POST /a Http11 [-] ka=true expect=true Length(3) {Expect=100-Continue;Content-Length=3}", body: b"abc", trailers: "", rest: 0 },
        Case { name: "expect in a list", input: b"POST /a HTTP/1.1\r\nExpect: foo, 100-Continue\r\nContent-Length: 1\r\n\r\nx", head: "POST /a Http11 [-] ka=true expect=true Length(1) {Expect=foo, 100-Continue;Content-Length=1}", body: b"x", trailers: "", rest: 0 },
        Case { name: "expect on 1.0", input: b"POST /a HTTP/1.0\r\nExpect: 100-continue\r\nContent-Length: 1\r\n\r\na", head: "POST /a Http10 [-] ka=false expect=false Length(1) {Expect=100-continue;Content-Length=1}", body: b"a", trailers: "", rest: 0 },
        Case { name: "expect without body", input: b"POST /a HTTP/1.1\r\nExpect: 100-continue\r\n\r\n", head: "POST /a Http11 [-] ka=true expect=false Empty {Expect=100-continue}", body: b"", trailers: "", rest: 0 },
    ]);
}

#[test]
fn the_parser_reads_the_next_request_after_a_reset() {
    let input = b"GET /a HTTP/1.1\r\n\r\nGET /b HTTP/1.1\r\n\r\n";
    let mut parser = server();
    let first = common::drive(&mut parser, &[input]);
    let (used, event) = parser.feed(&input[first.consumed..]).unwrap();
    assert_eq!(
        (used, event.is_none()),
        (0, true),
        "nothing is taken before the reset"
    );
    parser.reset();
    let second = common::drive(&mut parser, &[&input[first.consumed..]]);
    assert_eq!(
        second.head,
        "GET /b Http11 [-] ka=true expect=false Empty {}"
    );
}

#[test]
fn the_end_of_the_stream() {
    use sr_http1::ParseError;
    struct Row {
        name: &'static str,
        input: &'static [u8],
        want: Result<(), ParseError>,
    }
    let row = |name, input, want| Row { name, input, want };
    for case in [
        row("nothing", b"", Ok(())),
        row("empty lines", b"\r\n", Ok(())),
        row("a whole request", b"GET / HTTP/1.1\r\n\r\n", Ok(())),
        row(
            "part of a head",
            b"GET / HTTP/1.1\r\n",
            Err(ParseError::Incomplete),
        ),
        row("part of a line", b"GE", Err(ParseError::Incomplete)),
        row(
            "part of a body",
            b"POST / HTTP/1.1\r\nContent-Length: 2\r\n\r\na",
            Err(ParseError::Incomplete),
        ),
    ] {
        let mut parser = server();
        let _ = common::drive(&mut parser, &[case.input]);
        assert_eq!(parser.eof().map(|_| ()), case.want, "{}", case.name);
    }
}
