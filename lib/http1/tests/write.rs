//! The bytes written. The response rows are hyper 1.13.1's, names lower-cased and in its order.
#![allow(clippy::arithmetic_side_effects, clippy::unwrap_used)]

use sr_http1::{
    keep_alive, write_continue, BodyLength, HeaderError, HeaderMap, Request, Response, Version,
    WriteError,
};

type Pairs<'a> = &'a [(&'static str, &'static str)];

const DATE: &str = "Wed, 23 Dec 2026 17:13:53 GMT";

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(name, value).unwrap();
    }
    map
}

struct Case {
    name: &'static str,
    status: u16,
    headers: &'static [(&'static str, &'static str)],
    request: (Version, bool, bool),
    body: BodyLength,
    pieces: &'static [&'static [u8]],
    want: &'static str,
    persists: bool,
}

#[test]
fn responses() {
    let base = Case {
        name: "",
        status: 200,
        headers: &[],
        // version, HEAD, keep-alive
        request: (Version::Http11, false, true),
        body: BodyLength::Known(0),
        pieces: &[],
        want: "",
        persists: true,
    };
    let cases = [
        Case { name: "parse error answer", status: 400, request: (Version::Http11, false, false), want: "HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-length: 0\r\ndate: D\r\n\r\n", persists: false, ..base },
        Case { name: "with body", headers: &[("Content-Type", "application/json")], body: BodyLength::Known(2), pieces: &[b"{", b"}"], want: "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\ndate: D\r\n\r\n{}", ..base },
        Case { name: "1.0", request: (Version::Http10, false, false), want: "HTTP/1.0 200 OK\r\ncontent-length: 0\r\ndate: D\r\n\r\n", persists: false, ..base },
        Case { name: "1.0 keep-alive", request: (Version::Http10, false, true), want: "HTTP/1.0 200 OK\r\nconnection: keep-alive\r\ncontent-length: 0\r\ndate: D\r\n\r\n", ..base },
        Case { name: "caller closes", headers: &[("connection", "close")], want: "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 0\r\ndate: D\r\n\r\n", persists: false, ..base },
        Case { name: "head", request: (Version::Http11, true, true), body: BodyLength::Known(15), pieces: &[b"ignored"], want: "HTTP/1.1 200 OK\r\ncontent-length: 15\r\ndate: D\r\n\r\n", ..base },
        Case { name: "head of unknown length", request: (Version::Http11, true, true), body: BodyLength::Unknown, want: "HTTP/1.1 200 OK\r\ndate: D\r\n\r\n", ..base },
        Case { name: "204", status: 204, pieces: &[b"x"], want: "HTTP/1.1 204 No Content\r\ndate: D\r\n\r\n", ..base },
        Case { name: "304", status: 304, body: BodyLength::Known(3), want: "HTTP/1.1 304 Not Modified\r\ndate: D\r\n\r\n", ..base },
        Case { name: "chunked", body: BodyLength::Unknown, pieces: &[b"ab", b"", b"0123456789abcdef"], want: "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ndate: D\r\n\r\n2\r\nab\r\n10\r\n0123456789abcdef\r\n0\r\n\r\n", ..base },
        Case { name: "unknown length on 1.0", request: (Version::Http10, false, true), body: BodyLength::Unknown, pieces: &[b"ab"], want: "HTTP/1.0 200 OK\r\ndate: D\r\n\r\nab", persists: false, ..base },
        Case { name: "unknown status", status: 299, want: "HTTP/1.1 299 <none>\r\ncontent-length: 0\r\ndate: D\r\n\r\n", ..base },
        Case { name: "431", status: 431, want: "HTTP/1.1 431 Request Header Fields Too Large\r\ncontent-length: 0\r\ndate: D\r\n\r\n", ..base },
    ];
    for case in cases {
        let map = headers(case.headers);
        let (version, head, persist) = case.request;
        let mut out = Vec::new();
        let mut body = Response::new(case.status, &map, case.body)
            .to_request(version, head)
            .keep_alive(persist)
            .date(DATE)
            .write(&mut out)
            .unwrap();
        for piece in case.pieces {
            body.data(&mut out, piece).unwrap();
        }
        body.finish(&mut out).unwrap();
        let want = case.want.replace("date: D", &format!("date: {DATE}"));
        assert_eq!(String::from_utf8_lossy(&out), want, "{}", case.name);
        assert_eq!(body.keep_alive(), case.persists, "{}", case.name);
    }
}

#[test]
fn injection_is_refused() {
    let row = |name: &'static str, value: &'static str, want| (name, value, want);
    for (name, value, want) in [
        row("a\r\nb", "v", HeaderError::Name),
        row("a:b", "v", HeaderError::Name),
        row("a b", "v", HeaderError::Name),
        row("", "v", HeaderError::Name),
        row("a\0", "v", HeaderError::Name),
        row("a", "v\r\nx: y", HeaderError::Value),
        row("a", "v\n", HeaderError::Value),
        row("a", "v\r", HeaderError::Value),
        row("a", "v\0", HeaderError::Value),
        row("a", "v\x7f", HeaderError::Value),
    ] {
        let mut map = HeaderMap::new();
        assert_eq!(map.append(name, value), Err(want), "{name:?} {value:?}");
        assert!(map.is_empty(), "{name:?} {value:?}");
    }
    let none = HeaderMap::new();
    let mut out = Vec::new();
    let date = Response::new(200, &none, BodyLength::Known(0))
        .date("x\r\ny: z")
        .write(&mut out);
    assert_eq!(date.err(), Some(WriteError::Header(HeaderError::Value)));
    assert_eq!(out, b"", "nothing is written on an error");
}

#[test]
fn framing_is_the_writers() {
    let none = HeaderMap::new();
    let framed = headers(&[("Content-Length", "1")]);
    let chunked = headers(&[("transfer-encoding", "chunked")]);
    let mut out = Vec::new();
    for (name, map) in [("length", &framed), ("encoding", &chunked)] {
        let got = Response::new(200, map, BodyLength::Known(0)).write(&mut out);
        assert_eq!(got.err(), Some(WriteError::FramingHeader), "{name}");
    }
    for status in [0, 99, 100, 101, 1000] {
        let got = Response::new(status, &none, BodyLength::Known(0)).write(&mut out);
        assert_eq!(got.err(), Some(WriteError::Status), "{status}");
    }
    assert_eq!(out, b"");

    let mut body = Response::new(200, &none, BodyLength::Known(2))
        .write(&mut out)
        .unwrap();
    assert_eq!(body.data(&mut out, b"abc"), Err(WriteError::BodyLength));
    body.data(&mut out, b"a").unwrap();
    assert_eq!(body.finish(&mut out), Err(WriteError::BodyLength));
}

#[test]
fn requests() {
    struct Case {
        name: &'static str,
        method: &'static str,
        target: &'static str,
        body: BodyLength,
        pieces: &'static [&'static [u8]],
        want: Result<&'static str, WriteError>,
    }
    let case = |name, method, target, body, pieces, want| Case {
        name,
        method,
        target,
        body,
        pieces,
        want,
    };
    let cases = [
        case("get", "GET", "/b?list-type=2", BodyLength::Known(0), &[], Ok("GET /b?list-type=2 HTTP/1.1\r\nhost: h\r\n\r\n")),
        case("post", "POST", "/", BodyLength::Known(2), &[b"ab"], Ok("POST / HTTP/1.1\r\nhost: h\r\ncontent-length: 2\r\n\r\nab")),
        case("empty post", "POST", "/", BodyLength::Known(0), &[], Ok("POST / HTTP/1.1\r\nhost: h\r\ncontent-length: 0\r\n\r\n")),
        case("chunked", "PUT", "/", BodyLength::Unknown, &[b"ab"], Ok("PUT / HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n2\r\nab\r\n0\r\n\r\n")),
        case("space in target", "GET", "/a b", BodyLength::Known(0), &[], Err(WriteError::Target)),
        case("line in target", "GET", "/\r\nx: y", BodyLength::Known(0), &[], Err(WriteError::Target)),
        case("empty target", "GET", "", BodyLength::Known(0), &[], Err(WriteError::Target)),
        case("raw bytes in target", "GET", "/\u{e9}", BodyLength::Known(0), &[], Err(WriteError::Target)),
        case("bad method", "G T", "/", BodyLength::Known(0), &[], Err(WriteError::Method)),
        case("empty method", "", "/", BodyLength::Known(0), &[], Err(WriteError::Method)),
    ];
    let host = headers(&[("Host", "h")]);
    for case in cases {
        let mut out = Vec::new();
        let got = Request::new(case.method, case.target, &host, case.body).write(&mut out);
        let got = got.map(|mut body| {
            for piece in case.pieces {
                body.data(&mut out, piece).unwrap();
            }
            body.finish(&mut out).unwrap();
            String::from_utf8_lossy(&out).into_owned()
        });
        assert_eq!(got, case.want.map(str::to_owned), "{}", case.name);
    }
    let none = HeaderMap::new();
    let got = Request::new("GET", "/", &none, BodyLength::Known(0)).write(&mut Vec::new());
    assert_eq!(got.err(), Some(WriteError::MissingHost));
}

#[test]
fn keep_alive_and_continue() {
    let row = |name, version, pairs: &'static [(&str, &str)], draining, want| {
        (name, version, pairs, draining, want)
    };
    for (name, version, pairs, draining, want) in [
        row("1.1", Version::Http11, &[], false, true),
        row("1.1 draining", Version::Http11, &[], true, false),
        row(
            "1.1 close",
            Version::Http11,
            &[("Connection", "Close")],
            false,
            false,
        ),
        row("1.0", Version::Http10, &[], false, false),
        row(
            "1.0 keep-alive",
            Version::Http10,
            &[("connection", "te, keep-alive")],
            false,
            true,
        ),
        row(
            "1.0 keep-alive draining",
            Version::Http10,
            &[("connection", "keep-alive")],
            true,
            false,
        ),
    ] {
        assert_eq!(
            keep_alive(version, &headers(pairs), draining),
            want,
            "{name}"
        );
    }
    let mut out = Vec::new();
    write_continue(&mut out);
    assert_eq!(out, b"HTTP/1.1 100 Continue\r\n\r\n");
}

#[test]
fn a_length_is_written_where_it_is_placed() {
    let fields = &[("content-type", "a"), ("x-after", "b")];
    let cases = [
        (
            "first",
            0,
            200,
            false,
            2,
            "content-length: 2\r\ncontent-type: a\r\nx-after: b\r\n",
        ),
        (
            "between",
            1,
            200,
            false,
            2,
            "content-type: a\r\ncontent-length: 2\r\nx-after: b\r\n",
        ),
        (
            "past the end",
            9,
            200,
            false,
            2,
            "content-type: a\r\nx-after: b\r\ncontent-length: 2\r\n",
        ),
        (
            "head",
            1,
            200,
            true,
            2,
            "content-type: a\r\ncontent-length: 2\r\nx-after: b\r\n",
        ),
        (
            "empty head is named",
            1,
            200,
            true,
            0,
            "content-type: a\r\ncontent-length: 0\r\nx-after: b\r\n",
        ),
        ("204", 1, 204, false, 0, "content-type: a\r\nx-after: b\r\n"),
        ("304", 1, 304, true, 0, "content-type: a\r\nx-after: b\r\n"),
    ];
    for (name, place, status, head, length, lines) in cases {
        let map = headers(fields);
        let mut out = Vec::new();
        Response::new(status, &map, BodyLength::Known(length))
            .to_request(Version::Http11, head)
            .length_at(place)
            .write(&mut out)
            .unwrap();
        let text = String::from_utf8(out).unwrap();
        let got = text.split_once("\r\n").unwrap().1;
        assert_eq!(got, format!("{lines}\r\n"), "{name}");
    }
    let given = headers(&[("content-length", "7")]);
    let refused = Response::new(200, &given, BodyLength::Known(2))
        .length_at(0)
        .write(&mut Vec::new());
    assert!(matches!(refused, Err(WriteError::FramingHeader)));
}

#[test]
fn headers_are_inserted_and_removed() {
    let start = [("a", "1"), ("b", "2"), ("A", "3")];
    let inserted: [(&str, usize, Pairs); 3] = [
        (
            "first",
            0,
            &[("n", "v"), ("a", "1"), ("b", "2"), ("A", "3")],
        ),
        (
            "middle",
            2,
            &[("a", "1"), ("b", "2"), ("n", "v"), ("A", "3")],
        ),
        (
            "past the end",
            9,
            &[("a", "1"), ("b", "2"), ("A", "3"), ("n", "v")],
        ),
    ];
    for (name, place, want) in inserted {
        let mut map = headers(&start);
        map.insert(place, "n", "v").unwrap();
        assert_eq!(map, headers(want), "{name}");
    }
    for (name, field, value, want) in [
        ("name", "a b", "v", HeaderError::Name),
        ("no name", "", "v", HeaderError::Name),
        ("value", "a", "v\r\nx: y", HeaderError::Value),
    ] {
        let mut map = headers(&start);
        assert_eq!(map.insert(0, field, value), Err(want), "{name}");
        assert_eq!(map, headers(&start), "{name}");
    }
    for (name, removed, was, want) in [
        ("every line of a name", "a", true, headers(&[("b", "2")])),
        ("absent", "c", false, headers(&start)),
    ] {
        let mut map = headers(&start);
        assert_eq!(map.remove(removed), was, "{name}");
        assert_eq!(map, want, "{name}");
    }
}
