//! The CORS policy of the main port, at the seam: what a request is classified as and what the answer carries.
#![allow(clippy::unwrap_used, clippy::type_complexity)]

use sr_http::cors::{self, Request};
use sr_http1::HeaderMap;

fn headers(lines: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in lines {
        map.append(name, value.as_bytes()).unwrap();
    }
    map
}

fn shown(map: &HeaderMap) -> Vec<String> {
    map.iter()
        .map(|(name, value)| format!("{name}: {}", String::from_utf8_lossy(value)))
        .collect()
}

/// What a request is made of: none, simple, or a preflight with its status and headers.
fn class(method: &str, lines: &[(&str, &str)]) -> (String, Vec<String>) {
    match cors::of(&headers(lines), method) {
        Request::None => ("none".to_owned(), Vec::new()),
        Request::Simple => ("simple".to_owned(), Vec::new()),
        Request::Preflight(preflight) => {
            let response = preflight.respond();
            (response.status.to_string(), shown(&response.headers))
        }
    }
}

#[test]
fn requests_are_classified_as_the_go_handler_does() {
    const O: (&str, &str) = ("origin", "http://a");
    const POST: (&str, &str) = ("access-control-request-method", "POST");
    const ASK: &str = "access-control-request-headers";
    const GRANT: [&str; 2] = [
        "access-control-allow-origin: *",
        "access-control-allow-methods: GET, HEAD, PUT, PATCH, POST, DELETE",
    ];
    let long = "a".repeat(4097);
    let fits = "a".repeat(4096);
    let many = ["a"; 65].join(",");
    let sixty_four = ["a"; 64].join(",");
    let allow = |value: &str| format!("access-control-allow-headers: {value}");
    let granted = |extra: Vec<String>| {
        let mut all: Vec<String> = GRANT.iter().map(|&s| s.to_owned()).collect();
        all.extend(extra);
        ("204".to_owned(), all)
    };
    let word = |w: &str| (w.to_owned(), Vec::new());
    let cases: Vec<(&str, &str, Vec<(&str, &str)>, (String, Vec<String>))> = vec![
        ("no origin", "GET", vec![], word("none")),
        ("empty origin", "GET", vec![("origin", "")], word("none")),
        ("one origin", "GET", vec![O], word("simple")),
        ("two origins", "GET", vec![O, O], word("none")),
        (
            "options without a method",
            "OPTIONS",
            vec![O],
            word("simple"),
        ),
        (
            "asked method on a POST",
            "POST",
            vec![O, POST],
            word("simple"),
        ),
        ("preflight", "OPTIONS", vec![O, POST], granted(vec![])),
        (
            "unknown method",
            "OPTIONS",
            vec![O, ("access-control-request-method", "TRACE")],
            word("403"),
        ),
        (
            "two origins preflight",
            "OPTIONS",
            vec![O, O, POST],
            word("403"),
        ),
        (
            "headers reflected",
            "OPTIONS",
            vec![O, POST, (ASK, "x-api-key, content-type")],
            granted(vec![allow("x-api-key, content-type")]),
        ),
        (
            "empty header list",
            "OPTIONS",
            vec![O, POST, (ASK, "")],
            granted(vec![]),
        ),
        (
            "two header lines",
            "OPTIONS",
            vec![O, POST, (ASK, "a"), (ASK, "b")],
            word("403"),
        ),
        (
            "not a token",
            "OPTIONS",
            vec![O, POST, (ASK, "a b")],
            word("403"),
        ),
        (
            "bytes past ascii",
            "OPTIONS",
            vec![O, POST, (ASK, "\u{e9}")],
            word("403"),
        ),
        (
            "4097 bytes",
            "OPTIONS",
            vec![O, POST, (ASK, &long)],
            word("403"),
        ),
        (
            "4096 bytes",
            "OPTIONS",
            vec![O, POST, (ASK, &fits)],
            granted(vec![allow(&fits)]),
        ),
        (
            "65 names",
            "OPTIONS",
            vec![O, POST, (ASK, &many)],
            word("403"),
        ),
        (
            "64 names",
            "OPTIONS",
            vec![O, POST, (ASK, &sixty_four)],
            granted(vec![allow(&sixty_four)]),
        ),
    ];
    for (name, method, lines, want) in cases {
        assert_eq!(class(method, &lines), want, "{name}");
    }
}

#[test]
fn the_grant_and_the_vary_lines() {
    let mut map = HeaderMap::new();
    cors::grant(&mut map);
    assert_eq!(
        shown(&map),
        [
            "access-control-allow-origin: *",
            "access-control-expose-headers: ETag, Retry-After"
        ]
    );
    let mut map = HeaderMap::new();
    cors::vary_preflight(&mut map);
    assert_eq!(
        shown(&map),
        [
            "vary: Access-Control-Request-Method",
            "vary: Access-Control-Request-Headers"
        ]
    );
}
