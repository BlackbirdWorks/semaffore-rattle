//! The header map, and the percent and query decoding semaffore uses.
#![allow(clippy::unwrap_used)]

use sr_http1::{percent_decode, query_pairs, query_unescape, HeaderMap, ParseError, WriteError};

#[test]
fn header_map_keeps_order_duplicates_and_bytes() {
    let mut map = HeaderMap::new();
    for (name, value) in [
        ("Via", "a"),
        ("Connection", "keep-alive, Upgrade"),
        ("via", "b"),
    ] {
        map.append(name, value).unwrap();
    }
    let all: Vec<_> = map.iter().collect();
    assert_eq!(
        all,
        [
            ("Via", &b"a"[..]),
            ("Connection", b"keep-alive, Upgrade"),
            ("via", b"b")
        ]
    );
    assert_eq!(map.len(), 3);
    assert_eq!(map.get("VIA"), Some(&b"a"[..]));
    assert_eq!(map.get_all("Via").collect::<Vec<_>>(), [b"a", b"b"]);
    assert_eq!(map.get("x"), None);
    assert!(map.contains("connection"));
    assert!(map.has_token("connection", "upgrade"));
    assert!(!map.has_token("connection", "close"));
    map.append("t", b"\xff, close").unwrap();
    assert!(
        !map.has_token("t", "close"),
        "a value that is not ascii is not read, as hyper reads it"
    );
    assert_eq!(
        format!("{map:?}").matches("keep-alive").count(),
        0,
        "values may hold credentials"
    );
}

#[test]
fn percent() {
    let row = |name, input: &'static str, want: &'static [u8]| (name, input, want);
    for (name, input, want) in [
        row("plain", "a/b+c", b"a/b+c"),
        row("escapes", "%41%2f%2F%ff", b"A//\xff"),
        row("broken stays", "%4 %zz %", b"%4 %zz %"),
        row("percent before escape", "%%41", b"%A"),
    ] {
        assert_eq!(percent_decode(input.as_bytes()).as_ref(), want, "{name}");
    }
}

#[test]
fn query() {
    let pairs: Vec<_> = query_pairs("a=1&b&c=2=3&d;=4&=5").collect();
    assert_eq!(pairs, [("a", "1"), ("b", ""), ("c", "2=3"), ("", "5")]);
    let row = |input: &'static str, want: Option<&'static [u8]>| (input, want);
    for (input, want) in [
        row("a+b%20c%2B", Some(b"a b c+")),
        row("%", None),
        row("%4", None),
        row("%zz", None),
        row("%+1", None),
    ] {
        assert_eq!(query_unescape(input), want.map(<[u8]>::to_vec), "{input}");
    }
}

#[test]
fn errors_say_what_is_wrong() {
    for error in [
        ParseError::Method,
        ParseError::Incomplete,
        ParseError::HeadTooLarge,
    ] {
        let text = error.to_string();
        assert!(!text.is_empty() && !text.ends_with('.'), "{text}");
    }
    let error: &dyn std::error::Error = &WriteError::MissingHost;
    assert!(!error.to_string().is_empty());
}
