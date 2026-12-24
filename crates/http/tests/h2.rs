//! HTTP/2 on a cleartext listener with a manual clock: the streams, the limits, the drain and the abuse bounds.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::time::Duration;

use sr_h2::frame::{write_frame, PREFACE};
use sr_http::listen::{Limits, DEFAULT_DRAIN};
use support::h2::{CONTINUATION, DATA, GOAWAY, INITIAL_WINDOW, PING, SETTINGS};
use support::server::{Client, Running, BIG, WORDS};

const MS: Duration = Duration::from_millis(1);

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn api() -> Limits {
    Limits::api(true, DEFAULT_DRAIN)
}

fn ops() -> Limits {
    Limits::ops(true, DEFAULT_DRAIN)
}

#[test]
fn a_get_and_a_post_are_answered_with_date_and_length() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.get(1, "/");
    let first = client.answers(1).remove(&1).unwrap();
    assert_eq!(first.status, "200");
    assert_eq!(first.body, b"ok");
    assert_eq!(first.headers["content-length"], "2");
    assert!(first.headers["date"].ends_with(" GMT"), "{first:?}");
    client.request(3, "POST", "/echo", false);
    client.data(3, b"ab", false);
    client.data(3, b"cd", true);
    assert_eq!(client.answers(1)[&3].body, b"abcd");
    client.request(5, "HEAD", "/", true);
    let head = client.answers(1).remove(&5).unwrap();
    assert_eq!(
        (head.headers["content-length"].as_str(), head.body),
        ("2", vec![])
    );
    drop(client);
    server.until(|stats| stats.connections() == 0);
    server.joined();
}

/// No length for a status without a body nor for an empty answer to `HEAD` (Go), and none is added to an empty body
/// whose route names no length (semaffore's `hyper`).
#[test]
fn content_length_is_sent_where_net_http_sends_it() {
    let cases = [
        ("no content", "GET", "/no-content", "204", None),
        ("not modified", "GET", "/not-modified", "304", None),
        ("empty", "GET", "/empty", "200", None),
        ("head", "HEAD", "/", "200", Some("2")),
        ("empty head", "HEAD", "/empty", "200", None),
        ("head of no content", "HEAD", "/no-content", "204", None),
    ];
    let server = Running::start(api());
    let mut client = server.h2();
    for (stream, (name, method, path, status, length)) in (1_u32..).step_by(2).zip(cases) {
        client.request(stream, method, path, true);
        let answer = client.answers(1).remove(&stream).unwrap();
        let got = answer.headers.get("content-length").map(String::as_str);
        assert_eq!((answer.status.as_str(), got), (status, length), "{name}");
    }
    drop(client);
    server.joined();
}

/// As the `http2` server of Go: `100 Continue` when the body is first read, never for an answer given without it.
#[test]
fn an_expected_body_is_asked_for_when_it_is_read() {
    let server = Running::start(api());
    let mut client = server.h2();
    let head = client.head(1, "POST", "/echo", &[("expect", "100-Continue")], false);
    client.send(&head);
    let interim = client.status_of(1);
    assert_eq!(interim, "100");
    client.data(1, b"ab", true);
    assert_eq!(client.answers(1)[&1].body, b"ab");
    let cases = [
        ("answered without the body", "/", "100-continue"),
        ("another expectation", "/echo", "something"),
    ];
    for (stream, (name, path, expect)) in (3_u32..).step_by(2).zip(cases) {
        let head = client.head(stream, "POST", path, &[("expect", expect)], false);
        // one write: the body is there before the answer, so no reset follows it
        let mut whole = head;
        write_frame(&mut whole, DATA, 1, stream, b"cd");
        client.send(&whole);
        let answer = client.answers(1).remove(&stream).unwrap();
        assert_eq!(answer.status, "200", "{name}");
    }
    drop(client);
    server.joined();
}

/// As the `http2` server of Go after an early answer: more data is `STREAM_CLOSED`, a late header block ends the
/// connection.
#[test]
fn frames_after_an_early_answer_are_judged_as_on_a_closed_stream() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.request(1, "POST", "/", false);
    assert_eq!(client.word().unwrap(), "HEADERS(1)");
    assert_eq!(client.word().unwrap(), "DATA(1,2,end)");
    assert_eq!(client.word().unwrap(), "RST(1,0)");
    client.data(1, b"ab", false);
    assert_eq!(client.word().unwrap(), "RST(1,5)");
    client.request(1, "POST", "/", true);
    assert_eq!(client.word().unwrap(), "GOAWAY(1,1)");
    drop(client);
    server.joined();
}

#[test]
fn a_body_larger_than_the_window_goes_both_ways() {
    let server = Running::start(api());
    let mut client = server.h2_with(&[(INITIAL_WINDOW, 1 << 30)]);
    client.window(0, 1 << 30);
    client.request(1, "POST", "/echo", false);
    // within the server's window of 1 MiB
    let body = vec![b'q'; 512 * 1024];
    for part in body.chunks(16_384) {
        client.data(1, part, false);
    }
    client.data(1, b"", true);
    assert_eq!(client.answers(1)[&1].body, body);
    drop(client);
    server.joined();
}

#[test]
fn a_hundred_streams_share_one_connection() {
    let server = Running::start(api());
    let mut client = server.h2();
    for index in 0..100 {
        client.request(1 + 2 * index, "POST", "/echo", false);
    }
    server.until(|stats| stats.requests() == 100);
    for index in (0..100).rev() {
        client.data(1 + 2 * index, index.to_string().as_bytes(), true);
    }
    let answers = client.answers(100);
    for index in 0..100 {
        assert_eq!(answers[&(1 + 2 * index)].body, index.to_string().as_bytes());
    }
    drop(client);
    server.joined();
}

#[test]
fn the_stream_after_the_two_hundred_and_fiftieth_is_refused() {
    let server = Running::start(api());
    let mut client = server.h2();
    for index in 0..251 {
        client.get(1 + 2 * index, "/stuck");
    }
    assert_eq!(client.word().unwrap(), "RST(501,7)");
    server.until(|stats| stats.requests() == 250);
    drop(client);
    server.joined();
}

#[test]
fn a_stream_the_client_resets_drops_its_handler() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.get(1, "/stuck");
    server.until(|stats| stats.requests() == 1);
    client.reset(1);
    server.until(|stats| stats.requests() == 0);
    client.get(3, "/");
    assert_eq!(client.answers(1)[&3].body, b"ok");
    drop(client);
    server.joined();
}

#[test]
fn an_answer_before_the_body_keeps_the_connection() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.request(1, "POST", "/refuse", false);
    let refused = client.answers(1).remove(&1).unwrap();
    assert_eq!(refused.status, "401");
    assert_eq!(refused.headers.get("connection"), None);
    assert_eq!(client.word().unwrap(), "RST(1,0)");
    client.get(3, "/");
    assert_eq!(client.answers(1)[&3].body, b"ok");
    drop(client);
    server.joined();
}

#[test]
fn an_answer_waits_for_the_window_and_goes_on_when_it_opens() {
    let server = Running::start(api());
    let mut client = server.h2_with(&[(INITIAL_WINDOW, 5)]);
    client.get(1, "/words");
    assert_eq!(client.word().unwrap(), "HEADERS(1)");
    let mut got = 0;
    while got < WORDS.len() {
        let part = 5.min(WORDS.len() - got);
        let end = if got + part == WORDS.len() {
            ",end"
        } else {
            ""
        };
        assert_eq!(client.word().unwrap(), format!("DATA(1,{part}{end})"));
        got += part;
        // nothing more comes until the window opens
        client.round_trip();
        assert_eq!(server.stats.requests(), usize::from(got < WORDS.len()));
        if got < WORDS.len() {
            // a slow client, inside the write time
            server.timer.advance(secs(4));
            client.window(1, 5);
        }
    }
    drop(client);
    server.joined();
}

#[test]
fn a_huge_answer_to_a_slow_reader_stops_at_the_window() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.get(1, "/big");
    assert_eq!(client.word().unwrap(), "HEADERS(1)");
    let mut got = 0;
    while got < 65_535 {
        let (head, payload) = client.frame().unwrap();
        if head.kind == 0 {
            got += payload.len();
        }
    }
    assert_eq!(got, 65_535);
    client.round_trip();
    client.window(0, 1 << 30);
    client.window(1, 1 << 30);
    while got < BIG {
        let (head, payload) = client.frame().unwrap();
        if head.kind == 0 {
            got += payload.len();
        }
    }
    server.until(|stats| stats.requests() == 0);
    drop(client);
    server.joined();
}

#[test]
fn a_handler_still_running_at_the_write_time_is_reset_with_internal_error() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.get(1, "/stuck");
    server.until(|stats| stats.requests() == 1);
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(60) - MS);
    client.round_trip();
    server.timer.advance(MS);
    assert_eq!(client.word().unwrap(), "RST(1,2)");
    server.until(|stats| stats.requests() == 0);
    drop(client);
    server.joined();
}

#[test]
fn an_answer_that_gets_no_window_is_reset_with_cancel_at_the_write_time() {
    for (name, window) in [("none", 0), ("one octet short", WORDS.len() - 1)] {
        let server = Running::start(api());
        let mut client = server.h2_with(&[(INITIAL_WINDOW, u32::try_from(window).unwrap())]);
        client.get(1, "/words");
        assert_eq!(client.word().unwrap(), "HEADERS(1)", "{name}");
        if window > 0 {
            assert_eq!(
                client.word().unwrap(),
                format!("DATA(1,{window})"),
                "{name}"
            );
        }
        client.round_trip();
        assert_eq!(server.stats.requests(), 1, "{name}");
        server.timer.advance(secs(60) - MS);
        client.round_trip();
        server.timer.advance(MS);
        assert_eq!(client.word().unwrap(), "RST(1,8)", "{name}");
        server.until(|stats| stats.requests() == 0);
        drop(client);
        server.joined();
    }
}

#[test]
fn the_ops_listener_has_no_write_time() {
    let server = Running::start(ops());
    let mut client = server.h2();
    client.get(1, "/stuck");
    server.until(|stats| stats.requests() == 1);
    server.timer.advance(secs(59));
    client.round_trip();
    server.timer.advance(secs(59));
    client.round_trip();
    assert_eq!(server.stats.requests(), 1);
    drop(client);
    server.joined();
}

#[test]
fn an_idle_connection_gets_a_goaway_at_the_idle_time_and_is_closed_a_second_later() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.get(1, "/");
    client.answers(1);
    server.until(|stats| stats.requests() == 0);
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(120) - MS);
    // pings do not renew the idle time
    client.round_trip();
    server.timer.advance(MS);
    assert_eq!(client.word().unwrap(), "GOAWAY(2147483647,0)");
    assert_eq!(client.word().unwrap(), "PING");
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(1) - MS);
    client.round_trip();
    server.timer.advance(MS);
    assert_eq!(client.rest(), Vec::<String>::new());
    server.until(|stats| stats.connections() == 0);
    server.joined();
}

#[test]
fn a_request_starts_the_idle_time_again() {
    let server = Running::start(api());
    let mut client = server.h2();
    server.until(|stats| stats.connections() == 1);
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(100));
    client.get(1, "/");
    client.answers(1);
    server.timer.advance(secs(120) - MS);
    client.round_trip();
    server.timer.advance(MS);
    assert_eq!(client.word().unwrap(), "GOAWAY(2147483647,0)");
    drop(client);
    server.joined();
}

/// As `net/http` without an HTTP/2 configuration: no keepalive ping, however long a request is silent.
#[test]
fn a_silent_connection_is_not_pinged() {
    let server = Running::start(ops());
    let mut client = server.h2();
    client.get(1, "/stuck");
    server.until(|stats| stats.requests() == 1);
    for _ in 0..3 {
        client.round_trip();
        server.timer.advance(secs(60));
    }
    client.round_trip();
    assert_eq!(server.stats.requests(), 1);
    drop(client);
    server.joined();
}

#[test]
fn the_stop_sends_goaway_and_lets_streams_in_flight_finish() {
    let mut server = Running::start(api());
    let mut client = server.h2();
    client.request(1, "POST", "/echo", false);
    server.until(|stats| stats.requests() == 1);
    server.stop();
    assert_eq!(client.word().unwrap(), "GOAWAY(2147483647,0)");
    let (head, payload) = client.frame().unwrap();
    assert_eq!((head.kind, head.flags), (PING, 0));
    client.put(PING, 1, 0, &payload);
    assert_eq!(client.word().unwrap(), "GOAWAY(1,0)");
    client.data(1, b"late", true);
    assert_eq!(client.answers(1)[&1].body, b"late");
    assert_eq!(client.rest(), Vec::<String>::new());
    server.joined();
}

#[test]
fn the_hard_stop_cuts_a_stream_in_flight() {
    let mut server = Running::start(Limits::api(true, secs(7)));
    let mut client = server.h2();
    client.get(1, "/stuck");
    server.until(|stats| stats.requests() == 1);
    server.stop();
    assert_eq!(client.word().unwrap(), "GOAWAY(2147483647,0)");
    server.timer.wait_for_sleepers(2);
    server.timer.advance(secs(7));
    assert_eq!(client.rest(), ["PING"]);
    let log = server.joined();
    assert_eq!(
        log.lines_with("the server was closed at the hard stop, requests in flight were cut"),
        1
    );
}

#[test]
fn an_h2_peer_that_ignores_the_goaway_does_not_hold_the_stop() {
    let mut server = Running::start(api());
    let mut client = server.h2();
    server.stop();
    assert_eq!(client.word().unwrap(), "GOAWAY(2147483647,0)");
    server.timer.wait_for_sleepers(2);
    server.timer.advance(DEFAULT_DRAIN);
    assert_eq!(client.rest(), ["PING"]);
    server.joined();
}

#[test]
fn more_than_500_header_values_are_answered_431_without_the_handler() {
    const PAGE: &str = "<h1>HTTP Error 431</h1><p>Request Header Field(s) Too Large</p>";
    let names = |count: usize| vec!["x-t"; count].join(",");
    // `:method`, `:scheme` and `:path` count
    let cases = [
        ("500 values", 497, 0, "200"),
        ("501 values", 498, 0, "431"),
        ("500 announced trailers", 0, 500, "200"),
        ("501 announced trailers", 0, 501, "431"),
    ];
    let server = Running::start(api());
    let mut client = server.h2();
    for (index, (name, fields, announced, status)) in cases.into_iter().enumerate() {
        let trailers = names(announced);
        let mut more = vec![("x-a", "1"); fields];
        if announced > 0 {
            more.push(("trailer", &trailers));
        }
        let stream = u32::try_from(index).unwrap() * 2 + 1;
        let head = client.head(stream, "GET", "/", &more, true);
        client.send(&head);
        let answer = client.answers(1).remove(&stream).unwrap();
        assert_eq!(answer.status, status, "{name}");
        if status == "431" {
            assert_eq!(answer.body, PAGE.as_bytes(), "{name}");
            assert_eq!(
                answer.headers["content-type"], "text/html; charset=utf-8",
                "{name}"
            );
        }
    }
    drop(client);
    server.joined();
}

/// What the server says to `flood` before it closes.
fn flooded(
    flood: impl FnOnce(&mut support::h2::H2<std::net::TcpStream>) -> Vec<u8>,
) -> Vec<String> {
    let server = Running::start(api());
    let mut client = server.h2();
    let bytes = flood(&mut client);
    // the server may close before it has read all of it
    let _ = std::io::Write::write_all(&mut client.io, &bytes);
    let said = client.rest();
    server.until(|stats| stats.connections() == 0 && stats.requests() == 0);
    let log = server.joined();
    assert_eq!(log.lines_with("a connection ended with an error"), 1);
    said
}

#[test]
fn a_rapid_reset_flood_closes_the_connection() {
    let said = flooded(|client| {
        let mut bytes = Vec::new();
        for index in 0..100 {
            let stream = 1 + 2 * index;
            bytes.extend(client.head(stream, "GET", "/stuck", &[], true));
            sr_h2::frame::write_frame(&mut bytes, 3, 0, stream, &8_u32.to_be_bytes());
        }
        bytes
    });
    let last = said.last().unwrap();
    assert!(
        last.starts_with("GOAWAY(") && last.ends_with(",11)"),
        "{said:?}"
    );
}

#[test]
fn a_continuation_flood_closes_the_connection() {
    let said = flooded(|_| {
        let mut bytes = Vec::new();
        sr_h2::frame::write_frame(&mut bytes, 1, 1, 1, &[0x82]);
        for _ in 0..100 {
            sr_h2::frame::write_frame(&mut bytes, CONTINUATION, 0, 1, &[0x86]);
        }
        bytes
    });
    assert_eq!(said, ["GOAWAY(0,11)"]);
}

#[test]
fn a_frame_out_of_place_closes_the_connection() {
    let said = flooded(|_| {
        let mut bytes = Vec::new();
        sr_h2::frame::write_frame(&mut bytes, SETTINGS, 0, 1, &[]);
        bytes
    });
    assert_eq!(said, ["GOAWAY(0,1)".to_owned()]);
}

#[test]
fn prior_knowledge_needs_h2c_on_a_cleartext_listener() {
    let server = Running::start(Limits::api(false, DEFAULT_DRAIN));
    let mut client = server.client();
    client.send(sr_h2::frame::PREFACE);
    let said = client.rest();
    assert!(said.is_empty() || said.starts_with(b"HTTP/1."), "{said:?}");
    server.joined();
}

#[test]
fn a_listener_with_h2c_still_answers_http1() {
    let server = Running::start(api());
    for request in [
        &b"GET / HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n"[..],
        b"PUT /x HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n",
    ] {
        let mut client = server.client();
        // the first octet alone, so that the choice takes more than one read
        client.send(&request[..1]);
        client.send(&request[1..]);
        assert!(client.rest().ends_with(b"ok"));
    }
    server.joined();
}

/// As `net/http`: only the whole preface is HTTP/2; anything else is read as HTTP/1.1.
#[test]
fn a_wrong_preface_is_read_as_http1() {
    let cases: [(&str, &[u8], &str); 3] = [
        (
            "wrong from the fifth byte",
            b"PRI * HTTP/1.9\r\nhost: x\r\n\r\n",
            "HTTP/1.1 400 Bad Request\r\n",
        ),
        (
            "wrong after the request line",
            b"PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n",
            "HTTP/1.1 400 Bad Request\r\n",
        ),
        (
            "an HTTP/1.1 method",
            b"PRI / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\n",
        ),
    ];
    let server = Running::start(api());
    for (name, request, want) in cases {
        let mut client = server.client();
        client.send(request);
        let rest = String::from_utf8_lossy(&client.rest()).into_owned();
        assert!(rest.starts_with(want), "{name}: {rest:?}");
    }
    server.joined();
}

#[test]
fn a_preface_in_pieces_is_not_held_to_the_header_time() {
    let server = Running::start(api());
    let mut client: Client = server.client();
    client.send(b"PRI * HT");
    server.settled();
    client.send(b"TP/2.0\r\n\r\nSM\r\n\r\n");
    client.send(&[0, 0, 0, 4, 0, 0, 0, 0, 0]);
    let mut first = [0; 9];
    std::io::Read::read_exact(&mut client.0, &mut first).unwrap();
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(30));
    assert_eq!(server.stats.connections(), 1);
    drop(client);
    server.until(|stats| stats.connections() == 0);
    server.joined();
}

#[test]
fn an_unfinished_preface_is_cut_at_the_header_time() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"PR");
    server.settled();
    server.timer.advance(secs(10) - MS);
    assert!(server.timer.sleepers() >= 1);
    server.timer.advance(MS);
    assert_eq!(client.rest(), b"");
    server.joined();
}

#[test]
fn the_stop_closes_a_connection_that_has_not_chosen_its_protocol() {
    let mut server = Running::start(api());
    let mut client = server.client();
    client.send(b"PR");
    server.settled();
    server.stop();
    assert_eq!(client.rest(), b"");
    server.joined();
}

#[test]
fn the_window_of_an_unread_body_comes_back_to_the_connection() {
    let server = Running::start(api());
    let mut client = server.h2();
    let part = vec![0; 16_384];
    // three bodies of 512 KiB that nobody reads do not fit the connection's 1 MiB unless it is given back
    for stream in [1, 3, 5] {
        client.request(stream, "POST", "/refuse", false);
        for _ in 0..32 {
            client.data(stream, &part, false);
        }
        // data that arrives after the reset is written is answered `STREAM_CLOSED`, by timing
        let mut word = || loop {
            let word = client.word().unwrap();
            if !word.ends_with(",5)") {
                return word;
            }
        };
        assert_eq!(word(), format!("HEADERS({stream},end)"));
        assert_eq!(word(), format!("RST({stream},0)"));
    }
    drop(client);
    server.joined();
}

#[test]
fn an_h2c_stream_is_told_its_peer_and_that_the_socket_sends_without_delay() {
    let server = Running::start(api());
    let mut client = server.h2();
    client.get(1, "/peer");
    assert_eq!(client.answers(1)[&1].body, b"127.0.0.1 true");
    drop(client);
    server.joined();
}

/// `firstSettingsTimeout` of Go: the connection is closed, with no `GOAWAY`, when no frame follows the preface.
#[test]
fn a_preface_that_no_settings_follow_is_closed_after_two_seconds() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(PREFACE);
    // the server writes its SETTINGS only once it waits for these, so the clock may move from here
    let mut client = support::h2::H2::resume(client.0);
    assert!(matches!(client.frame(), Some((head, _)) if head.kind == SETTINGS));
    server.settled();
    server.timer.advance(secs(2) - MS);
    assert_eq!(server.stats.connections(), 1);
    server.timer.advance(MS);
    let rest = Client(client.io).rest();
    let kinds = support::h2::kinds(&rest);
    assert!(!kinds.contains(&GOAWAY), "{kinds:?}");
    server.until(|stats| stats.connections() == 0);
    server.joined();
}

#[test]
fn settings_in_time_keep_the_connection() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(PREFACE);
    server.settled();
    server.timer.advance(secs(2) - MS);
    let mut settings = Vec::new();
    write_frame(&mut settings, SETTINGS, 0, 0, &[]);
    client.send(&settings);
    let mut client = support::h2::H2::resume(client.0);
    while !matches!(client.frame(), Some((head, _)) if head.kind == SETTINGS && head.flags == 1) {}
    server.timer.advance(secs(10));
    client.get(1, "/");
    assert_eq!(client.answers(1)[&1].body, b"ok");
    drop(client);
    server.joined();
}

/// The `ReadTimeout` of Go on a stream, at semaffore's value: the body fails to be read and the stream is over.
#[test]
fn a_body_that_stops_is_failed_after_the_read_time() {
    let cases = [("stops", false, "400"), ("ends just in time", true, "200")];
    for (name, ends, status) in cases {
        let server = Running::start(api());
        let mut client = server.h2();
        client.request(1, "POST", "/echo", false);
        client.data(1, b"ab", false);
        server.until(|stats| stats.requests() == 1);
        server.timer.wait_for_sleepers(1);
        server.timer.advance(secs(30) - MS);
        assert_eq!(server.stats.requests(), 1, "{name}");
        if ends {
            client.data(1, b"cd", true);
        } else {
            server.timer.advance(MS);
        }
        let answer = client.answers(1).remove(&1).unwrap();
        assert_eq!(answer.status, status, "{name}");
        if !ends {
            assert_eq!(client.word().unwrap(), "RST(1,0)", "{name}");
        }
        server.until(|stats| stats.requests() == 0);
        drop(client);
        server.joined();
    }
}
