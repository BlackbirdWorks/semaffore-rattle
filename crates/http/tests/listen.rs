//! The accept loop over sockets on a manual clock: the limits, the drain and what is left behind (`limits.rs`).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::time::Duration;

use sr_http::listen::{Limits, DEFAULT_DRAIN};
use support::server::{Client, Running, BIG};

const MS: Duration = Duration::from_millis(1);

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn api() -> Limits {
    Limits::api(false, DEFAULT_DRAIN)
}

/// The connection is held a millisecond before `limit` from now and closed at it, with nothing written.
fn cut_after(server: &Running, client: &mut Client, limit: Duration) {
    server.timer.wait_for_sleepers(1);
    server.timer.advance(limit - MS);
    assert!(server.timer.sleepers() >= 1, "a limit fired early");
    assert_eq!(server.stats.connections(), 1);
    server.timer.advance(MS);
    assert_eq!(client.rest(), b"");
    server.until(|stats| stats.connections() == 0);
}

#[test]
fn requests_are_answered_kept_alive_and_pipelined() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\nPOST /echo HTTP/1.1\r\nhost: a\r\ncontent-length: 3\r\n\r\nabc");
    let (head, body) = client.answer();
    assert!(
        head.starts_with("HTTP/1.1 200 OK\r\ncontent-length: 2\r\ndate: "),
        "{head}"
    );
    assert!(head.trim_end().ends_with(" GMT"), "{head}");
    assert_eq!(body, b"ok");
    assert_eq!(client.answer().1, b"abc");
    client.send(
        b"POST /echo HTTP/1.1\r\nhost: a\r\ntransfer-encoding: chunked\r\n\r\n2\r\nde\r\n0\r\n\r\n",
    );
    assert_eq!(client.answer().1, b"de");
    client.send(b"HEAD / HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n");
    let rest = String::from_utf8(client.rest()).unwrap();
    assert!(rest.contains("content-length: 2\r\n") && rest.contains("connection: close\r\n"));
    assert!(rest.ends_with("\r\n\r\n"), "{rest}");
    server.joined();
}

#[test]
fn a_continue_is_sent_when_the_body_is_first_read() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(
        b"POST /echo HTTP/1.1\r\nhost: a\r\ncontent-length: 2\r\nexpect: 100-continue\r\n\r\n",
    );
    assert_eq!(client.answer().0, "HTTP/1.1 100 Continue\r\n\r\n");
    client.send(b"hi");
    assert_eq!(client.answer().1, b"hi");
    server.joined();
}

#[test]
fn a_refusal_leaves_the_body_unread_and_closes() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(
        b"POST /refuse HTTP/1.1\r\nhost: a\r\ncontent-length: 1000\r\nexpect: 100-continue\r\n\r\n",
    );
    let rest = String::from_utf8(client.rest()).unwrap();
    assert!(
        rest.starts_with("HTTP/1.1 401 Unauthorized\r\nconnection: close\r\n"),
        "{rest}"
    );
    server.joined();
}

#[test]
fn what_is_no_request_is_refused() {
    let cases: [(&str, Vec<u8>, &str); 3] = [
        (
            "bad line",
            b"GET /\r\n\r\n".to_vec(),
            "HTTP/1.1 400 Bad Request\r\n",
        ),
        (
            "too many headers",
            format!(
                "GET / HTTP/1.1\r\nhost: a\r\n{}\r\n",
                "a: b\r\n".repeat(501)
            )
            .into_bytes(),
            "HTTP/1.1 431 Request Header Fields Too Large\r\n",
        ),
        (
            "h2 preface",
            b"PRI * HTTP/2.0\r\n\r\n".to_vec(),
            "HTTP/1.1 400 Bad Request\r\n",
        ),
    ];
    let server = Running::start(api());
    for (name, request, want) in cases {
        let mut client = server.client();
        client.send(&request);
        let rest = String::from_utf8(client.rest()).unwrap();
        assert!(rest.starts_with(want), "{name}: {rest}");
        assert_eq!(rest.is_empty(), want.is_empty(), "{name}");
    }
    server.joined();
}

#[test]
fn a_client_that_stops_inside_the_headers_is_cut_after_ten_seconds() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET / HTTP/1.1\r\nhost: x\r\n");
    server.settled();
    cut_after(&server, &mut client, secs(10));
    server.joined();
}

#[test]
fn a_silent_kept_alive_connection_is_closed_after_the_idle_time() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\n");
    client.answer();
    server.until(|stats| stats.requests() == 0);
    cut_after(&server, &mut client, secs(120));
    server.joined();
}

#[test]
fn a_slow_header_after_an_idle_time_is_cut_ten_seconds_after_its_first_byte() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\n");
    client.answer();
    server.until(|stats| stats.requests() == 0);
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(100));
    client.send(b"G");
    server.until(|stats| stats.resumed() == 1);
    cut_after(&server, &mut client, secs(10));
    server.joined();
}

#[test]
fn a_body_that_is_not_finished_in_the_read_time_cuts_with_no_status() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"POST /echo HTTP/1.1\r\nhost: a\r\ncontent-length: 5\r\n\r\nab");
    server.until(|stats| stats.requests() == 1);
    // the read limit and the write limit
    server.timer.wait_for_sleepers(2);
    cut_after(&server, &mut client, secs(30));
    server.joined();
}

#[test]
fn an_answer_that_does_not_come_in_the_write_time_cuts_the_connection() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET /stuck HTTP/1.1\r\nhost: a\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    server.timer.wait_for_sleepers(2);
    server.timer.advance(secs(30));
    server.timer.wait_for_sleepers(1);
    cut_after(&server, &mut client, secs(30));
    server.joined();
}

#[test]
fn a_client_that_stops_reading_is_cut_at_the_write_time() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET /big HTTP/1.1\r\nhost: a\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(60));
    server.until(|stats| stats.connections() == 0);
    assert!(client.rest().len() < BIG);
    server.joined();
}

#[test]
fn a_client_that_leaves_drops_its_handler() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET /stuck HTTP/1.1\r\nhost: a\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    drop(client);
    server.until(|stats| stats.connections() == 0);
    server.joined();
}

#[test]
fn the_stop_closes_idle_connections_and_lets_a_request_finish() {
    let mut server = Running::start(api());
    let mut idle = server.client();
    idle.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\n");
    idle.answer();
    server.until(|stats| stats.requests() == 0);
    let mut busy = server.client();
    busy.send(b"POST /echo HTTP/1.1\r\nhost: a\r\ncontent-length: 2\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    server.stop();
    assert_eq!(idle.rest(), b"");
    busy.send(b"ok");
    let answer = String::from_utf8(busy.rest()).unwrap();
    assert!(
        answer.contains("connection: close\r\n") && answer.ends_with("ok"),
        "{answer}"
    );
    let log = server.joined();
    assert_eq!(log.lines_with("hard stop"), 0);
}

#[test]
fn a_stuck_request_does_not_hold_the_stop_past_the_drain_bound() {
    let mut server = Running::start(Limits::ops(false, secs(5)));
    let mut client = server.client();
    client.send(b"GET /stuck HTTP/1.1\r\nhost: a\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    // the read limit; the ops listener has no write limit
    server.timer.wait_for_sleepers(1);
    server.stop();
    server.timer.wait_for_sleepers(2);
    server.timer.advance(secs(5));
    assert_eq!(client.rest(), b"");
    let log = server.joined();
    assert_eq!(
        log.lines_with("requests in flight were cut connections=1 in_flight_requests=1"),
        1
    );
}

/// Both ends of a connection are in this process, and no test may need more than 2,000 descriptors.
const HELD: usize = 900;

#[test]
fn idle_connections_held_900_at_once_drain_and_leave_nothing() {
    let mut server = Running::start(api());
    let clients: Vec<Client> = (0..HELD).map(|_| server.client()).collect();
    server.until(|stats| stats.connections() == HELD);
    server.stop();
    // none has sent a request: each keeps its header limit, and the drain ends first
    server.timer.wait_for_sleepers(HELD + 1);
    server.timer.advance(DEFAULT_DRAIN);
    let log = server.joined();
    assert_eq!(log.lines_with("no request in flight"), 1);
    drop(clients);
}

#[test]
fn silent_connections_in_waves_of_900_are_all_closed_by_the_header_limit() {
    let server = Running::start(api());
    // 5,400 in all: what one wave leaves behind would show in the next
    for wave in 0..6 {
        let clients: Vec<Client> = (0..HELD).map(|_| server.client()).collect();
        server.until(|stats| stats.connections() == HELD);
        server.timer.wait_for_sleepers(HELD);
        server.timer.advance(secs(10));
        server.until(|stats| stats.connections() == 0);
        assert_eq!(server.timer.sleepers(), 0, "wave {wave}");
        drop(clients);
    }
    server.joined();
}

#[test]
fn an_ipv4_client_of_a_socket_of_both_families_is_an_ipv4_address_without_delay() {
    let server = Running::bound("[::]:0", api());
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], server.address.port()));
    let mut client = Client::connect(address);
    client.send(b"GET /peer HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n");
    let rest = String::from_utf8(client.rest()).unwrap();
    assert!(rest.ends_with("\r\n\r\n127.0.0.1 true"), "{rest}");
    server.joined();
}

#[test]
fn the_read_limit_counts_from_the_first_byte_of_the_head() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"POST /echo HTTP/1.1\r\nhost: a\r\ncontent-length: 2\r\n");
    server.settled();
    server.timer.advance(secs(9));
    client.send(b"\r\na");
    server.until(|stats| stats.requests() == 1);
    server.timer.wait_for_sleepers(1);
    server.timer.advance(secs(21) - MS);
    assert_eq!(server.stats.requests(), 1);
    server.timer.advance(MS);
    assert_eq!(client.rest(), b"");
    server.joined();
}

#[test]
fn a_drain_closes_a_connection_with_a_partial_next_head() {
    let mut server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\nGET /");
    assert_eq!(client.answer().1, b"ok");
    server.stop();
    assert_eq!(client.rest(), b"");
    server.joined();
}

#[test]
fn the_ops_listener_has_no_write_limit_over_http1() {
    let server = Running::start(Limits::ops(false, DEFAULT_DRAIN));
    let mut client = server.client();
    client.send(b"GET /stuck HTTP/1.1\r\nhost: a\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    server.timer.advance(secs(300));
    assert_eq!(server.stats.requests(), 1);
    drop(client);
    server.until(|stats| stats.connections() == 0);
    server.joined();
}

#[test]
fn a_reader_that_is_slow_but_finishes_inside_the_write_time_gets_the_whole_body() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET /big HTTP/1.1\r\nhost: a\r\n\r\n");
    server.until(|stats| stats.requests() == 1);
    server.timer.advance(secs(50));
    assert_eq!(client.answer().1.len(), BIG);
    drop(client);
    server.joined();
}

#[test]
fn a_second_request_after_a_long_idle_time_is_served() {
    let server = Running::start(api());
    let mut client = server.client();
    client.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\n");
    assert_eq!(client.answer().1, b"ok");
    server.until(|stats| stats.requests() == 0);
    server.timer.advance(secs(100));
    client.send(b"GET / HTTP/1.1\r\nhost: a\r\n\r\n");
    assert_eq!(client.answer().1, b"ok");
    drop(client);
    server.joined();
}

#[test]
fn the_header_limits_are_those_of_semaphore() {
    const LIMIT: usize = (1 << 20) + 4096;
    let lines = |count: usize| {
        let more = "a: v\r\n".repeat(count - 2);
        format!("GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n{more}\r\n")
    };
    let filled = |start: &str, length: usize, end: &str| {
        let value = "a".repeat(length - start.len() - end.len());
        format!("{start}{value}{end}")
    };
    let whole = "GET / HTTP/1.1\r\nhost: a\r\nconnection: close\r\nv: ";
    let ok = "HTTP/1.1 200 OK";
    let refused = "HTTP/1.1 431 Request Header Fields Too Large";
    let cases = [
        ("101 lines", lines(101), ok),
        ("500 lines", lines(500), ok),
        ("501 lines", lines(501), refused),
        ("head at the limit", filled(whole, LIMIT, "\r\n\r\n"), ok),
        (
            "unfinished head at the limit",
            filled("GET / HTTP/1.1\r\nhost: a\r\nv: ", LIMIT, ""),
            refused,
        ),
    ];
    let server = Running::start(api());
    for (name, request, want) in cases {
        let mut client = server.client();
        client.send(request.as_bytes());
        let rest = String::from_utf8(client.rest()).unwrap();
        assert_eq!(rest.split("\r\n").next(), Some(want), "{name}");
    }
    server.joined();
}

/// `net/http` refuses an HTTP/1.1 request that names no host, with these bytes, and closes the connection.
#[test]
fn a_request_of_http11_without_a_host_is_refused_as_net_http_does() {
    const REFUSED: &str = "HTTP/1.1 400 Bad Request: missing required Host header\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\n\r\n400 Bad Request: missing required Host header";
    let cases = [
        ("a get", "GET / HTTP/1.1\r\n\r\n", true),
        ("a head", "HEAD / HTTP/1.1\r\n\r\n", true),
        ("the absolute form", "GET http://a/ HTTP/1.1\r\n\r\n", true),
        (
            "ahead of an expectation",
            "POST /echo HTTP/1.1\r\ncontent-length: 1\r\nexpect: 100-continue\r\n\r\n",
            true,
        ),
        (
            "an empty host",
            "GET / HTTP/1.1\r\nhost:\r\nconnection: close\r\n\r\n",
            false,
        ),
        ("http 1.0", "GET / HTTP/1.0\r\n\r\n", false),
        (
            "connect",
            "CONNECT a:443 HTTP/1.1\r\nconnection: close\r\n\r\n",
            false,
        ),
    ];
    let server = Running::start(api());
    for (name, request, refused) in cases {
        let mut client = server.client();
        client.send(request.as_bytes());
        let answer = String::from_utf8(client.rest()).unwrap();
        if refused {
            assert_eq!(answer, REFUSED, "{name}");
        } else {
            assert!(answer.contains(" 200 OK\r\n"), "{name}: {answer}");
        }
    }
    server.joined();
}
