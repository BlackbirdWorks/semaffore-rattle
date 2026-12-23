#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_http1::{HeaderMap, ParseError};
use sr_httpclient::{
    Cause, Config, HttpClient, HttpError, HttpRequest, HttpSend, Method, RequestHook, RequestSpan,
    Url,
};
use support::{always, answer, Harness, Reply, Script};

#[test]
fn requests_arrive_as_written() {
    let harness = Harness::new();
    let server = harness.server(always(answer("ok")));
    let client = harness.client(Config::default());
    let host = format!("127.0.0.1:{}", server.port);
    for (name, method, body, length) in [
        ("get", Method::Get, "", None),
        ("head", Method::Head, "", None),
        ("post", Method::Post, "a=1", Some("3")),
        ("empty post", Method::Post, "", Some("0")),
        ("put", Method::Put, "", Some("0")),
    ] {
        let mut request = HttpRequest::new(method, server.url("/a%20b?x=1&y="), 100);
        request.headers.append("X-One", "1").expect(name);
        request.body.0 = body.into();
        let response = harness.send(&client, request).expect(name);
        let want: &[u8] = if method == Method::Head { b"" } else { b"ok" };
        assert_eq!((response.status, &response.body[..]), (200, want), "{name}");
        let seen = server.seen().pop().expect(name);
        assert_eq!(
            (
                seen.method.as_str(),
                seen.target.as_str(),
                &seen.body[..],
                seen.header("host"),
                seen.header("x-one"),
                seen.header("content-length"),
            ),
            (
                method.name(),
                "/a%20b?x=1&y=",
                body.as_bytes(),
                Some(host.as_str()),
                Some("1"),
                length,
            ),
            "{name}"
        );
    }
    harness.finish(client, vec![server]);
}

#[test]
fn every_framing_of_an_answer_is_read() {
    struct Case {
        name: &'static str,
        method: Method,
        wire: &'static str,
        close: bool,
        status: u16,
        body: &'static str,
        kept: usize,
    }
    let case = |name, method, wire, close, status, body, kept| Case {
        name,
        method,
        wire,
        close,
        status,
        body,
        kept,
    };
    use Method::{Get, Head};
    let cases = [
        case("content-length", Get, "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello", false, 200, "hello", 1),
        case("chunked", Get, "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n3\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n", false, 200, "hello", 1),
        case("until close", Get, "HTTP/1.1 200 OK\r\n\r\nhello", true, 200, "hello", 0),
        case("interim answers", Get, "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok", false, 200, "ok", 1),
        case("head", Head, "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n", false, 200, "", 1),
        case("no content", Get, "HTTP/1.1 204 No Content\r\n\r\n", false, 204, "", 1),
        case("error status", Get, "HTTP/1.1 404 Not Found\r\ncontent-length: 2\r\n\r\nno", false, 404, "no", 1),
        case("redirect is not followed", Get, "HTTP/1.1 302 Found\r\nlocation: /b\r\ncontent-length: 0\r\n\r\n", false, 302, "", 1),
        case("server closes", Get, "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 2\r\n\r\nok", false, 200, "ok", 0),
        case("http 1.0", Get, "HTTP/1.0 200 OK\r\ncontent-length: 2\r\n\r\nok", false, 200, "ok", 0),
        case("bytes after the answer", Get, "HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nokHTTP", false, 200, "ok", 0),
    ];
    for case in cases {
        let harness = Harness::new();
        let (wire, close) = (case.wire.as_bytes().to_vec(), case.close);
        let server = harness.server(Arc::new(move |_, _| {
            if close {
                Reply::SendThenClose(wire.clone())
            } else {
                Reply::Send(wire.clone())
            }
        }));
        let client = harness.client(Config::default());
        let request = HttpRequest::new(case.method, server.url("/"), 100);
        let response = harness.send(&client, request).expect(case.name);
        assert_eq!(
            (
                response.status,
                &response.body[..],
                client.idle_connections()
            ),
            (case.status, case.body.as_bytes(), case.kept),
            "{}",
            case.name
        );
        harness.finish(client, vec![server]);
    }
}

#[test]
fn a_bad_answer_is_a_typed_error_and_closes_the_connection() {
    struct Case {
        name: &'static str,
        wire: String,
        want: HttpError,
    }
    let after = |cause| HttpError::after_head(cause, 200);
    let head = "HTTP/1.1 200 OK\r\n";
    let case = |name, wire: String, want| Case { name, wire, want };
    let cases = [
        case(
            "announced body over the cap",
            format!("{head}content-length: 11\r\n\r\n01234567890"),
            after(Cause::BodyTooLarge),
        ),
        case(
            "chunked body over the cap",
            format!("{head}transfer-encoding: chunked\r\n\r\nb\r\n01234567890\r\n0\r\n\r\n"),
            after(Cause::BodyTooLarge),
        ),
        case(
            "unframed body over the cap",
            format!("{head}\r\n01234567890"),
            after(Cause::BodyTooLarge),
        ),
        case(
            "head over the cap",
            format!("{head}x: {}\r\n\r\n", "a".repeat(2000)),
            HttpError::new(Cause::Protocol(ParseError::HeadTooLarge)),
        ),
        case(
            "not http",
            "nonsense\r\n\r\n".to_owned(),
            HttpError::new(Cause::Protocol(ParseError::Version)),
        ),
        case(
            "closed before any byte",
            String::new(),
            HttpError::new(Cause::Closed),
        ),
        case(
            "closed in the head",
            head.to_owned(),
            HttpError::new(Cause::Closed),
        ),
        case(
            "closed in the body",
            format!("{head}content-length: 9\r\n\r\nabc"),
            after(Cause::Closed),
        ),
        case(
            "closed between chunks",
            format!("{head}transfer-encoding: chunked\r\n\r\n3\r\nabc\r\n"),
            after(Cause::Closed),
        ),
    ];
    for case in cases {
        let harness = Harness::new();
        let wire = case.wire.into_bytes();
        let server = harness.server(Arc::new(move |_, _| Reply::SendThenClose(wire.clone())));
        let client = harness.client(Config {
            max_head: 1024,
            ..Config::default()
        });
        let request = HttpRequest::new(Method::Get, server.url("/"), 10);
        let error = harness.send(&client, request).expect_err(case.name);
        assert_eq!(error, case.want, "{}", case.name);
        assert_eq!(client.open_connections(), 0, "{}", case.name);
        harness.finish(client, vec![server]);
    }
}

#[test]
fn an_address_that_takes_no_request_is_an_error() {
    let harness = Harness::new();
    let client = harness.client(Config::default());
    let free = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port")
        .port();
    for (name, url, want) in [
        (
            "refused",
            format!("http://127.0.0.1:{free}/"),
            Cause::Connect(std::io::ErrorKind::ConnectionRefused),
        ),
        (
            "no such name",
            "http://name.invalid/".to_owned(),
            Cause::Dns,
        ),
        (
            "https without tls",
            "https://127.0.0.1/".to_owned(),
            Cause::NoTls,
        ),
    ] {
        let url = Url::parse(&url).expect(name);
        let error = harness.get(&client, url).expect_err(name);
        assert_eq!(error, HttpError::new(want), "{name}");
        assert_eq!(client.open_connections(), 0, "{name}");
    }
    harness.finish(client, Vec::new());
}

#[test]
fn a_server_that_never_answers_is_timed_out() {
    for (name, sent, want) in [
        ("no answer", "", HttpError::new(Cause::Timeout)),
        (
            "half an answer",
            "HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\nabc",
            HttpError::new(Cause::Timeout),
        ),
    ] {
        let harness = Harness::new();
        let server = harness.server(Arc::new(move |_, _| Reply::Hang(sent.into())));
        let client = harness.client(Config::default());
        let task = harness.spawn_get(&client, server.url("/"));
        server.wait_for_request();
        harness.timer.advance(Duration::from_secs(29));
        assert!(!task.is_finished(), "{name}");
        harness.timer.advance(Duration::from_secs(1));
        let error = harness.rt.block_on(task).expect(name).expect_err(name);
        assert_eq!(error, want, "{name}");
        server.wait_for_closed(1);
        assert_eq!(client.open_connections(), 0, "{name}");
        harness.finish(client, vec![server]);
    }
}

#[test]
fn a_handshake_that_does_not_end_is_a_connect_timeout() {
    let harness = Harness::new();
    // a plain server answers no client hello
    let server = harness.server(always(answer("")));
    let client = harness.tls_client(
        Some(support::client_tls(&support::certs("localhost").ca)),
        Config::default(),
    );
    let task = harness.spawn_get(&client, server.tls_url("/"));
    support::until("the connection", || server.accepted() == 1);
    harness.timer.wait_for_sleepers(2);
    harness.timer.advance(Duration::from_secs(10));
    let error = harness.rt.block_on(task).expect("task").expect_err("error");
    assert_eq!(error, HttpError::new(Cause::ConnectTimeout));
    assert!(error.is_timeout());
    assert_eq!(client.open_connections(), 0);
    harness.finish(client, vec![server]);
}

#[test]
fn a_dropped_request_closes_its_connection() {
    let harness = Harness::new();
    let server = harness.server(Arc::new(|_, _| Reply::Hang(Vec::new())));
    let client = harness.client(Config::default());
    let task = harness.spawn_get(&client, server.url("/"));
    server.wait_for_request();
    assert_eq!(client.open_connections(), 1);
    task.abort();
    assert!(harness.rt.block_on(task).is_err());
    server.wait_for_closed(1);
    assert_eq!(
        (client.open_connections(), client.idle_connections()),
        (0, 0)
    );
    assert_eq!(harness.timer.sleepers(), 0);
    harness.finish(client, vec![server]);
}

#[test]
fn a_connection_is_used_again_until_it_has_been_idle_too_long() {
    let harness = Harness::new();
    let server = harness.server(always(answer("ok")));
    let client = harness.client(Config::default());
    for _ in 0..5 {
        harness.get(&client, server.url("/")).expect("answer");
    }
    assert_eq!((server.accepted(), client.idle_connections()), (1, 1));
    harness.timer.advance(Duration::from_secs(19));
    harness.get(&client, server.url("/")).expect("answer");
    assert_eq!(server.accepted(), 1);
    harness.timer.advance(Duration::from_secs(20));
    assert_eq!(
        (client.idle_connections(), client.open_connections()),
        (0, 0)
    );
    server.wait_for_closed(1);
    harness.get(&client, server.url("/")).expect("answer");
    assert_eq!(server.accepted(), 2);
    harness.finish(client, vec![server]);
}

#[test]
fn a_request_that_asks_to_close_is_not_pooled() {
    let harness = Harness::new();
    let server = harness.server(always(answer("ok")));
    let client = harness.client(Config::default());
    let mut request = HttpRequest::new(Method::Get, server.url("/"), 100);
    request
        .headers
        .append("connection", "close")
        .expect("header");
    harness.send(&client, request).expect("answer");
    assert_eq!(
        (client.idle_connections(), client.open_connections()),
        (0, 0)
    );
    harness.finish(client, vec![server]);
}

/// Answers the first request of the first connection, then does `then` with its second.
fn once_then(then: &'static str) -> Script {
    Arc::new(move |seen, nth| {
        if seen.connection == 0 && nth == 1 {
            Reply::SendThenClose(then.into())
        } else {
            Reply::Send(answer("ok"))
        }
    })
}

#[test]
fn a_stale_connection_is_retried_only_when_nothing_was_answered() {
    let closed = |status| match status {
        Some(status) => Err(HttpError::after_head(Cause::Closed, status)),
        None => Err(HttpError::new(Cause::Closed)),
    };
    let half_head = "HTTP/1.1 200";
    let half_body = "HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\nabc";
    for (name, method, then, want, connections) in [
        ("get", Method::Get, "", Ok(200), 2),
        ("put", Method::Put, "", Ok(200), 2),
        ("post is not sent twice", Method::Post, "", closed(None), 1),
        ("part of a head", Method::Get, half_head, closed(None), 1),
        (
            "part of a body",
            Method::Get,
            half_body,
            closed(Some(200)),
            1,
        ),
    ] {
        let harness = Harness::new();
        let server = harness.server(once_then(then));
        let client = harness.client(Config::default());
        harness.get(&client, server.url("/")).expect(name);
        let request = HttpRequest::new(method, server.url("/"), 100);
        let got = harness.send(&client, request).map(|answer| answer.status);
        assert_eq!(got, want, "{name}");
        assert_eq!(server.accepted(), connections, "{name}");
        harness.finish(client, vec![server]);
    }
}

#[test]
fn a_fresh_connection_is_not_retried() {
    let harness = Harness::new();
    let server = harness.server(Arc::new(|_, _| Reply::SendThenClose(Vec::new())));
    let client = harness.client(Config::default());
    let error = harness.get(&client, server.url("/")).expect_err("closed");
    assert_eq!(error, HttpError::new(Cause::Closed));
    assert_eq!((server.accepted(), server.requests()), (1, 1));
    harness.finish(client, vec![server]);
}

#[test]
fn the_pool_stays_bounded_under_many_requests_at_once() {
    let harness = Harness::new();
    let first = harness.server(always(answer("ok")));
    let second = harness.server(always(answer("ok")));
    let client = harness.client(Config {
        max_idle: 12,
        max_idle_per_host: 8,
        ..Config::default()
    });
    for (server, idle) in [(&first, 8), (&second, 12)] {
        let tasks: Vec<_> = (0..500)
            .map(|_| harness.spawn_get(&client, server.url("/")))
            .collect();
        for task in tasks {
            let response = harness.rt.block_on(task).expect("task").expect("answer");
            assert_eq!(response.status, 200);
        }
        assert_eq!(client.idle_connections(), idle);
        assert_eq!(client.open_connections(), idle);
    }
    harness.finish(client, vec![first, second]);
}

#[derive(Default)]
struct Hook(Arc<Mutex<Vec<String>>>);

struct Span(Arc<Mutex<Vec<String>>>);

impl RequestHook for Hook {
    fn start(&self, method: Method, url: &Url, headers: &mut HeaderMap) -> Box<dyn RequestSpan> {
        headers.append("traceparent", "00-a-b-01").expect("header");
        let line = format!("{} {}", method.name(), url.target());
        self.0.lock().expect("log").push(line);
        Box::new(Span(self.0.clone()))
    }
}

impl RequestSpan for Span {
    fn finish(self: Box<Self>, outcome: Result<u16, &HttpError>) {
        let line = match outcome {
            Ok(status) => status.to_string(),
            Err(error) => error.to_string(),
        };
        self.0.lock().expect("log").push(line);
    }
}

#[test]
fn the_hook_sees_each_request_and_may_name_it_to_the_server() {
    let harness = Harness::new();
    let server = harness.server(Arc::new(|seen, _| {
        if seen.target == "/hang" {
            Reply::Hang(Vec::new())
        } else {
            Reply::Send(answer("ok"))
        }
    }));
    let hook = Hook::default();
    let log = hook.0.clone();
    let client: Arc<HttpClient> = Arc::new(
        HttpClient::new(
            harness.handle(),
            harness.timer.clone(),
            None,
            Config::default(),
        )
        .with_hook(Arc::new(hook)),
    );
    harness.get(&client, server.url("/a")).expect("answer");
    assert_eq!(server.seen()[0].header("traceparent"), Some("00-a-b-01"));
    let deadline = harness.deadline();
    let sending = client.clone();
    let url = server.url("/hang");
    let task = harness.rt.spawn(async move {
        let request = HttpRequest::new(Method::Get, url, 10);
        sending.send(request, deadline).await
    });
    server.wait_for_request();
    server.wait_for_request();
    harness.timer.advance(Duration::from_secs(30));
    assert!(harness.rt.block_on(task).expect("task").is_err());
    assert_eq!(
        *log.lock().expect("log"),
        ["GET /a", "200", "GET /hang", "the request timeout passed"]
    );
    harness.finish(client, vec![server]);
}

#[test]
fn nothing_printed_holds_a_secret_of_a_request() {
    let url = Url::parse("http://h/p?token=verysecret").expect("url");
    let mut request = HttpRequest::new(Method::Post, url, 1);
    request
        .headers
        .append("authorization", "verysecret")
        .expect("header");
    request.body.0 = b"verysecret".to_vec();
    let printed = format!("{request:?}");
    assert!(!printed.contains("verysecret"), "{printed}");
    assert!(!printed.contains("118, 101"), "{printed}");
}
