//! A TLS listener over sockets: HTTPS over HTTP/1.1, plain HTTP on the port, the handshake limits and the reload.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::TimerWaiter;
use sr_http::listen::{Limits, TlsListener, DEFAULT_DRAIN};
use sr_http::tls::{CertRegistry, CertSource, Identity, TlsSettings, DEFAULT_INTERVAL};
use sr_rt::{ManualTimer, Runtime};
use sr_tls::{
    ClientSettings, ClientTls, PlainRead, Protocol, Rustls, TlsBackend, TlsSession, Version,
};
use support::server::{Client, Running};
use support::{at, certs, logger, Certs, Dir};

struct Listener {
    server: Running,
    certs: Certs,
    dir: Dir,
    reload: Arc<ManualTimer>,
    registry: Arc<CertRegistry>,
}

fn start(bound: impl FnOnce(TlsListener) -> TlsListener) -> Listener {
    let runtime = Runtime::new(2).unwrap();
    let (dir, certs) = (Dir::new(), certs());
    let (cert_file, key_file) = dir.write(&certs);
    let settings = TlsSettings {
        name: "api".to_owned(),
        source: CertSource::Files {
            cert_file,
            key_file,
        },
        min_tls13: false,
        http2: false,
    };
    let registry = Arc::new(CertRegistry::default());
    let identity = runtime
        .block_on(Identity::load(
            &runtime.handle(),
            settings,
            Arc::clone(&registry),
            at(1_700_000_000),
            logger().0,
        ))
        .unwrap();
    let reload = Arc::new(ManualTimer::new());
    let tls = bound(TlsListener::new(
        identity,
        Arc::new(TimerWaiter::new(reload.clone())),
    ));
    let server = Running::on(runtime, Limits::api(DEFAULT_DRAIN), Some(tls));
    Listener {
        server,
        certs,
        dir,
        reload,
        registry,
    }
}

/// Sends `request` over a new session and gives back all that comes until the end.
fn https(listener: &Listener, ca: &[u8], request: &[u8]) -> Result<String, String> {
    let config = Rustls
        .client(&ClientSettings::new(
            false,
            ca,
            &[Protocol::Http11],
            Version::Tls13,
        ))
        .unwrap();
    let mut session = config.session("localhost").unwrap();
    let mut socket = listener.server.client().0;
    let mut sent = false;
    let mut answer = Vec::new();
    let mut room = vec![0; 16 * 1024];
    loop {
        if !sent && !session.is_handshaking() {
            assert_eq!(session.write_plain(request), request.len());
            sent = true;
        }
        while session.wants_write() {
            let length = session.write_tls(&mut room);
            socket.write_all(&room[..length]).unwrap();
        }
        match session
            .read_plain(&mut room)
            .map_err(|error| error.to_string())?
        {
            PlainRead::Data(length) => answer.extend_from_slice(&room[..length]),
            PlainRead::CleanEof => return Ok(String::from_utf8(answer).unwrap()),
            PlainRead::UncleanEof => return Err("cut".to_owned()),
            PlainRead::WouldBlock => {
                let length = socket.read(&mut room).unwrap();
                if length == 0 {
                    session.transport_eof();
                }
                let mut rest = &room[..length];
                while !rest.is_empty() {
                    let taken = session.read_tls(rest);
                    assert!(taken > 0);
                    rest = &rest[taken..];
                    session.process().map_err(|error| error.to_string())?;
                }
                session.process().map_err(|error| error.to_string())?;
            }
        }
    }
}

const GET: &[u8] = b"GET / HTTP/1.1\r\nconnection: close\r\n\r\n";

#[test]
fn https_answers_and_ends_with_close_notify() {
    let listener = start(|tls| tls);
    let answer = https(&listener, &listener.certs.ca, GET).unwrap();
    assert!(
        answer.starts_with("HTTP/1.1 200 OK\r\n") && answer.ends_with("ok"),
        "{answer}"
    );
    listener.server.joined();
}

#[test]
fn a_large_body_goes_both_ways_under_tls() {
    let listener = start(|tls| tls);
    let body = "a".repeat(48 * 1024);
    let request = format!(
        "POST /echo HTTP/1.1\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    );
    let answer = https(&listener, &listener.certs.ca, request.as_bytes()).unwrap();
    assert!(answer.ends_with(&body), "{}", answer.len());
    listener.server.joined();
}

#[test]
fn plain_http_on_the_tls_port_gets_the_answer_of_net_http() {
    let listener = start(|tls| tls);
    let mut client = listener.server.client();
    client.send(b"GET /");
    assert_eq!(client.rest(), sr_tls::PLAIN_HTTP_ANSWER);
    listener
        .server
        .until(|stats| stats.handshake_failures() == 1);
    let log = listener.server.joined();
    assert_eq!(log.lines_with("a tls handshake did not complete"), 1);
}

#[test]
fn a_client_that_never_finishes_the_handshake_is_cut_after_thirty_seconds() {
    let listener = start(|tls| tls);
    let server = &listener.server;
    let mut client = server.client();
    client.send(b"\x16\x03\x01");
    server.settled();
    server
        .timer
        .advance(Duration::from_secs(30) - Duration::from_millis(1));
    assert!(server.timer.sleepers() >= 1);
    server.timer.advance(Duration::from_millis(1));
    assert_eq!(client.rest(), b"");
    server.until(|stats| stats.handshake_failures() == 1 && stats.connections() == 0);
    listener.server.joined();
}

#[test]
fn a_full_set_of_old_silent_handshakes_loses_its_oldest_to_a_new_client() {
    let listener = start(|tls| tls.with_max_pending_handshakes(2));
    let server = &listener.server;
    let mut first = server.client();
    server.until(|stats| stats.connections() == 1);
    server.timer.wait_for_sleepers(1);
    let second = server.client();
    server.until(|stats| stats.connections() == 2);
    server.timer.wait_for_sleepers(2);
    let waiting = server.client();
    // the two handshake limits and the grace of the oldest
    server.timer.wait_for_sleepers(3);
    server
        .timer
        .advance(Duration::from_secs(3) - Duration::from_millis(1));
    assert_eq!(server.stats.handshake_failures(), 0);
    server.timer.advance(Duration::from_millis(1));
    assert_eq!(first.rest(), b"");
    server.until(|stats| stats.handshake_failures() == 1 && stats.connections() == 2);
    drop(waiting);
    drop(second);
    server.until(|stats| stats.handshake_failures() == 3 && stats.connections() == 0);
    listener.server.joined();
}

#[test]
fn a_new_pair_is_served_to_new_connections() {
    let listener = start(|tls| tls);
    let next = certs();
    listener.reload.wait_for_sleepers(1);
    let before = listener.registry.snapshot()[0].fingerprint().to_owned();
    listener.dir.write(&next);
    listener.reload.advance(DEFAULT_INTERVAL);
    listener.reload.wait_for_sleepers(1);
    assert_ne!(listener.registry.snapshot()[0].fingerprint(), before);
    assert!(https(&listener, &next.ca, GET).unwrap().ends_with("ok"));
    let old = https(&listener, &listener.certs.ca, GET).unwrap_err();
    // the two test authorities have one name, so the old one finds a bad signature
    assert!(old.contains("invalid peer certificate"), "{old}");
    listener.server.joined();
}

#[test]
fn the_stop_ends_handshakes_in_progress_within_the_drain() {
    let mut listener = start(|tls| tls);
    let mut client = Client::connect(listener.server.address);
    listener.server.settled();
    listener.server.stop();
    listener.server.timer.wait_for_sleepers(2);
    listener.server.timer.advance(DEFAULT_DRAIN);
    assert_eq!(client.rest(), b"");
    listener.server.joined();
}
