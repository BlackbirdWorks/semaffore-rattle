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
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sr_core::poll::TimerWaiter;
use sr_h2::frame::PREFACE;
use sr_http::listen::{Limits, TlsListener, DEFAULT_DRAIN};
use sr_http::tls::{CertRegistry, CertSource, Identity, Redacted, TlsSettings, DEFAULT_INTERVAL};
use sr_rt::{ManualTimer, Runtime};
use sr_tls::SelfSignedSpec;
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
    listening(false, bound)
}

fn listening(http2: bool, bound: impl FnOnce(TlsListener) -> TlsListener) -> Listener {
    serving(http2, false, |files, _| files, bound)
}

/// A listener of the pair that `source` picks: the files written for the test, or another.
fn serving(
    http2: bool,
    min_tls13: bool,
    source: impl FnOnce(CertSource, &Certs) -> CertSource,
    bound: impl FnOnce(TlsListener) -> TlsListener,
) -> Listener {
    let runtime = Runtime::new(2).unwrap();
    let (dir, certs) = (Dir::new(), certs());
    let (cert_file, key_file) = dir.write(&certs);
    let settings = TlsSettings {
        name: "api".to_owned(),
        source: source(
            CertSource::Files {
                cert_file,
                key_file,
            },
            &certs,
        ),
        min_tls13,
        http2,
    };
    let registry = Arc::new(CertRegistry::default());
    // a generated certificate is dated from the start, and a client judges it by the real time
    let started = match &settings.source {
        CertSource::SelfSigned(_) => SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        CertSource::Files { .. } | CertSource::Pem { .. } => 1_700_000_000,
    };
    let identity = runtime
        .block_on(Identity::load(
            &runtime.handle(),
            settings,
            Arc::clone(&registry),
            at(started),
            logger().0,
        ))
        .unwrap();
    let reload = Arc::new(ManualTimer::new());
    let tls = bound(TlsListener::new(
        identity,
        Arc::new(TimerWaiter::new(reload.clone())),
    ));
    let server = Running::on(runtime, Limits::api(false, DEFAULT_DRAIN), Some(tls));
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

const GET: &[u8] = b"GET / HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n";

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
        "POST /echo HTTP/1.1\r\nhost: a\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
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

/// The bytes of a TLS session as a stream.
struct Tls {
    socket: std::net::TcpStream,
    session: sr_tls::RustlsSession,
}

impl Tls {
    fn connect(listener: &Listener, offered: &[Protocol]) -> Self {
        let socket = listener.server.client().0;
        Self::over(socket, &listener.certs.ca, offered, Version::Tls13).unwrap()
    }

    /// The handshake over `socket` of a client that trusts `ca` and speaks no version above `max`.
    fn over(
        socket: std::net::TcpStream,
        ca: &[u8],
        offered: &[Protocol],
        max: Version,
    ) -> std::io::Result<Self> {
        let config = Rustls
            .client(&ClientSettings::new(false, ca, offered, max))
            .unwrap();
        let session = config.session("localhost").unwrap();
        let mut stream = Self { socket, session };
        while stream.session.is_handshaking() {
            stream.push()?;
            if stream.session.is_handshaking() {
                stream.pull()?;
            }
        }
        stream.push()?;
        Ok(stream)
    }

    /// Sends `request` and gives back all that comes until the end.
    fn answer(mut self, request: &[u8]) -> String {
        self.write_all(request).unwrap();
        let mut answer = String::new();
        self.read_to_string(&mut answer).unwrap();
        answer
    }

    fn push(&mut self) -> std::io::Result<()> {
        let mut room = vec![0; 16 * 1024];
        while self.session.wants_write() {
            let length = self.session.write_tls(&mut room);
            self.socket.write_all(&room[..length])?;
        }
        Ok(())
    }

    fn pull(&mut self) -> std::io::Result<()> {
        let mut room = vec![0; 16 * 1024];
        let length = self.socket.read(&mut room)?;
        if length == 0 {
            self.session.transport_eof();
        }
        let mut rest = &room[..length];
        while !rest.is_empty() {
            let taken = self.session.read_tls(rest);
            rest = &rest[taken..];
            self.session.process().map_err(std::io::Error::other)?;
        }
        self.session.process().map_err(std::io::Error::other)
    }
}

impl Read for Tls {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        loop {
            match self
                .session
                .read_plain(buffer)
                .map_err(std::io::Error::other)?
            {
                PlainRead::Data(length) => return Ok(length),
                PlainRead::CleanEof | PlainRead::UncleanEof => return Ok(0),
                PlainRead::WouldBlock => self.pull()?,
            }
        }
    }
}

impl Write for Tls {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let taken = self.session.write_plain(data);
        self.push()?;
        Ok(taken)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.push()
    }
}

#[test]
fn alpn_picks_h2_or_http1_on_one_listener() {
    let listener = listening(true, |tls| tls);
    let both = [Protocol::H2, Protocol::Http11];
    let stream = Tls::connect(&listener, &both);
    assert_eq!(stream.session.alpn(), Some(Protocol::H2));
    let mut client = support::h2::H2::start(stream, &[]);
    client.get(1, "/");
    assert_eq!(client.answers(1)[&1].body, b"ok");
    drop(client);
    let mut old = Tls::connect(&listener, &[Protocol::Http11]);
    old.write_all(GET).unwrap();
    let mut answer = String::new();
    old.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    drop(old);
    listener.server.until(|stats| stats.connections() == 0);
    listener.server.joined();
}

/// `SR_HTTP_CURL=1`: the three ways of `curl` against the two kinds of listener.
#[test]
fn curl_speaks_to_the_listeners() {
    if std::env::var_os("SR_HTTP_CURL").is_none() {
        return;
    }
    let tls = listening(true, |tls| tls);
    let plain = Running::start(Limits::api(true, DEFAULT_DRAIN));
    let cases = [
        ("--http1.1", "http", plain.address, "1.1"),
        ("--http2-prior-knowledge", "http", plain.address, "2"),
        ("--http2", "https", tls.server.address, "2"),
        ("--http1.1", "https", tls.server.address, "1.1"),
    ];
    for (flag, scheme, address, version) in cases {
        let output = std::process::Command::new("curl")
            .args(["-sS", "-k", "--max-time", "30", flag, "--data", "abc"])
            .args(["-w", " %{http_version} %{response_code}"])
            .arg(format!("{scheme}://{address}/echo"))
            .output()
            .unwrap();
        assert!(output.status.success(), "{flag} {scheme}: {output:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("abc {version} 200"),
            "{flag} {scheme}"
        );
    }
    tls.server.joined();
    plain.joined();
}

#[test]
fn a_listener_without_h2_gives_an_h2_client_http1() {
    let listener = start(|tls| tls);
    let mut stream = Tls::connect(&listener, &[Protocol::H2, Protocol::Http11]);
    assert_eq!(stream.session.alpn(), Some(Protocol::Http11));
    stream.write_all(GET).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    drop(stream);
    listener.server.joined();
}

#[test]
fn an_open_h2_connection_keeps_its_certificate_across_a_reload_and_finishes_at_the_stop() {
    let mut listener = listening(true, |tls| tls);
    let stream = Tls::connect(&listener, &[Protocol::H2]);
    let mut client = support::h2::H2::start(stream, &[]);
    client.get(1, "/peer");
    assert_eq!(client.answers(1)[&1].body, b"127.0.0.1 true");
    client.request(3, "POST", "/echo", false);
    listener.server.until(|stats| stats.requests() == 1);
    listener.reload.wait_for_sleepers(1);
    listener.dir.write(&certs());
    listener.reload.advance(DEFAULT_INTERVAL);
    listener.reload.wait_for_sleepers(1);
    listener.server.stop();
    assert_eq!(client.word().unwrap(), "GOAWAY(2147483647,0)");
    client.data(3, b"slow", true);
    assert_eq!(client.word().unwrap(), "PING");
    assert_eq!(client.answers(1)[&3].body, b"slow");
    drop(client);
    listener.server.joined();
}

/// `prefaceTimeout` of Go: a connection that agreed on `h2` and sends no whole preface is closed after ten seconds.
#[test]
fn an_h2_client_that_sends_no_preface_is_closed_after_ten_seconds() {
    for (name, sent) in [("nothing", 0), ("a part", 10)] {
        let listener = listening(true, |tls| tls);
        let server = &listener.server;
        let mut stream = Tls::connect(&listener, &[Protocol::H2]);
        // the server's settings: the connection is being served
        assert_ne!(stream.read(&mut [0; 9]).unwrap(), 0, "{name}");
        stream.write_all(&PREFACE[..sent]).unwrap();
        server.timer.wait_for_sleepers(1);
        server
            .timer
            .advance(Duration::from_secs(10) - Duration::from_millis(1));
        assert_eq!(server.stats.connections(), 1, "{name}");
        server.timer.advance(Duration::from_millis(1));
        stream.read_to_end(&mut Vec::new()).unwrap();
        server.until(|stats| stats.connections() == 0);
        drop(stream);
        listener.server.joined();
    }
}

#[test]
fn a_client_of_tls_12_is_taken_unless_the_floor_is_tls_13() {
    let cases = [
        ("default minimum accepts a TLS 1.2 client", false, true),
        ("minimum version 1.3 refuses a TLS 1.2 client", true, false),
    ];
    for (name, min_tls13, taken) in cases {
        let listener = serving(true, min_tls13, |files, _| files, |tls| tls);
        let socket = listener.server.client().0;
        let both = [Protocol::H2, Protocol::Http11];
        let stream = Tls::over(socket, &listener.certs.ca, &both, Version::Tls12);
        assert_eq!(stream.is_ok(), taken, "{name}");
        if let Ok(stream) = stream {
            assert_eq!(stream.session.alpn(), Some(Protocol::H2), "{name}");
            let mut client = support::h2::H2::start(stream, &[]);
            client.get(1, "/");
            assert_eq!(client.answers(1)[&1].body, b"ok", "{name}");
        }
        listener.server.until(|stats| stats.connections() == 0);
        listener.server.joined();
    }
}

#[test]
fn a_full_set_of_young_handshakes_closes_none_for_the_clients_that_wait() {
    let listener = start(|tls| tls.with_max_pending_handshakes(2));
    let server = &listener.server;
    // all are connected before the first of them says anything: the set is full and three wait
    let sockets: Vec<_> = (0..5).map(|_| server.client().0).collect();
    // the two handshake limits and the grace of the oldest
    server.timer.wait_for_sleepers(3);
    for (at, socket) in sockets.into_iter().enumerate() {
        let stream = Tls::over(
            socket,
            &listener.certs.ca,
            &[Protocol::Http11],
            Version::Tls13,
        )
        .unwrap();
        assert!(stream.answer(GET).ends_with("ok"), "client {at}");
    }
    assert_eq!(server.stats.handshake_failures(), 0);
    listener.server.joined();
}

#[test]
fn a_pair_given_as_secrets_is_served() {
    let listener = serving(
        false,
        false,
        |_, certs| CertSource::Pem {
            cert: certs.cert.clone(),
            key: Redacted::new(certs.key.clone()),
        },
        |tls| tls,
    );
    assert_eq!(listener.registry.snapshot()[0].source().name(), "env");
    assert!(https(&listener, &listener.certs.ca, GET)
        .unwrap()
        .ends_with("ok"));
    listener.server.joined();
}

#[test]
fn a_client_that_pins_the_generated_certificate_reaches_the_listener() {
    let spec = SelfSignedSpec::new("127.0.0.1", vec!["relay.test".to_owned()], None);
    let listener = serving(false, false, |_, _| CertSource::SelfSigned(spec), |tls| tls);
    let pinned = listener.registry.snapshot()[0].certificate().to_owned();
    assert!(https(&listener, pinned.as_bytes(), GET)
        .unwrap()
        .ends_with("ok"));
    listener.server.joined();
}

#[test]
fn a_tls_connection_of_http1_sends_without_delay() {
    let listener = start(|tls| tls);
    let request = b"GET /peer HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n";
    let answer = Tls::connect(&listener, &[Protocol::Http11]).answer(request);
    assert!(answer.ends_with("127.0.0.1 true"), "{answer}");
    listener.server.joined();
}
