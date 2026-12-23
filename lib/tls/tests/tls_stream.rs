//! The TLS pump over loopback with the pass-through session.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::io::ErrorKind;

use sr_rt::net::{TcpListener, TcpStream};
use sr_rt::Runtime;
use sr_tls::{
    ClientTls, Fake, FakeSession, StreamError, TlsBackend, TlsError, TlsSession, TlsStream,
};

fn session() -> FakeSession {
    Fake.client(&sr_tls::ClientSettings::new(
        false,
        &[],
        &[],
        sr_tls::Version::Tls13,
    ))
    .expect("client")
    .session("h")
    .expect("session")
}

/// A stream and the bare other end of its connection.
async fn pair(runtime: &Runtime) -> (TlsStream<FakeSession>, TcpStream) {
    let handle = runtime.handle();
    let listener =
        TcpListener::bind(&handle, "127.0.0.1:0".parse().expect("address"), 8).expect("bind");
    let tcp = TcpStream::connect(&handle, listener.local_addr().expect("address"))
        .await
        .expect("connect");
    let (peer, _) = listener.accept().await.expect("accept");
    let stream = TlsStream::handshake(tcp, session())
        .await
        .expect("handshake");
    (stream, peer)
}

#[test]
fn the_pump_moves_both_directions_and_tells_the_ends_apart() {
    let runtime = Runtime::new(2).expect("runtime");
    runtime.block_on(async {
        let (mut stream, peer) = pair(&runtime).await;
        assert!(!stream.session().is_handshaking());
        assert_eq!(stream.tcp().peer_addr().ok(), peer.local_addr().ok());
        assert_eq!(stream.read(&mut []).await, Ok(0));
        let other = TlsStream::handshake(peer, session()).await;
        let mut other = other.expect("handshake");

        let big = vec![7_u8; 100_000];
        let sending = async {
            stream.write_all(&big).await.expect("write");
            stream.close().await.expect("close");
        };
        let receiving = async {
            let mut got = Vec::new();
            let mut chunk = [0_u8; 1000];
            loop {
                match other.read(&mut chunk).await.expect("read") {
                    0 => return got,
                    length => got.extend_from_slice(&chunk[..length]),
                }
            }
        };
        let ((), got) = sr_rt::join2(sending, receiving).await;
        assert!(got == big);
        assert_eq!(
            stream.write_all(b"late").await,
            Err(StreamError::Io(ErrorKind::WriteZero))
        );
    });
}

#[test]
fn a_broken_stream_is_an_error() {
    for (name, sent, want) in [
        (
            "ended without close_notify",
            &b""[..],
            StreamError::Io(ErrorKind::UnexpectedEof),
        ),
        (
            "not a record",
            &b"\xff\xff\xff"[..],
            StreamError::Tls(TlsError::Protocol("not a record".to_owned())),
        ),
    ] {
        let runtime = Runtime::new(2).expect("runtime");
        runtime.block_on(async {
            let (mut stream, peer) = pair(&runtime).await;
            peer.write_all(sent).await.expect(name);
            peer.shutdown().expect(name);
            let got = stream.read(&mut [0; 16]).await;
            assert_eq!(got, Err(want), "{name}");
        });
    }
}
