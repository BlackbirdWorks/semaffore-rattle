#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_tls::{
    ClientSettings, ClientTls, Fake, PlainRead, Protocol, SelfSignedSpec, ServerSettings,
    ServerTls, TlsBackend, TlsError, TlsSession, Version,
};

fn carry<A: TlsSession, B: TlsSession>(from: &mut A, to: &mut B) {
    let mut chunk = [0_u8; 100];
    loop {
        let length = from.write_tls(&mut chunk);
        if length == 0 {
            return;
        }
        let mut rest = &chunk[..length];
        while !rest.is_empty() {
            rest = &rest[to.read_tls(rest)..];
            to.process().expect("frames");
        }
    }
}

#[test]
fn the_fake_passes_bytes_through_and_ends_like_a_real_session() {
    let server = Fake
        .server(
            b"",
            b"",
            &ServerSettings::new(&[Protocol::H2], Version::Tls12),
        )
        .expect("server");
    assert_eq!(server.certificate().names(), Vec::<String>::new());
    let mut there = server.session().expect("server session");
    let mut here = Fake
        .client(&ClientSettings::new(false, b"", &[], Version::Tls13))
        .expect("client")
        .session("localhost")
        .expect("client session");
    assert!(!here.is_handshaking() && here.wants_read() && !here.wants_write());
    assert_eq!(there.alpn(), Some(Protocol::H2));
    assert_eq!(here.protocol_version(), Some(Version::Tls13));

    let data = vec![5_u8; 200_000];
    let (mut sent, mut got) = (0, Vec::new());
    let mut chunk = [0_u8; 333];
    while got.len() < data.len() {
        sent += here.write_plain(&data[sent..]);
        carry(&mut here, &mut there);
        while let Ok(PlainRead::Data(length)) = there.read_plain(&mut chunk) {
            got.extend_from_slice(&chunk[..length]);
        }
    }
    assert_eq!(got, data);

    here.send_close_notify();
    assert_eq!(here.write_plain(b"late"), 0);
    carry(&mut here, &mut there);
    assert_eq!(there.read_plain(&mut chunk), Ok(PlainRead::CleanEof));
    here.transport_eof();
    assert_eq!(here.read_plain(&mut chunk), Ok(PlainRead::UncleanEof));

    there.read_tls(&[9, 0, 0]);
    assert!(matches!(there.process(), Err(TlsError::Protocol(_))));

    let spec = SelfSignedSpec::new("", Vec::new(), None);
    assert!(Fake
        .self_signed(&spec, 0, &ServerSettings::new(&[], Version::Tls12))
        .is_ok());
}
