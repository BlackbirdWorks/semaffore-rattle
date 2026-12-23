//! Certificates made at test time and an in-memory wire between two sessions, written against the port alone.
#![allow(dead_code)]

use sr_tls::{
    ClientSettings, ClientTls, PlainRead, Protocol, Rustls, ServerSettings, ServerTls, TlsBackend,
    TlsError, TlsSession, Version,
};

pub type Session = <<Rustls as TlsBackend>::Server as ServerTls>::Session;

/// 2001-09-09, long before any test run.
pub const PAST: i64 = 1_000_000_000;
/// 2096, after any test run.
pub const FUTURE: i64 = 4_000_000_000;

pub struct Certs {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

fn text(fill: impl Fn(&mut [u8]) -> usize) -> Vec<u8> {
    let mut out = vec![0; 8192];
    let length = fill(&mut out);
    out.truncate(length);
    out
}

pub fn certs_valid(names: &str, not_before: i64, not_after: i64) -> Certs {
    let made = sr_tls_ffi::test_certs_new(names, not_before, not_after);
    Certs {
        ca: text(|out| sr_tls_ffi::test_certs_ca_pem(&made, out)),
        cert: text(|out| sr_tls_ffi::test_certs_cert_pem(&made, out)),
        key: text(|out| sr_tls_ffi::test_certs_key_pem(&made, out)),
    }
}

pub fn certs() -> Certs {
    certs_valid("localhost\n127.0.0.1", PAST, FUTURE)
}

pub const BOTH: &[Protocol] = &[Protocol::H2, Protocol::Http11];

pub fn server(certs: &Certs, alpn: &[Protocol], min: Version) -> <Rustls as TlsBackend>::Server {
    Rustls
        .server(&certs.cert, &certs.key, &ServerSettings::new(alpn, min))
        .expect("server")
}

pub fn client(ca: &[u8], alpn: &[Protocol], max: Version) -> <Rustls as TlsBackend>::Client {
    Rustls
        .client(&ClientSettings::new(false, ca, alpn, max))
        .expect("client")
}

pub fn pair(certs: &Certs) -> (Session, Session) {
    let server = server(certs, BOTH, Version::Tls12)
        .session()
        .expect("server session");
    let client = client(&certs.ca, BOTH, Version::Tls13)
        .session("localhost")
        .expect("client session");
    (client, server)
}

/// One direction of the wire: moves what `from` has to say into `to`, keeping what `to` does not take yet.
#[derive(Default)]
pub struct Wire {
    pub pending: Vec<u8>,
}

impl Wire {
    pub fn carry<A: TlsSession, B: TlsSession>(
        &mut self,
        from: &mut A,
        to: &mut B,
    ) -> Result<usize, TlsError> {
        let mut chunk = [0_u8; 4096];
        let mut moved = 0;
        loop {
            if self.pending.is_empty() {
                let length = from.write_tls(&mut chunk);
                if length == 0 {
                    return Ok(moved);
                }
                self.pending.extend_from_slice(&chunk[..length]);
            }
            let taken = to.read_tls(&self.pending);
            to.process()?;
            if taken == 0 {
                return Ok(moved);
            }
            self.pending.drain(..taken);
            moved += taken;
        }
    }
}

/// Runs the handshake to its end, or to the first error of either side with the side that saw it (`true`: the client).
pub fn handshake<A: TlsSession, B: TlsSession>(
    client: &mut A,
    server: &mut B,
) -> Result<(), (bool, TlsError)> {
    let (mut up, mut down) = (Wire::default(), Wire::default());
    for _ in 0..20 {
        up.carry(client, server).map_err(|error| (false, error))?;
        down.carry(server, client).map_err(|error| (true, error))?;
        if !client.is_handshaking()
            && !server.is_handshaking()
            && !client.wants_write()
            && !server.wants_write()
        {
            return Ok(());
        }
    }
    panic!("the handshake did not end");
}

/// All plaintext that is ready now, and what the stream says after it.
pub fn drain<S: TlsSession>(session: &mut S, into: &mut Vec<u8>) -> PlainRead {
    let mut chunk = [0_u8; 1000];
    loop {
        match session.read_plain(&mut chunk).expect("read") {
            PlainRead::Data(length) => into.extend_from_slice(&chunk[..length]),
            other => return other,
        }
    }
}
