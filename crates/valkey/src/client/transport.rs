use std::sync::{Mutex, PoisonError};

use sr_resp::Decoder;
use sr_rt::net::TcpStream;
use sr_tls::{PlainRead, RustlsSession, TlsSession};

use super::ClientError;

const CHUNK: usize = 16 * 1024;

/// A socket, with or without TLS. The session is locked only while bytes are moved through it, never across a wait;
/// one caller at a time writes to the socket.
pub(super) struct Transport {
    tcp: TcpStream,
    tls: Option<Mutex<RustlsSession>>,
}

impl Transport {
    pub(super) fn new(tcp: TcpStream, tls: Option<RustlsSession>) -> Self {
        Self {
            tcp,
            tls: tls.map(Mutex::new),
        }
    }

    /// Ends both directions, so that a wait on the socket returns.
    pub(super) fn shutdown(&self) {
        // the socket may already be gone, which is what is wanted
        let _ = self.tcp.shutdown();
    }

    /// Encrypts `plain` (which may be empty, to send what the session owes) and writes it.
    pub(super) async fn send(&self, plain: &[u8]) -> Result<(), ClientError> {
        let lost = |_| ClientError::Connection("write failed");
        let Some(tls) = &self.tls else {
            return self.tcp.write_all(plain).await.map_err(lost);
        };
        let mut rest = plain;
        loop {
            let mut wire = Vec::new();
            {
                let mut session = tls.lock().unwrap_or_else(PoisonError::into_inner);
                let taken = if rest.is_empty() {
                    0
                } else {
                    session.write_plain(rest)
                };
                rest = rest.get(taken..).unwrap_or_default();
                let mut chunk = vec![0_u8; CHUNK];
                while session.wants_write() {
                    let length = session.write_tls(&mut chunk);
                    if length == 0 {
                        break;
                    }
                    wire.extend_from_slice(chunk.get(..length).unwrap_or_default());
                }
                if taken == 0 && !rest.is_empty() && wire.is_empty() {
                    return Err(ClientError::Connection("the TLS session takes no more"));
                }
            }
            self.tcp.write_all(&wire).await.map_err(lost)?;
            if rest.is_empty() {
                return Ok(());
            }
        }
    }

    /// Reads from the socket into `buffer`; zero is an error here.
    pub(super) async fn receive(&self, buffer: &mut [u8]) -> Result<usize, ClientError> {
        match self.tcp.read(buffer).await {
            Ok(0) => Err(ClientError::Connection("closed by the server")),
            Ok(length) => Ok(length),
            Err(_) => Err(ClientError::Connection("read failed")),
        }
    }

    /// Turns received bytes into plaintext for `decoder`. True when the session now owes bytes to the peer.
    pub(super) fn open(&self, wire: &[u8], decoder: &mut Decoder) -> Result<bool, ClientError> {
        let Some(tls) = &self.tls else {
            decoder.feed(wire);
            return Ok(false);
        };
        let failed = |_| ClientError::Connection("TLS failed");
        let mut session = tls.lock().unwrap_or_else(PoisonError::into_inner);
        let mut rest = wire;
        let mut plain = vec![0_u8; CHUNK];
        loop {
            let taken = session.read_tls(rest).min(rest.len());
            rest = rest.get(taken..).unwrap_or_default();
            session.process().map_err(failed)?;
            loop {
                match session.read_plain(&mut plain).map_err(failed)? {
                    PlainRead::Data(length) => {
                        decoder.feed(plain.get(..length).unwrap_or_default());
                    }
                    PlainRead::WouldBlock => break,
                    PlainRead::CleanEof | PlainRead::UncleanEof => {
                        return Err(ClientError::Connection("closed by the server"));
                    }
                }
            }
            if rest.is_empty() {
                return Ok(session.wants_write());
            }
            if taken == 0 {
                return Err(ClientError::Connection("the TLS session takes no more"));
            }
        }
    }

    /// Runs the TLS handshake, when there is one.
    pub(super) async fn handshake(&self, decoder: &mut Decoder) -> Result<(), ClientError> {
        let Some(tls) = &self.tls else {
            return Ok(());
        };
        let mut buffer = vec![0_u8; CHUNK];
        loop {
            self.send(&[]).await?;
            let handshaking = tls
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_handshaking();
            if !handshaking {
                return Ok(());
            }
            let length = self.receive(&mut buffer).await?;
            self.open(buffer.get(..length).unwrap_or_default(), decoder)?;
        }
    }
}
