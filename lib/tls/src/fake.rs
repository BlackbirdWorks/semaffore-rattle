//! A pass-through "TLS" for the tests of upper layers: no handshake and no secrecy, the same buffering, bounds and ends.
//! A record is a kind byte (1 data, 2 close), a two byte length and the payload.

use crate::error::TlsError;
use crate::port::{
    CertificateInfo, ClientSettings, ClientTls, PlainRead, Protocol, ServerSettings, ServerTls,
    TlsBackend, TlsSession, Version,
};
use crate::self_signed::SelfSignedSpec;

const LIMIT: usize = 64 * 1024;
const RECORD: usize = 16 * 1024;
const HEADER: usize = 3;
const DATA: u8 = 1;
const CLOSE: u8 = 2;

/// The fake backend.
#[derive(Debug, Clone, Copy, Default)]
pub struct Fake;

/// A listener configuration of [`Fake`]; it agrees on the first protocol of its list.
#[derive(Debug, Clone, Default)]
pub struct FakeServer {
    protocol: Option<Protocol>,
    certificate: CertificateInfo,
}

/// An outgoing configuration of [`Fake`].
#[derive(Debug, Clone, Copy, Default)]
pub struct FakeClient {
    protocol: Option<Protocol>,
}

/// A session of [`Fake`].
#[derive(Debug, Default)]
pub struct FakeSession {
    protocol: Option<Protocol>,
    inbox: Vec<u8>,
    outbox: Vec<u8>,
    plain: Vec<u8>,
    peer_closed: bool,
    ended: bool,
    closed: bool,
    broken: bool,
}

impl FakeSession {
    fn new(protocol: Option<Protocol>) -> Self {
        Self {
            protocol,
            ..Self::default()
        }
    }

    fn push_record(&mut self, kind: u8, payload: &[u8]) {
        let length = u16::try_from(payload.len()).unwrap_or_default();
        self.outbox.push(kind);
        self.outbox.extend_from_slice(&length.to_be_bytes());
        self.outbox.extend_from_slice(payload);
    }
}

fn copy_front(from: &mut Vec<u8>, out: &mut [u8]) -> usize {
    let length = from.len().min(out.len());
    for (to, byte) in out.iter_mut().zip(from.drain(..length)) {
        *to = byte;
    }
    length
}

impl TlsSession for FakeSession {
    fn read_tls(&mut self, input: &[u8]) -> usize {
        let room = LIMIT.saturating_sub(self.inbox.len());
        let taken = input.get(..room.min(input.len())).unwrap_or_default();
        self.inbox.extend_from_slice(taken);
        taken.len()
    }

    fn transport_eof(&mut self) {
        self.ended = true;
    }

    fn process(&mut self) -> Result<(), TlsError> {
        while !self.broken && self.plain.len() < LIMIT {
            let Some(&[kind, high, low]) = self.inbox.get(..HEADER) else {
                break;
            };
            let end = HEADER.saturating_add(usize::from(u16::from_be_bytes([high, low])));
            if kind == DATA && end <= HEADER.saturating_add(RECORD) {
                let Some(payload) = self.inbox.get(HEADER..end) else {
                    break;
                };
                self.plain.extend_from_slice(payload);
                self.inbox.drain(..end);
            } else if kind == CLOSE && end == HEADER {
                self.peer_closed = true;
                self.inbox.clear();
            } else {
                self.broken = true;
            }
        }
        if self.broken {
            return Err(TlsError::Protocol("not a record".to_owned()));
        }
        Ok(())
    }

    fn write_tls(&mut self, out: &mut [u8]) -> usize {
        copy_front(&mut self.outbox, out)
    }

    fn read_plain(&mut self, out: &mut [u8]) -> Result<PlainRead, TlsError> {
        if out.is_empty() || !self.plain.is_empty() {
            return Ok(PlainRead::Data(copy_front(&mut self.plain, out)));
        }
        if self.peer_closed {
            Ok(PlainRead::CleanEof)
        } else if self.broken {
            Err(TlsError::Protocol("not a record".to_owned()))
        } else if self.ended {
            Ok(PlainRead::UncleanEof)
        } else {
            Ok(PlainRead::WouldBlock)
        }
    }

    fn write_plain(&mut self, data: &[u8]) -> usize {
        if self.closed || self.broken {
            return 0;
        }
        let mut accepted = 0_usize;
        for chunk in data.chunks(RECORD) {
            let room = LIMIT
                .saturating_sub(self.outbox.len())
                .saturating_sub(HEADER);
            let part = chunk.get(..room.min(chunk.len())).unwrap_or_default();
            if part.is_empty() {
                break;
            }
            self.push_record(DATA, part);
            accepted = accepted.saturating_add(part.len());
            if part.len() < chunk.len() {
                break;
            }
        }
        accepted
    }

    fn wants_read(&self) -> bool {
        !(self.peer_closed || self.ended || self.broken)
    }

    fn wants_write(&self) -> bool {
        !self.outbox.is_empty()
    }

    fn is_handshaking(&self) -> bool {
        false
    }

    fn alpn(&self) -> Option<Protocol> {
        self.protocol
    }

    fn protocol_version(&self) -> Option<Version> {
        Some(Version::Tls13)
    }

    fn send_close_notify(&mut self) {
        if !self.closed {
            self.closed = true;
            self.push_record(CLOSE, &[]);
        }
    }
}

impl ServerTls for FakeServer {
    type Session = FakeSession;

    fn session(&self) -> Result<FakeSession, TlsError> {
        Ok(FakeSession::new(self.protocol))
    }

    fn certificate(&self) -> &CertificateInfo {
        &self.certificate
    }
}

impl ClientTls for FakeClient {
    type Session = FakeSession;

    fn session(&self, _server_name: &str) -> Result<FakeSession, TlsError> {
        Ok(FakeSession::new(self.protocol))
    }
}

impl TlsBackend for Fake {
    type Server = FakeServer;
    type Client = FakeClient;

    fn server(
        &self,
        _cert_pem: &[u8],
        _key_pem: &[u8],
        settings: &ServerSettings<'_>,
    ) -> Result<FakeServer, TlsError> {
        Ok(FakeServer {
            protocol: settings.alpn().first().copied(),
            certificate: CertificateInfo::default(),
        })
    }

    fn self_signed(
        &self,
        _spec: &SelfSignedSpec,
        _now: i64,
        settings: &ServerSettings<'_>,
    ) -> Result<FakeServer, TlsError> {
        self.server(&[], &[], settings)
    }

    fn client(&self, settings: &ClientSettings<'_>) -> Result<FakeClient, TlsError> {
        Ok(FakeClient {
            protocol: settings.alpn().first().copied(),
        })
    }
}
