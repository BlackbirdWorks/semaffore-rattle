//! The port over the flat functions: status codes become [`TlsError`], texts are copied into caller buffers.

use crate::error::TlsError;
use crate::ffi;
use crate::port::{
    CertificateInfo, ClientSettings, ClientTls, PlainRead, Protocol, ServerSettings, ServerTls,
    TlsBackend, TlsSession, Version,
};
use crate::self_signed::{validity, SelfSignedSpec};

// the codes of `sr-tls-ffi`; they are part of its contract
const OK: u32 = 0;
const WOULD_BLOCK: i64 = -1;
const CLEAN_EOF: i64 = -2;
const UNCLEAN_EOF: i64 = -3;
const WIRE_TLS12: u16 = 0x0303;
const WIRE_TLS13: u16 = 0x0304;
/// The room for one text: an error detail, the names or a PEM certificate.
const TEXT_BYTES: usize = 16 * 1024;

fn text(fill: impl FnOnce(&mut [u8]) -> usize) -> String {
    let mut out = vec![0_u8; TEXT_BYTES];
    let length = fill(&mut out);
    out.truncate(length);
    String::from_utf8_lossy(&out).into_owned()
}

fn failure(code: u32, detail: String) -> TlsError {
    match code {
        1 => TlsError::NoCertificate,
        2 => TlsError::BadCertificate,
        3 => TlsError::NoKey,
        4 => TlsError::BadKey,
        5 => TlsError::UnsupportedKey,
        6 => TlsError::KeyMismatch,
        7 => TlsError::BadCaBundle(detail),
        8 => TlsError::NoRoots,
        9 => TlsError::BadServerName,
        10 => TlsError::Generate(detail),
        11 => TlsError::Config(detail),
        20 => TlsError::UnknownIssuer(detail),
        21 => TlsError::Expired(detail),
        22 => TlsError::NotYetValid(detail),
        23 => TlsError::WrongName(detail),
        24 => TlsError::BadPeerCertificate(detail),
        25 => TlsError::Alert(detail),
        26 => TlsError::NoCommonProtocol(detail),
        27 => TlsError::Protocol(detail),
        _ => TlsError::Internal(detail),
    }
}

fn alpn_list(protocols: &[Protocol]) -> String {
    let names: Vec<&str> = protocols.iter().map(|protocol| protocol.name()).collect();
    names.join(",")
}

const fn wire(version: Version) -> u16 {
    match version {
        Version::Tls12 => WIRE_TLS12,
        Version::Tls13 => WIRE_TLS13,
    }
}

/// The backend over rustls with the aws-lc-rs provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct Rustls;

/// A listener configuration of [`Rustls`].
pub struct RustlsServer {
    config: ffi::ServerConfig,
    certificate: CertificateInfo,
}

/// An outgoing configuration of [`Rustls`].
pub struct RustlsClient {
    config: ffi::ClientConfig,
}

/// A session of [`Rustls`].
pub struct RustlsSession {
    session: ffi::Session,
}

impl RustlsServer {
    fn checked(config: ffi::ServerConfig) -> Result<Self, TlsError> {
        let code = ffi::server_config_status(&config);
        if code != OK {
            let detail = text(|out| ffi::server_config_error(&config, out));
            return Err(failure(code, detail));
        }
        let names = text(|out| ffi::server_config_names(&config, out));
        let certificate = CertificateInfo::new(
            (
                ffi::server_config_not_before(&config),
                ffi::server_config_not_after(&config),
            ),
            text(|out| ffi::server_config_fingerprint(&config, out)),
            names.lines().map(str::to_owned).collect(),
            text(|out| ffi::server_config_leaf_pem(&config, out)),
        );
        Ok(Self {
            config,
            certificate,
        })
    }
}

impl RustlsSession {
    fn checked(session: ffi::Session) -> Result<Self, TlsError> {
        let made = Self { session };
        made.status(ffi::session_status(&made.session))?;
        Ok(made)
    }

    fn status(&self, code: u32) -> Result<(), TlsError> {
        if code == OK {
            return Ok(());
        }
        let detail = text(|out| ffi::session_error(&self.session, out));
        Err(failure(code, detail))
    }
}

impl TlsBackend for Rustls {
    type Server = RustlsServer;
    type Client = RustlsClient;

    fn server(
        &self,
        cert_pem: &[u8],
        key_pem: &[u8],
        settings: &ServerSettings<'_>,
    ) -> Result<RustlsServer, TlsError> {
        let alpn = alpn_list(settings.alpn());
        let min = wire(settings.min_version());
        RustlsServer::checked(ffi::server_config_new(cert_pem, key_pem, &alpn, min))
    }

    fn self_signed(
        &self,
        spec: &SelfSignedSpec,
        now: i64,
        settings: &ServerSettings<'_>,
    ) -> Result<RustlsServer, TlsError> {
        let names = spec.names().join("\n");
        let (not_before, not_after) = validity(now);
        let alpn = alpn_list(settings.alpn());
        let min = wire(settings.min_version());
        RustlsServer::checked(ffi::server_config_self_signed(
            &names, not_before, not_after, &alpn, min,
        ))
    }

    fn client(&self, settings: &ClientSettings<'_>) -> Result<RustlsClient, TlsError> {
        let config = ffi::client_config_new(
            settings.system_roots(),
            settings.ca_pem(),
            &alpn_list(settings.alpn()),
            wire(settings.max_version()),
        );
        let code = ffi::client_config_status(&config);
        if code != OK {
            let detail = text(|out| ffi::client_config_error(&config, out));
            return Err(failure(code, detail));
        }
        Ok(RustlsClient { config })
    }
}

impl ServerTls for RustlsServer {
    type Session = RustlsSession;

    fn session(&self) -> Result<RustlsSession, TlsError> {
        RustlsSession::checked(ffi::session_new_server(&self.config))
    }

    fn certificate(&self) -> &CertificateInfo {
        &self.certificate
    }
}

impl ClientTls for RustlsClient {
    type Session = RustlsSession;

    fn session(&self, server_name: &str) -> Result<RustlsSession, TlsError> {
        RustlsSession::checked(ffi::session_new_client(&self.config, server_name))
    }
}

impl TlsSession for RustlsSession {
    fn read_tls(&mut self, input: &[u8]) -> usize {
        ffi::session_read_tls(&mut self.session, input).min(input.len())
    }

    fn transport_eof(&mut self) {
        ffi::session_transport_eof(&mut self.session);
    }

    fn process(&mut self) -> Result<(), TlsError> {
        let code = ffi::session_process(&mut self.session);
        self.status(code)
    }

    fn write_tls(&mut self, out: &mut [u8]) -> usize {
        let room = out.len();
        ffi::session_write_tls(&mut self.session, out).min(room)
    }

    fn read_plain(&mut self, out: &mut [u8]) -> Result<PlainRead, TlsError> {
        let room = out.len();
        match ffi::session_read_plain(&mut self.session, out) {
            WOULD_BLOCK => Ok(PlainRead::WouldBlock),
            CLEAN_EOF => Ok(PlainRead::CleanEof),
            UNCLEAN_EOF => Ok(PlainRead::UncleanEof),
            other => match usize::try_from(other) {
                Ok(length) => Ok(PlainRead::Data(length.min(room))),
                Err(_) => {
                    self.status(ffi::session_status(&self.session))?;
                    Err(TlsError::Internal(String::new()))
                }
            },
        }
    }

    fn write_plain(&mut self, data: &[u8]) -> usize {
        ffi::session_write_plain(&mut self.session, data).min(data.len())
    }

    fn wants_read(&self) -> bool {
        ffi::session_wants_read(&self.session)
    }

    fn wants_write(&self) -> bool {
        ffi::session_wants_write(&self.session)
    }

    fn is_handshaking(&self) -> bool {
        ffi::session_is_handshaking(&self.session)
    }

    fn alpn(&self) -> Option<Protocol> {
        let name = text(|out| ffi::session_alpn(&self.session, out));
        [Protocol::H2, Protocol::Http11]
            .into_iter()
            .find(|protocol| protocol.name() == name)
    }

    fn protocol_version(&self) -> Option<Version> {
        match ffi::session_protocol_version(&self.session) {
            WIRE_TLS12 => Some(Version::Tls12),
            WIRE_TLS13 => Some(Version::Tls13),
            _ => None,
        }
    }

    fn send_close_notify(&mut self) {
        ffi::session_send_close_notify(&mut self.session);
    }
}
