use crate::error::TlsError;
use crate::self_signed::SelfSignedSpec;

/// A protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    /// TLS 1.2.
    Tls12,
    /// TLS 1.3.
    Tls13,
}

/// A protocol of ALPN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// `h2`.
    H2,
    /// `http/1.1`.
    Http11,
}

impl Protocol {
    /// The name on the wire.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::H2 => "h2",
            Self::Http11 => "http/1.1",
        }
    }
}

/// What a read of plaintext found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlainRead {
    /// So many bytes were read.
    Data(usize),
    /// Nothing is ready: feed more ciphertext.
    WouldBlock,
    /// The peer ended its direction with `close_notify`.
    CleanEof,
    /// The transport ended without `close_notify`: the data may be cut short.
    UncleanEof,
}

/// What a listener asks of its configuration.
#[derive(Debug, Clone, Copy)]
pub struct ServerSettings<'a> {
    alpn: &'a [Protocol],
    min_version: Version,
}

impl<'a> ServerSettings<'a> {
    /// The protocols of ALPN in order of preference (none: no ALPN) and the lowest version.
    #[must_use]
    pub const fn new(alpn: &'a [Protocol], min_version: Version) -> Self {
        Self { alpn, min_version }
    }

    /// The protocols of ALPN.
    #[must_use]
    pub const fn alpn(&self) -> &'a [Protocol] {
        self.alpn
    }

    /// The lowest version.
    #[must_use]
    pub const fn min_version(&self) -> Version {
        self.min_version
    }
}

/// What an outgoing connection trusts and offers.
#[derive(Debug, Clone, Copy)]
pub struct ClientSettings<'a> {
    system_roots: bool,
    ca_pem: &'a [u8],
    alpn: &'a [Protocol],
    max_version: Version,
}

impl<'a> ClientSettings<'a> {
    /// Trust the system roots when `system_roots`, and in addition the certificates of `ca_pem` (may be empty).
    /// `max_version` is [`Version::Tls13`] for every use of the relay.
    #[must_use]
    pub const fn new(
        system_roots: bool,
        ca_pem: &'a [u8],
        alpn: &'a [Protocol],
        max_version: Version,
    ) -> Self {
        Self {
            system_roots,
            ca_pem,
            alpn,
            max_version,
        }
    }

    /// Whether the system roots are trusted.
    #[must_use]
    pub const fn system_roots(&self) -> bool {
        self.system_roots
    }

    /// The PEM of the extra authorities.
    #[must_use]
    pub const fn ca_pem(&self) -> &'a [u8] {
        self.ca_pem
    }

    /// The protocols of ALPN.
    #[must_use]
    pub const fn alpn(&self) -> &'a [Protocol] {
        self.alpn
    }

    /// The highest version offered.
    #[must_use]
    pub const fn max_version(&self) -> Version {
        self.max_version
    }
}

/// What `/info` says of the certificate a listener serves. It never holds a private key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CertificateInfo {
    not_before: i64,
    not_after: i64,
    fingerprint_sha256: String,
    names: Vec<String>,
    pem: String,
}

impl CertificateInfo {
    pub(crate) const fn new(
        validity: (i64, i64),
        fingerprint_sha256: String,
        names: Vec<String>,
        pem: String,
    ) -> Self {
        Self {
            not_before: validity.0,
            not_after: validity.1,
            fingerprint_sha256,
            names,
            pem,
        }
    }

    /// The start of the validity, unix seconds.
    #[must_use]
    pub const fn not_before(&self) -> i64 {
        self.not_before
    }

    /// The end of the validity, unix seconds.
    #[must_use]
    pub const fn not_after(&self) -> i64 {
        self.not_after
    }

    /// The SHA-256 of the DER certificate, lower case hexadecimal.
    #[must_use]
    pub fn fingerprint_sha256(&self) -> &str {
        &self.fingerprint_sha256
    }

    /// The DNS names, then the IP addresses.
    #[must_use]
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The PEM certificate of a generated certificate, so that a client can pin it; empty otherwise.
    #[must_use]
    pub fn pem(&self) -> &str {
        &self.pem
    }
}

/// One side of one TLS connection, with bounded buffers and no input or output of its own.
pub trait TlsSession {
    /// Take ciphertext from the transport; the answer is how much was taken. Zero means: call [`Self::process`] and read
    /// the plaintext first, or the session has failed. An empty input is not an end (see [`Self::transport_eof`]).
    fn read_tls(&mut self, input: &[u8]) -> usize;

    /// The transport has ended: no more ciphertext will come.
    fn transport_eof(&mut self);

    /// Work through what [`Self::read_tls`] took.
    ///
    /// # Errors
    /// The failure of the session, the same one at every later call. What [`Self::write_tls`] gives then is the alert
    /// for the peer.
    fn process(&mut self) -> Result<(), TlsError>;

    /// Ciphertext for the transport; the answer is how much was written to `out`.
    fn write_tls(&mut self, out: &mut [u8]) -> usize;

    /// Plaintext from the peer. An empty `out` reads zero bytes.
    ///
    /// # Errors
    /// The failure of the session, once the plaintext that came before it is read.
    fn read_plain(&mut self, out: &mut [u8]) -> Result<PlainRead, TlsError>;

    /// Queue plaintext for the peer; the answer is how much was accepted, less than all when the buffer is full and zero
    /// after [`Self::send_close_notify`] or a failure.
    fn write_plain(&mut self, data: &[u8]) -> usize;

    /// Whether the session waits for ciphertext.
    fn wants_read(&self) -> bool;

    /// Whether [`Self::write_tls`] has something to give.
    fn wants_write(&self) -> bool;

    /// Whether the handshake is still running.
    fn is_handshaking(&self) -> bool;

    /// The protocol ALPN agreed on.
    fn alpn(&self) -> Option<Protocol>;

    /// The version agreed on; none before it is known.
    fn protocol_version(&self) -> Option<Version>;

    /// End this side's direction cleanly.
    fn send_close_notify(&mut self);
}

/// The configuration of a listener. A reload makes a new one; sessions of the old one keep their certificate.
pub trait ServerTls {
    /// The sessions it makes.
    type Session: TlsSession;

    /// The session of one accepted connection.
    ///
    /// # Errors
    /// The library refuses the configuration.
    fn session(&self) -> Result<Self::Session, TlsError>;

    /// The certificate it serves.
    fn certificate(&self) -> &CertificateInfo;
}

/// The configuration of outgoing connections.
pub trait ClientTls {
    /// The sessions it makes.
    type Session: TlsSession;

    /// A session to the server that is called `server_name`, a DNS name or an IP address.
    ///
    /// # Errors
    /// [`TlsError::BadServerName`] for any other text.
    fn session(&self, server_name: &str) -> Result<Self::Session, TlsError>;
}

/// The factory of the configurations.
pub trait TlsBackend {
    /// Listener configurations.
    type Server: ServerTls;
    /// Outgoing configurations.
    type Client: ClientTls;

    /// A listener configuration from a PEM chain (leaf first) and the PEM key of the leaf.
    ///
    /// # Errors
    /// The pair is not usable.
    fn server(
        &self,
        cert_pem: &[u8],
        key_pem: &[u8],
        settings: &ServerSettings<'_>,
    ) -> Result<Self::Server, TlsError>;

    /// A listener configuration with a certificate generated now, `now` in unix seconds.
    ///
    /// # Errors
    /// [`TlsError::Generate`].
    fn self_signed(
        &self,
        spec: &SelfSignedSpec,
        now: i64,
        settings: &ServerSettings<'_>,
    ) -> Result<Self::Server, TlsError>;

    /// An outgoing configuration.
    ///
    /// # Errors
    /// The bundle is not usable, or nothing is trusted.
    fn client(&self, settings: &ClientSettings<'_>) -> Result<Self::Client, TlsError>;
}
