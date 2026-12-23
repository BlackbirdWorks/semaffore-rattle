//! The certificate of a TLS listener: the pair of files (looked at again at an interval), the pair given as secrets
//! (read once) or a generated self-signed certificate, and what `/info` says of it.
//!
//! The files are looked at from a loop that [`Identity::keep_fresh`] runs on the injected waiter, so no handshake waits
//! for a disk. A changed pair is served by the handshakes that come within about one interval, the open connections
//! keep theirs, and a pair that does not load keeps the last good one.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use sr_core::poll::Waiter;
use sr_core::swap::Swap;
use sr_eval::Clock;
use sr_log::{Logger, Value};
use sr_rt::Handle;
use sr_time::Timestamp;
use sr_tls::{
    renewal_due, CertificateInfo, Protocol, Rustls, RustlsServer, SelfSignedSpec, ServerSettings,
    ServerTls, TlsBackend, Version,
};

/// The time between two looks at the certificate files (`tlscert.DefaultInterval`).
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(30);

/// Why a certificate could not be loaded or generated. No text holds key material.
#[derive(Debug)]
#[non_exhaustive]
pub enum TlsError {
    /// A file could not be read.
    Read {
        /// `certificate` or `key`.
        what: &'static str,
        /// The path of the file, as the file names it.
        path: String,
        /// The error of the system.
        source: io::Error,
    },
    /// The files do not form a pair.
    Pair {
        /// The certificate file.
        cert: String,
        /// The key file.
        key: String,
        /// What is wrong.
        fault: PairFault,
    },
    /// The certificate and the key given as secrets do not form a pair.
    Secrets(PairFault),
    /// The self-signed certificate could not be made.
    Generate(String),
    /// The TLS configuration of the listener could not be built.
    Config(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { what, path, source } => write!(
                out,
                "tls: cannot load the certificate: {what} file {path:?}: {source}"
            ),
            Self::Pair { cert, key, fault } => write!(
                out,
                "tls: cannot load the certificate: {cert:?} and {key:?} are not a valid pair: {fault}"
            ),
            Self::Secrets(fault) => write!(
                out,
                "tls: cannot load the certificate: \"tls.cert\" and \"tls.key\" are not a valid pair: {fault}"
            ),
            Self::Generate(why) => write!(out, "tls: cannot generate the certificate: {why}"),
            Self::Config(why) => write!(out, "tls: cannot build the listener configuration: {why}"),
        }
    }
}

impl std::error::Error for TlsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read { source, .. } => Some(source),
            Self::Pair { .. } | Self::Secrets(_) | Self::Generate(_) | Self::Config(_) => None,
        }
    }
}

/// What is wrong with a certificate and a key, without quoting either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairFault {
    /// The certificate holds no PEM certificate block.
    NoCertificate,
    /// The certificate is not a valid PEM or X.509 certificate.
    BadCertificate,
    /// The key holds no PEM private key block.
    NoKey,
    /// The key is not a valid PEM private key.
    BadKey,
    /// The key is of a type that is not supported.
    UnsupportedKey,
    /// The key is not the key of the certificate.
    Mismatch,
}

impl fmt::Display for PairFault {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::NoCertificate => "tls: failed to find any PEM data in certificate input",
            Self::BadCertificate => "tls: failed to parse the certificate",
            Self::NoKey => "tls: failed to find any PEM data in key input",
            Self::BadKey => "tls: failed to parse private key",
            Self::UnsupportedKey => "tls: unknown private key type",
            Self::Mismatch => "tls: private key does not match public key",
        })
    }
}

/// The fault of a pair, or the error that is not about the pair.
fn fault(error: sr_tls::TlsError) -> Result<PairFault, TlsError> {
    use sr_tls::TlsError as Lib;
    match error {
        Lib::NoCertificate => Ok(PairFault::NoCertificate),
        Lib::BadCertificate => Ok(PairFault::BadCertificate),
        Lib::NoKey => Ok(PairFault::NoKey),
        Lib::BadKey => Ok(PairFault::BadKey),
        Lib::UnsupportedKey => Ok(PairFault::UnsupportedKey),
        Lib::KeyMismatch => Ok(PairFault::Mismatch),
        other => Err(TlsError::Config(other.to_string())),
    }
}

/// Where the certificate of a listener comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// A pair of PEM files, looked at again at an interval.
    Files,
    /// A pair given as secrets, read once at the start.
    Env,
    /// A certificate generated at the start and renewed before it ends.
    SelfSigned,
}

impl Source {
    /// The name `/info` uses.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Files => "files",
            Self::Env => "env",
            Self::SelfSigned => "selfSigned",
        }
    }
}

/// A text that never prints: the PEM of a private key.
#[derive(Clone)]
pub struct Redacted(Vec<u8>);

impl Redacted {
    /// Wrap the PEM text.
    #[must_use]
    pub const fn new(pem: Vec<u8>) -> Self {
        Self(pem)
    }
}

impl fmt::Debug for Redacted {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Redacted(..)")
    }
}

/// The source of the certificate of one listener.
#[derive(Debug, Clone)]
pub enum CertSource {
    /// `tls.certFile` and `tls.keyFile`.
    Files {
        /// The PEM certificate chain, the leaf first.
        cert_file: PathBuf,
        /// The PEM private key of the leaf.
        key_file: PathBuf,
    },
    /// `tls.cert` and `tls.key`, resolved.
    Pem {
        /// The PEM certificate chain.
        cert: Vec<u8>,
        /// The PEM private key.
        key: Redacted,
    },
    /// No file and no secret: a generated certificate.
    SelfSigned(SelfSignedSpec),
}

/// What a listener needs to serve TLS.
#[derive(Debug, Clone)]
pub struct TlsSettings {
    /// The role of the listener, `api` or `ops`: the name `/info` and the logs use.
    pub name: String,
    /// Where the certificate comes from.
    pub source: CertSource,
    /// `tls.minVersion: "1.3"`; TLS 1.2 is the lowest otherwise.
    pub min_tls13: bool,
    /// The protocol `h2` is on.
    pub http2: bool,
}

impl TlsSettings {
    /// The protocols of ALPN, in the order Go advertises them.
    #[must_use]
    pub const fn protocols(&self) -> &'static [Protocol] {
        protocols(self.http2)
    }
}

const fn protocols(http2: bool) -> &'static [Protocol] {
    if http2 {
        &[Protocol::H2, Protocol::Http11]
    } else {
        &[Protocol::Http11]
    }
}

/// What `/info` says of the certificate of a TLS listener: `model.ListenerInfo`. It never holds a private key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenerInfo {
    not_before: String,
    not_after: String,
    name: String,
    source: Source,
    certificate: CertificateInfo,
}

impl ListenerInfo {
    /// The start of the validity, UTC.
    #[must_use]
    pub fn not_before(&self) -> &str {
        &self.not_before
    }

    /// The end of the validity, UTC.
    #[must_use]
    pub fn not_after(&self) -> &str {
        &self.not_after
    }

    /// The role of the listener.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Where the certificate comes from.
    #[must_use]
    pub const fn source(&self) -> Source {
        self.source
    }

    /// The SHA-256 of the DER certificate, in lower case hexadecimal.
    #[must_use]
    pub fn fingerprint(&self) -> &str {
        self.certificate.fingerprint_sha256()
    }

    /// The PEM certificate, public part only; empty unless it was generated, so that a client can pin it.
    #[must_use]
    pub fn certificate(&self) -> &str {
        match self.source {
            Source::SelfSigned => self.certificate.pem(),
            Source::Files | Source::Env => "",
        }
    }

    /// The DNS names and then the IP addresses of the certificate.
    #[must_use]
    pub fn names(&self) -> &[String] {
        self.certificate.names()
    }
}

impl ListenerInfo {
    /// The object as semaphore writes it.
    pub(crate) fn write(&self, out: &mut sr_json::Writer) {
        out.begin_object();
        for (key, value) in [
            ("notBefore", self.not_before()),
            ("notAfter", self.not_after()),
            ("name", self.name()),
            ("source", self.source().name()),
            ("fingerprintSha256", self.fingerprint()),
        ] {
            out.key(key);
            out.string(value);
        }
        if !self.certificate().is_empty() {
            out.key("certificate");
            out.string(self.certificate());
        }
        out.key("names");
        if self.names().is_empty() {
            out.null();
        } else {
            out.begin_array();
            for name in self.names() {
                out.string(name);
            }
            out.end_array();
        }
        out.end_object();
    }
}

/// What `/info` says of the certificates, by listener name.
#[derive(Debug, Default)]
pub struct CertRegistry {
    by_name: Swap<BTreeMap<String, ListenerInfo>>,
}

impl CertRegistry {
    /// Keep what `/info` says of one listener.
    pub fn set(&self, info: &ListenerInfo) {
        self.by_name.rcu(|map| {
            let mut next = BTreeMap::clone(map);
            next.insert(info.name.clone(), info.clone());
            next
        });
    }

    /// The listeners by name; empty when no listener serves TLS.
    #[must_use]
    pub fn snapshot(&self) -> Vec<ListenerInfo> {
        self.by_name.load().values().cloned().collect()
    }
}

/// The bytes of the certificate file and of the key file.
type Pair = (Vec<u8>, Vec<u8>);

/// What [`Identity::keep_fresh`] watches.
enum Watched {
    Files {
        cert_file: PathBuf,
        key_file: PathBuf,
        /// What was read at the start.
        first: Pair,
    },
    Static,
    SelfSigned(SelfSignedSpec),
}

/// What the reload loop remembers between two looks.
struct Looked {
    last: Pair,
    told: bool,
}

/// The certificate a listener serves now, and what keeps it fresh.
pub struct Identity {
    name: String,
    min_version: Version,
    http2: bool,
    current: Swap<RustlsServer>,
    watched: Watched,
    registry: Arc<CertRegistry>,
    clock: Arc<dyn Clock + Send + Sync>,
    handle: Handle,
    log: Logger,
}

impl fmt::Debug for Identity {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Identity")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl Identity {
    /// Read or generate the certificate once; what `/info` says of it is set in `registry`.
    ///
    /// # Errors
    /// [`TlsError`] when a file cannot be read, the files do not form a pair, or the generation fails. The start ends.
    pub async fn load(
        handle: &Handle,
        settings: TlsSettings,
        registry: Arc<CertRegistry>,
        clock: Arc<dyn Clock + Send + Sync>,
        log: Logger,
    ) -> Result<Self, TlsError> {
        let min_version = if settings.min_tls13 {
            Version::Tls13
        } else {
            Version::Tls12
        };
        let wanted = ServerSettings::new(protocols(settings.http2), min_version);
        let (server, watched) = match settings.source {
            CertSource::Files {
                cert_file,
                key_file,
            } => {
                let first = read_pair(handle, &cert_file, &key_file).await?;
                let server = match Rustls.server(&first.0, &first.1, &wanted) {
                    Ok(server) => server,
                    Err(error) => {
                        return Err(TlsError::Pair {
                            cert: cert_file.display().to_string(),
                            key: key_file.display().to_string(),
                            fault: fault(error)?,
                        })
                    }
                };
                let watched = Watched::Files {
                    cert_file,
                    key_file,
                    first,
                };
                (server, watched)
            }
            CertSource::Pem { cert, key } => {
                let server = match Rustls.server(&cert, &key.0, &wanted) {
                    Ok(server) => server,
                    Err(error) => return Err(TlsError::Secrets(fault(error)?)),
                };
                (server, Watched::Static)
            }
            CertSource::SelfSigned(spec) => {
                let server = generate(&spec, clock.now(), &wanted)?;
                (server, Watched::SelfSigned(spec))
            }
        };
        let identity = Self {
            name: settings.name,
            min_version,
            http2: settings.http2,
            current: Swap::from_pointee(server),
            watched,
            registry,
            clock,
            handle: handle.clone(),
            log: log.at("semaffore_http::tls"),
        };
        let info = identity.publish();
        if let (Watched::SelfSigned(_), Some(info)) = (&identity.watched, info) {
            identity.log.warn(
                "listener serves a generated self-signed tls certificate: clients that do not pin it cannot verify \
                 the server",
                &[
                    ("listener", Value::display(&identity.name)),
                    ("fingerprint_sha256", Value::display(info.fingerprint())),
                    ("names", Value::debug(&info.names())),
                    ("not_after", Value::display(info.not_after())),
                ],
            );
        }
        Ok(identity)
    }

    /// Whether the protocol `h2` is on.
    #[must_use]
    pub const fn http2(&self) -> bool {
        self.http2
    }

    /// The configuration for the next connection; a later reload does not change it.
    #[must_use]
    pub fn current(&self) -> Arc<RustlsServer> {
        self.current.load()
    }

    const fn source(&self) -> Source {
        match self.watched {
            Watched::Files { .. } => Source::Files,
            Watched::Static => Source::Env,
            Watched::SelfSigned(_) => Source::SelfSigned,
        }
    }

    /// Sets what `/info` says, unless the dates of the certificate cannot be written.
    fn publish(&self) -> Option<ListenerInfo> {
        let certificate = self.current.load().certificate().clone();
        let date = |second| Timestamp::from_second(second).ok().map(|at| at.to_string());
        let info = ListenerInfo {
            not_before: date(certificate.not_before())?,
            not_after: date(certificate.not_after())?,
            name: self.name.clone(),
            source: self.source(),
            certificate,
        };
        self.registry.set(&info);
        Some(info)
    }

    /// Look at the files every `interval` (and renew a generated certificate that is due), until the future is dropped.
    /// A pair that does not load keeps the last good one; the same bad content is told once. The lines hold no path and
    /// no key material.
    pub async fn keep_fresh(&self, waiter: &dyn Waiter, interval: Duration) -> Infallible {
        let mut looked = match &self.watched {
            Watched::Files { first, .. } => Looked {
                last: first.clone(),
                told: false,
            },
            Watched::Static => match std::future::pending::<Infallible>().await {},
            Watched::SelfSigned(_) => Looked {
                last: Pair::default(),
                told: false,
            },
        };
        loop {
            waiter.wait(interval).await;
            match &self.watched {
                Watched::Files {
                    cert_file,
                    key_file,
                    ..
                } => self.look(cert_file, key_file, &mut looked).await,
                Watched::SelfSigned(spec) => self.renew(spec),
                Watched::Static => {}
            }
        }
    }

    async fn look(&self, cert_file: &Path, key_file: &Path, looked: &mut Looked) {
        let Ok(mut content) = read_pair(&self.handle, cert_file, key_file).await else {
            // told once for as long as the files stay unreadable, not on every tick
            if !std::mem::replace(&mut looked.told, true) {
                self.reload_failed("a certificate file cannot be read");
            }
            return;
        };
        looked.told = false;
        if looked.last == content {
            return;
        }
        let wanted = ServerSettings::new(protocols(self.http2), self.min_version);
        let mut loaded = Rustls.server(&content.0, &content.1, &wanted);
        if loaded.is_err() {
            // the two files are read one after the other: a swap between the reads gives a certificate of one
            // generation and a key of the other; read once more before calling it a failure
            let Ok(again) = read_pair(&self.handle, cert_file, key_file).await else {
                self.reload_failed("a certificate file cannot be read");
                return;
            };
            content = again;
            loaded = Rustls.server(&content.0, &content.1, &wanted);
        }
        // remembered either way, so that the same bad content is told once
        looked.last = content;
        match loaded {
            Ok(server) => {
                self.current.store(Arc::new(server));
                self.publish();
                self.log.info(
                    "tls certificate reloaded",
                    &[("listener", Value::display(&self.name))],
                );
            }
            Err(error) => match fault(error) {
                Ok(fault) => self.reload_failed(&fault.to_string()),
                Err(other) => self.reload_failed(&other.to_string()),
            },
        }
    }

    fn reload_failed(&self, why: &str) {
        self.log.warn(
            "tls certificate reload failed, keeping the last good one",
            &[
                ("listener", Value::display(&self.name)),
                ("reason", Value::from(why)),
            ],
        );
    }

    fn renew(&self, spec: &SelfSignedSpec) {
        let now = self.clock.now();
        let end = self.current.load().certificate().not_after();
        if !renewal_due(end, now.unix_seconds()) {
            return;
        }
        let wanted = ServerSettings::new(protocols(self.http2), self.min_version);
        match generate(spec, now, &wanted) {
            Ok(server) => {
                self.current.store(Arc::new(server));
                if let Some(info) = self.publish() {
                    self.log.info(
                        "self-signed tls certificate renewed",
                        &[
                            ("listener", Value::display(&self.name)),
                            ("fingerprint_sha256", Value::display(info.fingerprint())),
                            ("not_after", Value::display(info.not_after())),
                        ],
                    );
                }
            }
            Err(error) => self.log.warn(
                "self-signed tls certificate not renewed: the current one stays in use",
                &[
                    ("listener", Value::display(&self.name)),
                    ("error", Value::display(error)),
                ],
            ),
        }
    }
}

fn generate(
    spec: &SelfSignedSpec,
    now: Timestamp,
    wanted: &ServerSettings<'_>,
) -> Result<RustlsServer, TlsError> {
    Rustls
        .self_signed(spec, now.unix_seconds(), wanted)
        .map_err(|error| match error {
            sr_tls::TlsError::Generate(why) => TlsError::Generate(why),
            other => TlsError::Config(other.to_string()),
        })
}

async fn read_pair(handle: &Handle, cert_file: &Path, key_file: &Path) -> Result<Pair, TlsError> {
    let cert = read(handle, "certificate", cert_file).await?;
    let key = read(handle, "key", key_file).await?;
    Ok((cert, key))
}

async fn read(handle: &Handle, what: &'static str, file: &Path) -> Result<Vec<u8>, TlsError> {
    sr_rt::fs::read(handle, file)
        .await
        .map_err(|source| TlsError::Read {
            what,
            path: file.display().to_string(),
            source,
        })
}
