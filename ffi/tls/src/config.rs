use std::net::IpAddr;
use std::sync::Arc;

use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::version::{TLS12, TLS13};
use rustls::{RootCertStore, SupportedProtocolVersion};

use crate::{
    copy_out, guard, Failure, BAD_CA_BUNDLE, BAD_CERTIFICATE, BAD_KEY, CONFIG, GENERATE, INTERNAL,
    KEY_MISMATCH, NO_CERTIFICATE, NO_KEY, NO_ROOTS, OK, UNSUPPORTED_KEY,
};

const WIRE_TLS12: u16 = 0x0303;
const WIRE_TLS13: u16 = 0x0304;
const COMMON_NAME: &str = "semaphore relay (self-signed)";
const ORGANIZATION: &str = "Semaphore";

/// What is told of the leaf certificate.
#[derive(Default)]
struct Leaf {
    not_before: i64,
    not_after: i64,
    fingerprint: String,
    names: String,
    pem: String,
}

struct Listener {
    config: Arc<rustls::ServerConfig>,
    leaf: Leaf,
}

/// A listener configuration, or why there is none. Immutable.
pub struct ServerConfig(Result<Listener, Failure>);

/// An outgoing configuration, or why there is none. Immutable.
pub struct ClientConfig(Result<Arc<rustls::ClientConfig>, Failure>);

impl ServerConfig {
    pub(crate) fn rustls(&self) -> Result<Arc<rustls::ServerConfig>, Failure> {
        match &self.0 {
            Ok(listener) => Ok(Arc::clone(&listener.config)),
            Err(failure) => Err(Failure::new(failure.code, failure.text.clone())),
        }
    }

    fn leaf_text(&self, out: &mut [u8], pick: impl Fn(&Leaf) -> &str) -> usize {
        self.0
            .as_ref()
            .map_or(0, |listener| copy_out(pick(&listener.leaf).as_bytes(), out))
    }
}

impl ClientConfig {
    pub(crate) fn rustls(&self) -> Result<Arc<rustls::ClientConfig>, Failure> {
        match &self.0 {
            Ok(config) => Ok(Arc::clone(config)),
            Err(failure) => Err(Failure::new(failure.code, failure.text.clone())),
        }
    }
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn protocols(alpn: &str) -> Vec<Vec<u8>> {
    alpn.split(',')
        .filter(|name| !name.is_empty())
        .map(|name| name.as_bytes().to_vec())
        .collect()
}

fn internal() -> Failure {
    Failure::new(INTERNAL, "panic")
}

fn describe(certified: &CertifiedKey) -> Option<Leaf> {
    let der = certified.cert.first()?;
    let (_, parsed) = x509_parser::parse_x509_certificate(der.as_ref()).ok()?;
    let mut names = Vec::new();
    let mut addresses = Vec::new();
    if let Ok(Some(san)) = parsed.subject_alternative_name() {
        for general in &san.value.general_names {
            match general {
                x509_parser::extensions::GeneralName::DNSName(dns) => names.push((*dns).to_owned()),
                x509_parser::extensions::GeneralName::IPAddress(raw) => {
                    let v4 = <[u8; 4]>::try_from(*raw).map(IpAddr::from);
                    let ip = v4.or_else(|_| <[u8; 16]>::try_from(*raw).map(IpAddr::from));
                    addresses.extend(ip.ok().map(|ip| ip.to_string()));
                }
                _ => {}
            }
        }
    }
    names.extend(addresses);
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, der.as_ref());
    Some(Leaf {
        not_before: parsed.validity().not_before.timestamp(),
        not_after: parsed.validity().not_after.timestamp(),
        fingerprint: digest
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
        names: names.join("\n"),
        pem: String::new(),
    })
}

/// The chain and the key, checked: the key is the key of the leaf.
fn pair(cert_pem: &[u8], key_pem: &[u8]) -> Result<CertifiedKey, Failure> {
    let chain = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| Failure::new(BAD_CERTIFICATE, ""))?;
    if chain.is_empty() {
        return Err(Failure::new(NO_CERTIFICATE, ""));
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|error| {
        let code = if matches!(error, pem::Error::NoItemsFound) {
            NO_KEY
        } else {
            BAD_KEY
        };
        Failure::new(code, "")
    })?;
    let signing = rustls::crypto::aws_lc_rs::sign::any_supported_type(&key)
        .map_err(|_| Failure::new(UNSUPPORTED_KEY, ""))?;
    let certified = CertifiedKey::new(chain, signing);
    certified
        .keys_match()
        .map_err(|_| Failure::new(KEY_MISMATCH, ""))?;
    Ok(certified)
}

fn listener(
    certified: CertifiedKey,
    leaf: Leaf,
    alpn: &str,
    min_version: u16,
) -> Result<Listener, Failure> {
    let versions: &[&SupportedProtocolVersion] = match min_version {
        WIRE_TLS12 => &[&TLS13, &TLS12],
        WIRE_TLS13 => &[&TLS13],
        _ => return Err(Failure::new(CONFIG, "unknown protocol version")),
    };
    let mut config = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(versions)
        .map_err(|error| Failure::new(CONFIG, error.to_string()))?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(SingleCertAndKey::from(certified)));
    config.alpn_protocols = protocols(alpn);
    Ok(Listener {
        config: Arc::new(config),
        leaf,
    })
}

fn loaded(cert_pem: &[u8], key_pem: &[u8], alpn: &str, min: u16) -> Result<Listener, Failure> {
    let certified = pair(cert_pem, key_pem)?;
    let leaf = describe(&certified).ok_or_else(|| Failure::new(BAD_CERTIFICATE, ""))?;
    listener(certified, leaf, alpn, min)
}

fn generated(
    names: &str,
    validity: (i64, i64),
    alpn: &str,
    min_version: u16,
) -> Result<Listener, Failure> {
    let fail = |why: &str| Failure::new(GENERATE, why);
    let mut params = rcgen::CertificateParams::default();
    params.not_before =
        time::OffsetDateTime::from_unix_timestamp(validity.0).map_err(|_| fail("date"))?;
    params.not_after =
        time::OffsetDateTime::from_unix_timestamp(validity.1).map_err(|_| fail("date"))?;
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, COMMON_NAME);
    params
        .distinguished_name
        .push(rcgen::DnType::OrganizationName, ORGANIZATION);
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    params.is_ca = rcgen::IsCa::ExplicitNoCa;
    for name in names.lines() {
        let san = match name.parse::<IpAddr>() {
            Ok(ip) => rcgen::SanType::IpAddress(ip),
            Err(_) => rcgen::SanType::DnsName(
                rcgen::string::Ia5String::try_from(name).map_err(|_| fail("name"))?,
            ),
        };
        params.subject_alt_names.push(san);
    }
    let key = rcgen::KeyPair::generate().map_err(|_| fail("key"))?;
    let cert = params.self_signed(&key).map_err(|_| fail("certificate"))?;
    let private = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let signing =
        rustls::crypto::aws_lc_rs::sign::any_supported_type(&private).map_err(|_| fail("key"))?;
    let certified = CertifiedKey::new(vec![cert.der().clone()], signing);
    let mut leaf = describe(&certified).ok_or_else(|| fail("certificate"))?;
    leaf.pem = cert.pem().replace("\r\n", "\n");
    listener(certified, leaf, alpn, min_version)
}

/// Gives a listener configuration of a PEM chain (leaf first) and its PEM key (PKCS#8, PKCS#1 or SEC1), no client authentication; reads and writes nothing else.
#[must_use]
pub fn server_config_new(
    cert_pem: &[u8],
    key_pem: &[u8],
    alpn: &str,
    min_version: u16,
) -> ServerConfig {
    ServerConfig(guard(Err(internal()), || {
        loaded(cert_pem, key_pem, alpn, min_version)
    }))
}

/// Gives a listener configuration with a new ECDSA P-256 certificate for `names` (one per line, DNS name or IP address) valid between the two unix times; the key stays behind the boundary.
#[must_use]
pub fn server_config_self_signed(
    names: &str,
    not_before: i64,
    not_after: i64,
    alpn: &str,
    min_version: u16,
) -> ServerConfig {
    ServerConfig(guard(Err(internal()), || {
        generated(names, (not_before, not_after), alpn, min_version)
    }))
}

/// Answers 0 when the configuration can make sessions, a failure code otherwise; never changes for a handle.
#[must_use]
pub fn server_config_status(config: &ServerConfig) -> u32 {
    config.0.as_ref().err().map_or(OK, |failure| failure.code)
}

/// Writes the detail of the failure (no key material) and answers its length; 0 without a failure.
pub fn server_config_error(config: &ServerConfig, out: &mut [u8]) -> usize {
    config
        .0
        .as_ref()
        .err()
        .map_or(0, |failure| copy_out(failure.text.as_bytes(), out))
}

/// Answers the start of the validity of the leaf in unix seconds; 0 for a failed configuration.
#[must_use]
pub fn server_config_not_before(config: &ServerConfig) -> i64 {
    config
        .0
        .as_ref()
        .map_or(0, |listener| listener.leaf.not_before)
}

/// Answers the end of the validity of the leaf in unix seconds; 0 for a failed configuration.
#[must_use]
pub fn server_config_not_after(config: &ServerConfig) -> i64 {
    config
        .0
        .as_ref()
        .map_or(0, |listener| listener.leaf.not_after)
}

/// Writes the SHA-256 of the DER leaf as 64 lower case hexadecimal digits and answers the length.
pub fn server_config_fingerprint(config: &ServerConfig, out: &mut [u8]) -> usize {
    config.leaf_text(out, |leaf| &leaf.fingerprint)
}

/// Writes the DNS names then the IP addresses of the leaf, one per line, and answers the length.
pub fn server_config_names(config: &ServerConfig, out: &mut [u8]) -> usize {
    config.leaf_text(out, |leaf| &leaf.names)
}

/// Writes the PEM of a generated certificate, never a key, and answers the length; 0 for a given certificate.
pub fn server_config_leaf_pem(config: &ServerConfig, out: &mut [u8]) -> usize {
    config.leaf_text(out, |leaf| &leaf.pem)
}

fn outgoing(
    system_roots: bool,
    ca_pem: &[u8],
    alpn: &str,
    max_version: u16,
) -> Result<Arc<rustls::ClientConfig>, Failure> {
    let mut roots = RootCertStore::empty();
    if system_roots {
        // a root the store does not take is left out, as a client does
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    if !ca_pem.is_empty() {
        let fail = |why: &str| Failure::new(BAD_CA_BUNDLE, why);
        let mut found = false;
        for cert in CertificateDer::pem_slice_iter(ca_pem) {
            let cert = cert.map_err(|_| fail("not valid PEM"))?;
            roots
                .add(cert)
                .map_err(|_| fail("not a certificate authority certificate"))?;
            found = true;
        }
        if !found {
            return Err(fail("no certificate in the bundle"));
        }
    }
    if roots.is_empty() {
        return Err(Failure::new(NO_ROOTS, ""));
    }
    let versions: &[&SupportedProtocolVersion] = match max_version {
        WIRE_TLS12 => &[&TLS12],
        WIRE_TLS13 => &[&TLS13, &TLS12],
        _ => return Err(Failure::new(CONFIG, "unknown protocol version")),
    };
    let mut config = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(versions)
        .map_err(|error| Failure::new(CONFIG, error.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = protocols(alpn);
    Ok(Arc::new(config))
}

/// Gives an outgoing configuration that verifies the server against the system roots (when `system_roots`; this reads them, the only I/O here) and the PEM bundle (may be empty); no client certificate, no way to skip verification.
#[must_use]
pub fn client_config_new(
    system_roots: bool,
    ca_pem: &[u8],
    alpn: &str,
    max_version: u16,
) -> ClientConfig {
    ClientConfig(guard(Err(internal()), || {
        outgoing(system_roots, ca_pem, alpn, max_version)
    }))
}

/// Answers 0 when the configuration can make sessions, a failure code otherwise; never changes for a handle.
#[must_use]
pub fn client_config_status(config: &ClientConfig) -> u32 {
    config.0.as_ref().err().map_or(OK, |failure| failure.code)
}

/// Writes the detail of the failure and answers its length; 0 without a failure.
pub fn client_config_error(config: &ClientConfig, out: &mut [u8]) -> usize {
    config
        .0
        .as_ref()
        .err()
        .map_or(0, |failure| copy_out(failure.text.as_bytes(), out))
}
