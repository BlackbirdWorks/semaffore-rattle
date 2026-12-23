use std::error::Error;
use std::fmt;

/// Why a configuration could not be built or a session failed. No text holds key material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsError {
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
    KeyMismatch,
    /// A CA bundle cannot be used.
    BadCaBundle(String),
    /// Neither the system nor a bundle gives a root to trust.
    NoRoots,
    /// The server name is neither a DNS name nor an IP address.
    BadServerName,
    /// A certificate could not be generated.
    Generate(String),
    /// The library refuses the settings.
    Config(String),
    /// The peer's certificate is not signed by a trusted authority.
    UnknownIssuer(String),
    /// The peer's certificate has expired.
    Expired(String),
    /// The peer's certificate is not valid yet.
    NotYetValid(String),
    /// The peer's certificate is for another name.
    WrongName(String),
    /// The peer's certificate is refused for another reason.
    BadPeerCertificate(String),
    /// The peer ended the session with an alert.
    Alert(String),
    /// Client and server share no protocol of ALPN.
    NoCommonProtocol(String),
    /// What the peer sent is not TLS, or breaks its rules.
    Protocol(String),
    /// A defect behind the boundary, or a code this side does not know.
    Internal(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (text, detail) = match self {
            Self::NoCertificate => ("failed to find any PEM data in certificate input", ""),
            Self::BadCertificate => ("failed to parse the certificate", ""),
            Self::NoKey => ("failed to find any PEM data in key input", ""),
            Self::BadKey => ("failed to parse private key", ""),
            Self::UnsupportedKey => ("unknown private key type", ""),
            Self::KeyMismatch => ("private key does not match public key", ""),
            Self::BadCaBundle(detail) => ("the CA bundle cannot be used", detail.as_str()),
            Self::NoRoots => ("no root certificate to trust", ""),
            Self::BadServerName => ("not a server name", ""),
            Self::Generate(detail) => ("cannot generate the certificate", detail.as_str()),
            Self::Config(detail) => ("cannot build the configuration", detail.as_str()),
            Self::UnknownIssuer(detail) => ("unknown certificate authority", detail.as_str()),
            Self::Expired(detail) => ("certificate expired", detail.as_str()),
            Self::NotYetValid(detail) => ("certificate not valid yet", detail.as_str()),
            Self::WrongName(detail) => ("certificate not valid for the name", detail.as_str()),
            Self::BadPeerCertificate(detail) => ("invalid peer certificate", detail.as_str()),
            Self::Alert(detail) => ("alert from the peer", detail.as_str()),
            Self::NoCommonProtocol(detail) => ("no common protocol", detail.as_str()),
            Self::Protocol(detail) => ("protocol error", detail.as_str()),
            Self::Internal(detail) => ("internal error", detail.as_str()),
        };
        if detail.is_empty() {
            write!(out, "tls: {text}")
        } else {
            write!(out, "tls: {text}: {detail}")
        }
    }
}

impl Error for TlsError {}
