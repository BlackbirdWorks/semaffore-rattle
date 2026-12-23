//! Certificates made at test time, so that no key is ever stored. Built only with the `test-support` feature.

use crate::{copy_out, guard};

/// A certificate authority and a leaf it signed, as PEM; empty when they could not be made.
#[derive(Default)]
pub struct TestCerts {
    ca: String,
    cert: String,
    key: String,
}

fn make(names: &str, not_before: i64, not_after: i64) -> Option<TestCerts> {
    let ca_key = rcgen::KeyPair::generate().ok()?;
    let mut ca = rcgen::CertificateParams::default();
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(rcgen::DnType::CommonName, "semaffore-rattle test ca");
    let ca_cert = ca.self_signed(&ca_key).ok()?;
    let issuer = rcgen::Issuer::new(ca, ca_key);
    let names: Vec<String> = names.lines().map(str::to_owned).collect();
    let mut leaf = rcgen::CertificateParams::new(names).ok()?;
    leaf.not_before = time::OffsetDateTime::from_unix_timestamp(not_before).ok()?;
    leaf.not_after = time::OffsetDateTime::from_unix_timestamp(not_after).ok()?;
    let key = rcgen::KeyPair::generate().ok()?;
    let cert = leaf.signed_by(&key, &issuer).ok()?;
    Some(TestCerts {
        ca: ca_cert.pem(),
        cert: cert.pem(),
        key: key.serialize_pem(),
    })
}

/// Gives a new authority and a leaf for `names` (one per line) valid between the two unix times.
#[must_use]
pub fn test_certs_new(names: &str, not_before: i64, not_after: i64) -> TestCerts {
    guard(None, || make(names, not_before, not_after)).unwrap_or_default()
}

/// Writes the authority's PEM certificate and answers its length.
pub fn test_certs_ca_pem(certs: &TestCerts, out: &mut [u8]) -> usize {
    copy_out(certs.ca.as_bytes(), out)
}

/// Writes the leaf's PEM certificate and answers its length.
pub fn test_certs_cert_pem(certs: &TestCerts, out: &mut [u8]) -> usize {
    copy_out(certs.cert.as_bytes(), out)
}

/// Writes the leaf's PEM key and answers its length.
pub fn test_certs_key_pem(certs: &TestCerts, out: &mut [u8]) -> usize {
    copy_out(certs.key.as_bytes(), out)
}
