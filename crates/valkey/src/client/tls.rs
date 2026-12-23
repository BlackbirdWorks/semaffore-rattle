//! What a TLS connection trusts.

use std::sync::Arc;

use sr_tls::{ClientSettings, Rustls, RustlsClient, TlsBackend, TlsError, Version};

fn configuration(system_roots: bool, ca_pem: &[u8]) -> Result<RustlsClient, TlsError> {
    Rustls.client(&ClientSettings::new(
        system_roots,
        ca_pem,
        &[],
        Version::Tls13,
    ))
}

/// The blocks of a PEM bundle that hold a certificate that can be read. GLIDE leaves the others out, `sr-tls` refuses a
/// bundle that holds one.
fn readable(bundle: &[u8]) -> Vec<u8> {
    const END: &str = "-----END CERTIFICATE-----";
    let text = String::from_utf8_lossy(bundle);
    let mut kept = Vec::new();
    for piece in text.split_inclusive(END) {
        let Some(begin) = piece.rfind("-----BEGIN CERTIFICATE-----") else {
            continue;
        };
        let mut block = piece.get(begin..).unwrap_or_default().as_bytes().to_vec();
        block.push(b'\n');
        if block.ends_with(b"-----END CERTIFICATE-----\n") && configuration(false, &block).is_ok() {
            kept.extend_from_slice(&block);
        }
    }
    kept
}

/// The TLS settings of a connection: the system roots when `system_roots`, and the readable certificates of
/// `ca_bundle` (may be empty).
///
/// # Errors
/// [`TlsError`] when nothing is left to trust, or the library refuses.
pub fn trust(system_roots: bool, ca_bundle: &[u8]) -> Result<Arc<RustlsClient>, TlsError> {
    configuration(system_roots, &readable(ca_bundle)).map(Arc::new)
}
