//! A flat facade over rustls for a caller that reaches it through a foreign-function interface: opaque handles, byte
//! buffers, `&str` and scalars; no callbacks, no `Result`, no panic that leaves a function, no input or output except
//! the reading of the system root store. The first line of each function's documentation is its contract.
//!
//! A constructor always gives a handle; its `*_status` says whether it can be used. A text result is written to `out`
//! as far as it fits and the answer is its whole length. Versions are the wire numbers `0x0303` and `0x0304`. A list of
//! ALPN protocols is one text, the names separated by commas, empty for none.

mod config;
mod session;
#[cfg(feature = "test-support")]
mod test_support;

pub use config::{
    client_config_error, client_config_new, client_config_status, server_config_error,
    server_config_fingerprint, server_config_leaf_pem, server_config_names, server_config_new,
    server_config_not_after, server_config_not_before, server_config_self_signed,
    server_config_status, ClientConfig, ServerConfig,
};
pub use session::{
    session_alpn, session_error, session_is_handshaking, session_new_client, session_new_server,
    session_process, session_protocol_version, session_read_plain, session_read_tls,
    session_send_close_notify, session_status, session_transport_eof, session_wants_read,
    session_wants_write, session_write_plain, session_write_tls, Session,
};
#[cfg(feature = "test-support")]
pub use test_support::{
    test_certs_ca_pem, test_certs_cert_pem, test_certs_key_pem, test_certs_new, TestCerts,
};

/// The status of a handle that can be used.
pub const OK: u32 = 0;
/// No PEM certificate in the certificate input.
pub const NO_CERTIFICATE: u32 = 1;
/// The certificate is not valid PEM or X.509.
pub const BAD_CERTIFICATE: u32 = 2;
/// No PEM private key in the key input.
pub const NO_KEY: u32 = 3;
/// The key is not a valid PEM private key.
pub const BAD_KEY: u32 = 4;
/// The key is of an unsupported type.
pub const UNSUPPORTED_KEY: u32 = 5;
/// The key is not the key of the certificate.
pub const KEY_MISMATCH: u32 = 6;
/// The CA bundle cannot be used.
pub const BAD_CA_BUNDLE: u32 = 7;
/// Nothing is trusted.
pub const NO_ROOTS: u32 = 8;
/// Not a server name.
pub const BAD_SERVER_NAME: u32 = 9;
/// The certificate could not be generated.
pub const GENERATE: u32 = 10;
/// The library refuses the settings.
pub const CONFIG: u32 = 11;
/// The peer's certificate has no trusted issuer.
pub const UNKNOWN_ISSUER: u32 = 20;
/// The peer's certificate has expired.
pub const EXPIRED: u32 = 21;
/// The peer's certificate is not valid yet.
pub const NOT_YET_VALID: u32 = 22;
/// The peer's certificate is for another name.
pub const WRONG_NAME: u32 = 23;
/// The peer's certificate is refused for another reason.
pub const BAD_PEER_CERTIFICATE: u32 = 24;
/// The peer sent a fatal alert.
pub const ALERT: u32 = 25;
/// No common protocol of ALPN.
pub const NO_COMMON_PROTOCOL: u32 = 26;
/// The peer broke the protocol, or what it sent is not TLS.
pub const PROTOCOL: u32 = 27;
/// A panic was caught behind the boundary; the handle is dead.
pub const INTERNAL: u32 = 99;

/// What a failed handle keeps.
struct Failure {
    code: u32,
    text: String,
}

impl Failure {
    fn new(code: u32, text: impl Into<String>) -> Self {
        Self {
            code,
            text: text.into(),
        }
    }
}

fn copy_out(from: &[u8], out: &mut [u8]) -> usize {
    for (to, byte) in out.iter_mut().zip(from) {
        *to = *byte;
    }
    from.len()
}

/// Run `body`; a panic becomes `fallback`.
fn guard<T>(fallback: T, body: impl FnOnce() -> T) -> T {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)).unwrap_or(fallback)
}
