//! Root of the Bazel-only crate that gives the Rattle tests their certificates: `test_support.rs` with its two helpers,
//! apart from `sr_tls_ffi` so that the relay never links it.

mod test_support;

pub use test_support::{
    test_certs_ca_pem, test_certs_cert_pem, test_certs_key_pem, test_certs_new, TestCerts,
};

fn copy_out(from: &[u8], out: &mut [u8]) -> usize {
    for (to, byte) in out.iter_mut().zip(from) {
        *to = *byte;
    }
    from.len()
}

fn guard<T>(fallback: T, body: impl FnOnce() -> T) -> T {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)).unwrap_or(fallback)
}
