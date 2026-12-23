//! For Rattle tests only: what a test names as `sr_tls_ffi::test_certs_*` under cargo. It declares the functions of
//! `sr_tls_testcerts`, so that the test sources are the same in both builds. Each import is one more axiom of a test
//! program, never of the relay.

#[rust_path = "sr_tls_testcerts"]
extern "Rust" {
    pub type TestCerts: Drop + Send + Sync;

    #[rust_name = "test_certs_new"]
    pub fn test_certs_new(names: &str, not_before: i64, not_after: i64) -> TestCerts;

    #[rust_name = "test_certs_ca_pem"]
    pub fn test_certs_ca_pem(certs: &TestCerts, out: &mut [u8]) -> usize;

    #[rust_name = "test_certs_cert_pem"]
    pub fn test_certs_cert_pem(certs: &TestCerts, out: &mut [u8]) -> usize;

    #[rust_name = "test_certs_key_pem"]
    pub fn test_certs_key_pem(certs: &TestCerts, out: &mut [u8]) -> usize;
}
