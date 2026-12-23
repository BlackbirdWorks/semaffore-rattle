//! The Rattle form of `ffi.rs` (the `rattle` feature, which only the Bazel build sets). Each import is assumed to be
//! safe at any argument and not to end the process: that is the whole of this boundary's axioms, listed one by one in
//! `../axioms.bzl`. No contract clause is written, so nothing is assumed about a result; the adapter clamps every
//! returned length itself.

#[rust_path = "sr_tls_ffi"]
extern "Rust" {
    pub(crate) type ServerConfig: Drop + Send + Sync;
    pub(crate) type ClientConfig: Drop + Send + Sync;
    pub(crate) type Session: Drop + Send + Sync;

    /// Gives a listener configuration of a PEM chain (leaf first) and its PEM key (PKCS#8, PKCS#1 or SEC1), no client authentication; reads and writes nothing else.
    #[rust_name = "server_config_new"]
    pub(crate) fn server_config_new(
        cert_pem: &[u8],
        key_pem: &[u8],
        alpn: &str,
        min_version: u16,
    ) -> ServerConfig;

    /// Gives a listener configuration with a new ECDSA P-256 certificate for `names` (one per line, DNS name or IP address) valid between the two unix times; the key stays behind the boundary.
    #[rust_name = "server_config_self_signed"]
    pub(crate) fn server_config_self_signed(
        names: &str,
        not_before: i64,
        not_after: i64,
        alpn: &str,
        min_version: u16,
    ) -> ServerConfig;

    /// Answers 0 when the configuration can make sessions, a failure code otherwise; never changes for a handle.
    #[rust_name = "server_config_status"]
    pub(crate) fn server_config_status(config: &ServerConfig) -> u32;

    /// Writes the detail of the failure (no key material) and answers its length; 0 without a failure.
    #[rust_name = "server_config_error"]
    pub(crate) fn server_config_error(config: &ServerConfig, out: &mut [u8]) -> usize;

    /// Answers the start of the validity of the leaf in unix seconds; 0 for a failed configuration.
    #[rust_name = "server_config_not_before"]
    pub(crate) fn server_config_not_before(config: &ServerConfig) -> i64;

    /// Answers the end of the validity of the leaf in unix seconds; 0 for a failed configuration.
    #[rust_name = "server_config_not_after"]
    pub(crate) fn server_config_not_after(config: &ServerConfig) -> i64;

    /// Writes the SHA-256 of the DER leaf as 64 lower case hexadecimal digits and answers the length.
    #[rust_name = "server_config_fingerprint"]
    pub(crate) fn server_config_fingerprint(config: &ServerConfig, out: &mut [u8]) -> usize;

    /// Writes the DNS names then the IP addresses of the leaf, one per line, and answers the length.
    #[rust_name = "server_config_names"]
    pub(crate) fn server_config_names(config: &ServerConfig, out: &mut [u8]) -> usize;

    /// Writes the PEM of a generated certificate, never a key, and answers the length; 0 for a given certificate.
    #[rust_name = "server_config_leaf_pem"]
    pub(crate) fn server_config_leaf_pem(config: &ServerConfig, out: &mut [u8]) -> usize;

    /// Gives an outgoing configuration that verifies the server against the system roots (when `system_roots`; this reads them, the only I/O here) and the PEM bundle (may be empty); no client certificate, no way to skip verification.
    #[rust_name = "client_config_new"]
    pub(crate) fn client_config_new(
        system_roots: bool,
        ca_pem: &[u8],
        alpn: &str,
        max_version: u16,
    ) -> ClientConfig;

    /// Answers 0 when the configuration can make sessions, a failure code otherwise; never changes for a handle.
    #[rust_name = "client_config_status"]
    pub(crate) fn client_config_status(config: &ClientConfig) -> u32;

    /// Writes the detail of the failure and answers its length; 0 without a failure.
    #[rust_name = "client_config_error"]
    pub(crate) fn client_config_error(config: &ClientConfig, out: &mut [u8]) -> usize;

    /// Gives the server side of a new connection; it keeps the configuration alive on its own.
    #[rust_name = "session_new_server"]
    pub(crate) fn session_new_server(config: &ServerConfig) -> Session;

    /// Gives the client side of a new connection to `server_name` (DNS name or IP address), which the certificate has to carry.
    #[rust_name = "session_new_client"]
    pub(crate) fn session_new_client(config: &ClientConfig, server_name: &str) -> Session;

    /// Answers 0 while the session has not failed, its failure code from then on.
    #[rust_name = "session_status"]
    pub(crate) fn session_status(session: &Session) -> u32;

    /// Writes the detail of the failure and answers its length; 0 without a failure.
    #[rust_name = "session_error"]
    pub(crate) fn session_error(session: &Session, out: &mut [u8]) -> usize;

    /// Takes ciphertext and answers how many bytes of `input` it took, at most its length; 0 means process and read plaintext first, or that the session failed or ended.
    #[rust_name = "session_read_tls"]
    pub(crate) fn session_read_tls(session: &mut Session, input: &[u8]) -> usize;

    /// Says that the transport has ended.
    #[rust_name = "session_transport_eof"]
    pub(crate) fn session_transport_eof(session: &mut Session);

    /// Works through the ciphertext taken and answers the status; after a failure the same code at every call.
    #[rust_name = "session_process"]
    pub(crate) fn session_process(session: &mut Session) -> u32;

    /// Writes ciphertext (an alert included) to the front of `out` and answers how many bytes, at most its length.
    #[rust_name = "session_write_tls"]
    pub(crate) fn session_write_tls(session: &mut Session, out: &mut [u8]) -> usize;

    /// Reads plaintext into the front of `out`: the number of bytes (at most its length), or -1 nothing yet, -2 ended by close_notify, -3 ended without it, -4 failed.
    #[rust_name = "session_read_plain"]
    pub(crate) fn session_read_plain(session: &mut Session, out: &mut [u8]) -> i64;

    /// Queues plaintext and answers how many bytes from the front of `data` were accepted; 0 when the buffer is full, after close_notify or after a failure.
    #[rust_name = "session_write_plain"]
    pub(crate) fn session_write_plain(session: &mut Session, data: &[u8]) -> usize;

    /// Answers whether the session can use more ciphertext.
    #[rust_name = "session_wants_read"]
    pub(crate) fn session_wants_read(session: &Session) -> bool;

    /// Answers whether `session_write_tls` has bytes to give.
    #[rust_name = "session_wants_write"]
    pub(crate) fn session_wants_write(session: &Session) -> bool;

    /// Answers whether the handshake is still running.
    #[rust_name = "session_is_handshaking"]
    pub(crate) fn session_is_handshaking(session: &Session) -> bool;

    /// Writes the protocol ALPN agreed on and answers its length; 0 when there is none.
    #[rust_name = "session_alpn"]
    pub(crate) fn session_alpn(session: &Session, out: &mut [u8]) -> usize;

    /// Answers the version agreed on as its wire number, 0 before it is known.
    #[rust_name = "session_protocol_version"]
    pub(crate) fn session_protocol_version(session: &Session) -> u16;

    /// Queues close_notify; later `session_write_plain` calls accept nothing.
    #[rust_name = "session_send_close_notify"]
    pub(crate) fn session_send_close_notify(session: &mut Session);
}
