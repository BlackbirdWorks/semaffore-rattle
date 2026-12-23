"""The axioms of the TLS boundary, the only ones of this repository.

A verdict of a program that links rustls assumes, for each function below, that a call is safe at any argument and does
not end the process. No contract clause is written (see src/ffi_rattle.rs), so nothing else is assumed. The crate path
is there because foreign code can run with no import, as a constructor does.
"""

TLS_AXIOMS = [
    # The linked code itself: rustls, aws-lc and their dependencies start and stay within their own memory.
    "sr_tls_ffi",
    # Gives a listener configuration of a PEM chain (leaf first) and its PEM key (PKCS#8, PKCS#1 or SEC1), no client authentication; reads and writes nothing else.
    "sr_tls::ffi::server_config_new",
    # Gives a listener configuration with a new ECDSA P-256 certificate for `names` (one per line, DNS name or IP address) valid between the two unix times; the key stays behind the boundary.
    "sr_tls::ffi::server_config_self_signed",
    # Answers 0 when the configuration can make sessions, a failure code otherwise; never changes for a handle.
    "sr_tls::ffi::server_config_status",
    # Writes the detail of the failure (no key material) and answers its length; 0 without a failure.
    "sr_tls::ffi::server_config_error",
    # Answers the start of the validity of the leaf in unix seconds; 0 for a failed configuration.
    "sr_tls::ffi::server_config_not_before",
    # Answers the end of the validity of the leaf in unix seconds; 0 for a failed configuration.
    "sr_tls::ffi::server_config_not_after",
    # Writes the SHA-256 of the DER leaf as 64 lower case hexadecimal digits and answers the length.
    "sr_tls::ffi::server_config_fingerprint",
    # Writes the DNS names then the IP addresses of the leaf, one per line, and answers the length.
    "sr_tls::ffi::server_config_names",
    # Writes the PEM of a generated certificate, never a key, and answers the length; 0 for a given certificate.
    "sr_tls::ffi::server_config_leaf_pem",
    # Gives an outgoing configuration that verifies the server against the system roots (when `system_roots`; this reads them, the only I/O here) and the PEM bundle (may be empty); no client certificate, no way to skip verification.
    "sr_tls::ffi::client_config_new",
    # Answers 0 when the configuration can make sessions, a failure code otherwise; never changes for a handle.
    "sr_tls::ffi::client_config_status",
    # Writes the detail of the failure and answers its length; 0 without a failure.
    "sr_tls::ffi::client_config_error",
    # Gives the server side of a new connection; it keeps the configuration alive on its own.
    "sr_tls::ffi::session_new_server",
    # Gives the client side of a new connection to `server_name` (DNS name or IP address), which the certificate has to carry.
    "sr_tls::ffi::session_new_client",
    # Answers 0 while the session has not failed, its failure code from then on.
    "sr_tls::ffi::session_status",
    # Writes the detail of the failure and answers its length; 0 without a failure.
    "sr_tls::ffi::session_error",
    # Takes ciphertext and answers how many bytes of `input` it took, at most its length; 0 means process and read plaintext first, or that the session failed or ended.
    "sr_tls::ffi::session_read_tls",
    # Says that the transport has ended.
    "sr_tls::ffi::session_transport_eof",
    # Works through the ciphertext taken and answers the status; after a failure the same code at every call.
    "sr_tls::ffi::session_process",
    # Writes ciphertext (an alert included) to the front of `out` and answers how many bytes, at most its length.
    "sr_tls::ffi::session_write_tls",
    # Reads plaintext into the front of `out`: the number of bytes (at most its length), or -1 nothing yet, -2 ended by close_notify, -3 ended without it, -4 failed.
    "sr_tls::ffi::session_read_plain",
    # Queues plaintext and answers how many bytes from the front of `data` were accepted; 0 when the buffer is full, after close_notify or after a failure.
    "sr_tls::ffi::session_write_plain",
    # Answers whether the session can use more ciphertext.
    "sr_tls::ffi::session_wants_read",
    # Answers whether `session_write_tls` has bytes to give.
    "sr_tls::ffi::session_wants_write",
    # Answers whether the handshake is still running.
    "sr_tls::ffi::session_is_handshaking",
    # Writes the protocol ALPN agreed on and answers its length; 0 when there is none.
    "sr_tls::ffi::session_alpn",
    # Answers the version agreed on as its wire number, 0 before it is known.
    "sr_tls::ffi::session_protocol_version",
    # Queues close_notify; later `session_write_plain` calls accept nothing.
    "sr_tls::ffi::session_send_close_notify",
    # Dropping a listener configuration frees what its constructor made: safe, and it does not end the process.
    "sr_tls::ffi::ServerConfig::impl-Drop::drop",
    # Dropping a outgoing configuration frees what its constructor made: safe, and it does not end the process.
    "sr_tls::ffi::ClientConfig::impl-Drop::drop",
    # Dropping a session frees what its constructor made: safe, and it does not end the process.
    "sr_tls::ffi::Session::impl-Drop::drop",
]

TLS_RUST_DEPS = ["//ffi/tls:sr_tls_ffi"]

# A handshake runs on the caller's stack, and the compiler's default gives foreign code 100 KiB.
TLS_FOREIGN_STACK = 262144

# A test program of a crate that links the TLS boundary. `test_deps` are its two foreign crates; a test that makes
# certificates also names //lib/tls/testing:sr_tls_ffi and adds `TLS_TESTCERT_AXIOMS`.
TLS_TEST_RUST_DEPS = TLS_RUST_DEPS + ["//ffi/tls:sr_tls_testcerts"]

TLS_TESTCERT_AXIOMS = [
    "sr_tls_testcerts",
    "sr_tls_ffi::*",
]
