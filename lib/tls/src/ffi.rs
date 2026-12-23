//! The one place that names the foreign functions. `ffi_rattle.rs.txt` beside this file holds the declarations that
//! replace these imports in a Rattle build.

pub(crate) use sr_tls_ffi::{
    client_config_error, client_config_new, client_config_status, server_config_error,
    server_config_fingerprint, server_config_leaf_pem, server_config_names, server_config_new,
    server_config_not_after, server_config_not_before, server_config_self_signed,
    server_config_status, session_alpn, session_error, session_is_handshaking, session_new_client,
    session_new_server, session_process, session_protocol_version, session_read_plain,
    session_read_tls, session_send_close_notify, session_status, session_transport_eof,
    session_wants_read, session_wants_write, session_write_plain, session_write_tls, ClientConfig,
    ServerConfig, Session,
};
