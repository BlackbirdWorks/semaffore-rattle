use std::io::{ErrorKind, Read, Write};

use rustls::pki_types::ServerName;
use rustls::{AlertDescription, CertificateError, ClientConnection, Connection, ServerConnection};

use crate::{
    copy_out, guard, ClientConfig, Failure, ServerConfig, ALERT, BAD_PEER_CERTIFICATE,
    BAD_SERVER_NAME, CONFIG, EXPIRED, INTERNAL, NOT_YET_VALID, NO_COMMON_PROTOCOL, OK, PROTOCOL,
    UNKNOWN_ISSUER, WRONG_NAME,
};

/// The bound of the plaintext and of the ciphertext that wait to be written.
const BUFFER_LIMIT: usize = 64 * 1024;
const WOULD_BLOCK: i64 = -1;
const CLEAN_EOF: i64 = -2;
const UNCLEAN_EOF: i64 = -3;
const FAILED: i64 = -4;

/// One side of one connection. Changed only through `&mut`.
pub struct Session {
    connection: Option<Connection>,
    failure: Option<Failure>,
    ended: bool,
    closed: bool,
}

fn classify(error: &rustls::Error) -> u32 {
    use rustls::Error;
    match error {
        Error::InvalidCertificate(why) => match why {
            CertificateError::UnknownIssuer => UNKNOWN_ISSUER,
            CertificateError::Expired | CertificateError::ExpiredContext { .. } => EXPIRED,
            CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
                NOT_YET_VALID
            }
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
                WRONG_NAME
            }
            _ => BAD_PEER_CERTIFICATE,
        },
        Error::AlertReceived(AlertDescription::NoApplicationProtocol)
        | Error::NoApplicationProtocol => NO_COMMON_PROTOCOL,
        Error::AlertReceived(_) => ALERT,
        _ => PROTOCOL,
    }
}

impl Session {
    fn new(connection: Result<Connection, Failure>) -> Self {
        let (connection, failure) = match connection {
            Ok(mut connection) => {
                connection.set_buffer_limit(Some(BUFFER_LIMIT));
                (Some(connection), None)
            }
            Err(failure) => (None, Some(failure)),
        };
        Self {
            connection,
            failure,
            ended: false,
            closed: false,
        }
    }

    /// Run `body` on the connection; after a panic the connection is gone and the session says so.
    fn with<T: Copy>(&mut self, fallback: T, body: impl FnOnce(&mut Connection) -> T) -> T {
        let Some(connection) = self.connection.as_mut() else {
            return fallback;
        };
        let answer = guard(None, || Some(body(connection)));
        answer.unwrap_or_else(|| {
            self.connection = None;
            self.failure = Some(Failure::new(INTERNAL, "panic"));
            fallback
        })
    }

    fn look<T>(&self, fallback: T, body: impl FnOnce(&Connection) -> T) -> T {
        match &self.connection {
            Some(connection) => guard(None, || Some(body(connection))).unwrap_or(fallback),
            None => fallback,
        }
    }
}

/// Gives the server side of a new connection; it keeps the configuration alive on its own.
#[must_use]
pub fn session_new_server(config: &ServerConfig) -> Session {
    Session::new(guard(Err(Failure::new(INTERNAL, "panic")), || {
        ServerConnection::new(config.rustls()?)
            .map(Connection::from)
            .map_err(|error| Failure::new(CONFIG, error.to_string()))
    }))
}

/// Gives the client side of a new connection to `server_name` (DNS name or IP address), which the certificate has to carry.
#[must_use]
pub fn session_new_client(config: &ClientConfig, server_name: &str) -> Session {
    Session::new(guard(Err(Failure::new(INTERNAL, "panic")), || {
        let name = ServerName::try_from(server_name.to_owned())
            .map_err(|_| Failure::new(BAD_SERVER_NAME, ""))?;
        ClientConnection::new(config.rustls()?, name)
            .map(Connection::from)
            .map_err(|error| Failure::new(CONFIG, error.to_string()))
    }))
}

/// Answers 0 while the session has not failed, its failure code from then on.
#[must_use]
pub fn session_status(session: &Session) -> u32 {
    session.failure.as_ref().map_or(OK, |failure| failure.code)
}

/// Writes the detail of the failure and answers its length; 0 without a failure.
pub fn session_error(session: &Session, out: &mut [u8]) -> usize {
    session
        .failure
        .as_ref()
        .map_or(0, |failure| copy_out(failure.text.as_bytes(), out))
}

/// Takes ciphertext and answers how many bytes of `input` it took, at most its length; 0 means process and read plaintext first, or that the session failed or ended.
pub fn session_read_tls(session: &mut Session, input: &[u8]) -> usize {
    // an empty read is how rustls learns of an end; only `session_transport_eof` says that
    if input.is_empty() || session.ended || session.failure.is_some() {
        return 0;
    }
    session.with(0, |connection| {
        let mut rest = input;
        connection.read_tls(&mut rest).unwrap_or(0)
    })
}

/// Says that the transport has ended.
pub fn session_transport_eof(session: &mut Session) {
    session.ended = true;
}

/// Works through the ciphertext taken and answers the status; after a failure the same code at every call.
pub fn session_process(session: &mut Session) -> u32 {
    if session.failure.is_none() {
        let mut error = None;
        session.with((), |connection| {
            error = connection.process_new_packets().err();
        });
        if let Some(error) = error {
            session.failure = Some(Failure::new(classify(&error), error.to_string()));
        }
    }
    session_status(session)
}

/// Writes ciphertext (an alert included) to the front of `out` and answers how many bytes, at most its length.
pub fn session_write_tls(session: &mut Session, out: &mut [u8]) -> usize {
    session.with(0, |connection| {
        let mut rest = out;
        connection.write_tls(&mut rest).unwrap_or(0)
    })
}

/// Reads plaintext into the front of `out`: the number of bytes (at most its length), or -1 nothing yet, -2 ended by close_notify, -3 ended without it, -4 failed.
pub fn session_read_plain(session: &mut Session, out: &mut [u8]) -> i64 {
    if out.is_empty() {
        return 0;
    }
    let read = session.with(FAILED, |connection| match connection.reader().read(out) {
        Ok(0) => CLEAN_EOF,
        Ok(length) => i64::try_from(length).unwrap_or(FAILED),
        Err(error) if error.kind() == ErrorKind::WouldBlock => WOULD_BLOCK,
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => UNCLEAN_EOF,
        Err(_) => FAILED,
    });
    match read {
        WOULD_BLOCK if session.failure.is_some() => FAILED,
        WOULD_BLOCK if session.ended => UNCLEAN_EOF,
        other => other,
    }
}

/// Queues plaintext and answers how many bytes from the front of `data` were accepted; 0 when the buffer is full, after close_notify or after a failure.
pub fn session_write_plain(session: &mut Session, data: &[u8]) -> usize {
    if session.closed || session.failure.is_some() {
        return 0;
    }
    session.with(0, |connection| connection.writer().write(data).unwrap_or(0))
}

/// Answers whether the session can use more ciphertext.
#[must_use]
pub fn session_wants_read(session: &Session) -> bool {
    !session.ended
        && session.failure.is_none()
        && session.look(false, |connection| connection.wants_read())
}

/// Answers whether `session_write_tls` has bytes to give.
#[must_use]
pub fn session_wants_write(session: &Session) -> bool {
    session.look(false, |connection| connection.wants_write())
}

/// Answers whether the handshake is still running.
#[must_use]
pub fn session_is_handshaking(session: &Session) -> bool {
    session.look(false, |connection| connection.is_handshaking())
}

/// Writes the protocol ALPN agreed on and answers its length; 0 when there is none.
pub fn session_alpn(session: &Session, out: &mut [u8]) -> usize {
    session.look(0, |connection| {
        connection
            .alpn_protocol()
            .map_or(0, |name| copy_out(name, out))
    })
}

/// Answers the version agreed on as its wire number, 0 before it is known.
#[must_use]
pub fn session_protocol_version(session: &Session) -> u16 {
    session.look(0, |connection| {
        connection.protocol_version().map_or(0, u16::from)
    })
}

/// Queues close_notify; later `session_write_plain` calls accept nothing.
pub fn session_send_close_notify(session: &mut Session) {
    if !session.closed {
        session.closed = true;
        session.with((), |connection| connection.send_close_notify());
    }
}
