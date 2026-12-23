//! A [`TlsSession`] over a TCP stream: it moves the ciphertext between the two, for either side of a connection.

// TODO(sr-tls): move, the listener needs the same pump.

use std::error::Error;
use std::fmt;
use std::io::ErrorKind;

use sr_rt::net::TcpStream;
use sr_tls::{PlainRead, TlsError, TlsSession};

const CHUNK: usize = 16 * 1024;

/// Why a TLS stream failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    /// The session failed.
    Tls(TlsError),
    /// The TCP stream failed, or ended without `close_notify`.
    Io(ErrorKind),
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tls(error) => error.fmt(f),
            Self::Io(kind) => write!(f, "the connection failed: {kind}"),
        }
    }
}

impl Error for StreamError {}

fn io(error: std::io::Error) -> StreamError {
    StreamError::Io(error.kind())
}

/// An encrypted stream that owns its connection. A future of this type that is dropped half way leaves the stream
/// unusable: close it.
pub struct TlsStream<S> {
    tcp: TcpStream,
    session: S,
    /// Ciphertext the session has not taken yet.
    pending: Vec<u8>,
    ended: bool,
}

impl<S: TlsSession> TlsStream<S> {
    /// Runs the handshake of `session` over `tcp`. It has no time limit of its own.
    ///
    /// # Errors
    /// [`StreamError`]; the peer has been sent the alert, as far as it takes it.
    pub async fn handshake(tcp: TcpStream, session: S) -> Result<Self, StreamError> {
        let mut stream = Self {
            tcp,
            session,
            pending: Vec::new(),
            ended: false,
        };
        loop {
            stream.flush().await?;
            if !stream.session.is_handshaking() {
                return Ok(stream);
            }
            if stream.ended {
                return Err(StreamError::Io(ErrorKind::UnexpectedEof));
            }
            stream.fill().await?;
        }
    }

    /// Reads plaintext, at least one byte; zero once the peer has sent `close_notify`.
    ///
    /// # Errors
    /// [`StreamError`]; [`ErrorKind::UnexpectedEof`] for a stream that ends without `close_notify`.
    pub async fn read(&mut self, out: &mut [u8]) -> Result<usize, StreamError> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            match self.session.read_plain(out).map_err(StreamError::Tls)? {
                PlainRead::Data(length) => return Ok(length),
                PlainRead::CleanEof => return Ok(0),
                PlainRead::UncleanEof => return Err(StreamError::Io(ErrorKind::UnexpectedEof)),
                PlainRead::WouldBlock => {
                    self.flush().await?;
                    if self.ended && self.pending.is_empty() {
                        return Err(StreamError::Io(ErrorKind::UnexpectedEof));
                    }
                    self.fill().await?;
                }
            }
        }
    }

    /// Encrypts and sends all of `data`.
    ///
    /// # Errors
    /// [`StreamError`].
    pub async fn write_all(&mut self, data: &[u8]) -> Result<(), StreamError> {
        let mut rest = data;
        while !rest.is_empty() {
            let taken = self.session.write_plain(rest);
            self.flush().await?;
            if taken == 0 {
                return Err(StreamError::Io(ErrorKind::WriteZero));
            }
            rest = rest.get(taken..).unwrap_or_default();
        }
        Ok(())
    }

    /// Sends `close_notify`, which tells the peer that nothing was cut off.
    ///
    /// # Errors
    /// [`StreamError`].
    pub async fn close(&mut self) -> Result<(), StreamError> {
        self.session.send_close_notify();
        self.flush().await
    }

    /// The session, for what was negotiated.
    pub const fn session(&self) -> &S {
        &self.session
    }

    /// The connection underneath.
    pub const fn tcp(&self) -> &TcpStream {
        &self.tcp
    }

    async fn flush(&mut self) -> Result<(), StreamError> {
        let mut chunk = vec![0_u8; CHUNK];
        while self.session.wants_write() {
            let length = self.session.write_tls(&mut chunk);
            if length == 0 {
                break;
            }
            let bytes = chunk.get(..length).unwrap_or_default();
            self.tcp.write_all(bytes).await.map_err(io)?;
        }
        Ok(())
    }

    /// Gives the session more ciphertext: what is left from before, else what the connection brings.
    async fn fill(&mut self) -> Result<(), StreamError> {
        if self.pending.is_empty() {
            let mut chunk = vec![0_u8; CHUNK];
            let length = self.tcp.read(&mut chunk).await.map_err(io)?;
            if length == 0 {
                self.ended = true;
                self.session.transport_eof();
            } else {
                chunk.truncate(length);
                self.pending = chunk;
            }
        }
        let taken = self.session.read_tls(&self.pending).min(self.pending.len());
        self.pending.drain(..taken);
        if let Err(error) = self.session.process() {
            // the alert; the failure of the session is what matters if the peer is gone
            let _ = self.flush().await;
            return Err(StreamError::Tls(error));
        }
        if taken == 0 && !self.pending.is_empty() {
            // a session that takes nothing and has no plaintext to give would be asked for ever
            return Err(StreamError::Io(ErrorKind::InvalidData));
        }
        Ok(())
    }
}

impl<S> fmt::Debug for TlsStream<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsStream")
            .field("tcp", &self.tcp)
            .finish_non_exhaustive()
    }
}
