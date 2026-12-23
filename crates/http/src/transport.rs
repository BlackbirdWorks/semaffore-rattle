//! The bytes of a connection, in cleartext or under TLS. All methods take `&self`, and a dropped future loses nothing.

use std::io::{self, ErrorKind};
use std::sync::{Mutex, PoisonError};

use sr_rt::net::TcpStream;
use sr_tls::{PlainRead, Protocol, RustlsSession, TlsSession};

const CHUNK: usize = 16 * 1024;

pub(crate) enum Transport {
    Plain(TcpStream),
    Tls(Box<Secured>),
}

/// A TLS session over a socket.
// TODO(sr-tls): merge with the pump of `sr-httpclient`
pub(crate) struct Secured {
    socket: TcpStream,
    state: Mutex<State>,
    /// One writer of ciphertext at a time, so that records stay in order.
    gate: sr_rt::Mutex<()>,
}

struct State {
    session: RustlsSession,
    /// Ciphertext the session gave that the socket has not taken.
    out: Vec<u8>,
    /// Ciphertext of the socket that the session has not taken.
    held: Vec<u8>,
}

fn broken() -> io::Error {
    ErrorKind::InvalidData.into()
}

impl Secured {
    /// `seen` is what was read from the socket before the session was made.
    pub(crate) fn new(socket: TcpStream, session: RustlsSession, seen: Vec<u8>) -> Self {
        Self {
            socket,
            state: Mutex::new(State {
                session,
                out: Vec::new(),
                held: seen,
            }),
            gate: sr_rt::Mutex::new(()),
        }
    }

    fn with<R>(&self, work: impl FnOnce(&mut State) -> R) -> R {
        work(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    async fn flush(&self) -> io::Result<()> {
        let _one = self.gate.lock().await;
        loop {
            let part = self.with(|state| {
                if state.out.is_empty() {
                    let mut room = vec![0; CHUNK];
                    let length = state.session.write_tls(&mut room);
                    room.truncate(length);
                    state.out = room;
                }
                state.out.clone()
            });
            if part.is_empty() {
                return Ok(());
            }
            let written = self.socket.write(&part).await?;
            if written == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            self.with(|state| drop(state.out.drain(..written.min(state.out.len()))));
        }
    }

    /// Gives the session what is held; true when it took any.
    fn take_held(state: &mut State) -> io::Result<bool> {
        let taken = state.session.read_tls(&state.held).min(state.held.len());
        state.held.drain(..taken);
        state.session.process().map_err(|_| broken())?;
        Ok(taken > 0)
    }

    /// More ciphertext for the session, from what is held or from the socket.
    async fn pull(&self) -> io::Result<()> {
        if self.with(|state| !state.held.is_empty() && Self::take_held(state).unwrap_or(false)) {
            return Ok(());
        }
        let mut room = vec![0; CHUNK];
        let length = self.socket.read(&mut room).await?;
        room.truncate(length);
        self.with(|state| {
            if room.is_empty() {
                state.session.transport_eof();
                return state.session.process().map_err(|_| broken());
            }
            state.held.append(&mut room);
            while !state.held.is_empty() && Self::take_held(state)? {}
            Ok(())
        })
    }

    pub(crate) async fn handshake(&self) -> io::Result<()> {
        loop {
            let stepped = self.with(|state| {
                while !state.held.is_empty() && Self::take_held(state)? {}
                Ok::<_, io::Error>(state.session.is_handshaking())
            });
            // the alert of a failed handshake is sent too
            let flushed = self.flush().await;
            let more = stepped?;
            flushed?;
            if !more {
                return Ok(());
            }
            let mut room = vec![0; CHUNK];
            let length = self.socket.read(&mut room).await?;
            if length == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            self.with(|state| {
                state
                    .held
                    .extend_from_slice(room.get(..length).unwrap_or_default());
            });
        }
    }

    async fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let found = self.with(|state| state.session.read_plain(buffer));
            match found.map_err(|_| broken())? {
                PlainRead::Data(length) => return Ok(length),
                PlainRead::CleanEof | PlainRead::UncleanEof => return Ok(0),
                PlainRead::WouldBlock => {}
            }
            if self.with(|state| state.session.wants_write()) {
                self.flush().await?;
            }
            self.pull().await?;
        }
    }

    async fn write(&self, data: &[u8]) -> io::Result<usize> {
        // nothing is awaited after the bytes are taken: a dropped write either took them or did not
        self.flush().await?;
        match self.with(|state| state.session.write_plain(data)) {
            0 if !data.is_empty() => Err(ErrorKind::BrokenPipe.into()),
            taken => Ok(taken),
        }
    }
}

impl Transport {
    /// Whether ALPN chose HTTP/2.
    pub(crate) fn is_h2(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            Self::Tls(secured) => secured.with(|state| state.session.alpn() == Some(Protocol::H2)),
        }
    }

    pub(crate) async fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.read(buffer).await,
            Self::Tls(secured) => secured.read(buffer).await,
        }
    }

    /// Writes all of `data` and everything before it to the socket. A dropped call leaves the connection fit only to be
    /// closed.
    pub(crate) async fn write_all(&self, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Plain(socket) => socket.write_all(data).await,
            Self::Tls(secured) => {
                let mut rest = data;
                while !rest.is_empty() {
                    let taken = secured.write(rest).await?;
                    rest = rest.get(taken..).unwrap_or_default();
                }
                secured.flush().await
            }
        }
    }

    /// Ends this side: `close_notify` under TLS, then the end of the bytes.
    pub(crate) async fn close(&self) {
        let socket = match self {
            Self::Plain(socket) => socket,
            Self::Tls(secured) => {
                secured.with(|state| state.session.send_close_notify());
                // the peer may be gone already: there is nobody to tell
                let _ = secured.flush().await;
                &secured.socket
            }
        };
        let _ = socket.shutdown();
    }
}
