//! TCP on the reactor, and names resolved on the blocking pool.
//!
//! Every method takes `&self`, so one task may read while another writes a stream that they share. Dropping a future
//! leaves the stream as it was: no byte is lost. A future that outlives its runtime ends with an error.

use std::fmt;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, ToSocketAddrs};

use crate::executor::Handle;
use crate::reactor::{Direction, Registered};

/// The addresses of `host`, in the resolver's order. The lookup itself cannot be cancelled: it keeps its blocking
/// thread until it ends.
///
/// # Errors
///
/// The resolver found nothing, or the runtime has stopped.
pub async fn lookup_host(handle: &Handle, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    let host = host.to_string();
    let lookup = handle.spawn_blocking(move || {
        (host.as_str(), port)
            .to_socket_addrs()
            .map(Iterator::collect)
    });
    crate::fs::finished(lookup).await
}

/// A socket that takes connections.
pub struct TcpListener {
    io: Registered<std::net::TcpListener>,
}

impl TcpListener {
    /// Listens on `address`, with room for `backlog` connections that wait to be accepted.
    ///
    /// # Errors
    ///
    /// The address cannot be taken, or the runtime has stopped.
    pub fn bind(handle: &Handle, address: SocketAddr, backlog: u32) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind(address)?;
        sr_sys::set_backlog(&listener, backlog)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            io: Registered::new(handle.reactor(), listener)?,
        })
    }

    /// The next connection and its peer.
    ///
    /// # Errors
    ///
    /// The system refused, for instance for want of descriptors; the listener is still usable. Or the runtime has
    /// stopped.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, peer) = loop {
            let tick = self.io.ready(Direction::Read).await?;
            let accepted = self.io.get().accept();
            if let Some(result) = self.io.settle(Direction::Read, tick, accepted) {
                break result?;
            }
        };
        stream.set_nonblocking(true)?;
        let stream = TcpStream {
            io: Registered::new(self.io.reactor(), stream)?,
        };
        Ok((stream, peer))
    }

    /// # Errors
    ///
    /// The system refused.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.get().local_addr()
    }
}

impl fmt::Debug for TcpListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.io.get().fmt(f)
    }
}

/// Whether a connect that was started has ended, and how.
fn connected(stream: &std::net::TcpStream) -> io::Result<()> {
    if let Some(error) = stream.take_error()? {
        return Err(error);
    }
    match stream.peer_addr() {
        Err(error) if error.kind() == ErrorKind::NotConnected => Err(ErrorKind::WouldBlock.into()),
        peer => peer.map(drop),
    }
}

/// A connection. Dropping it closes it.
pub struct TcpStream {
    io: Registered<std::net::TcpStream>,
}

impl TcpStream {
    /// Connects. There is no time limit but the system's: wrap the call in [`crate::timeout`].
    ///
    /// # Errors
    ///
    /// The connection was refused or could not be made, or the runtime has stopped.
    pub async fn connect(handle: &Handle, address: SocketAddr) -> io::Result<Self> {
        let io = Registered::new(handle.reactor(), sr_sys::connect(address)?)?;
        loop {
            let tick = io.ready(Direction::Write).await?;
            let outcome = connected(io.get());
            if let Some(result) = io.settle(Direction::Write, tick, outcome) {
                result?;
                break;
            }
        }
        Ok(Self { io })
    }

    /// Reads what has arrived, at least one byte. Zero is the end of the peer's bytes, or an empty `buffer`.
    ///
    /// # Errors
    ///
    /// The connection failed, or the runtime has stopped.
    pub async fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let tick = self.io.ready(Direction::Read).await?;
            let mut stream = self.io.get();
            let count = stream.read(buffer);
            if let Some(result) = self.io.settle(Direction::Read, tick, count) {
                return result;
            }
        }
    }

    /// Fills `buffer`. Unlike [`Self::read`], dropping this future may lose what it had read.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::UnexpectedEof`] if the peer's bytes end first, and those of [`Self::read`].
    pub async fn read_exact(&self, buffer: &mut [u8]) -> io::Result<()> {
        let mut rest = buffer;
        while !rest.is_empty() {
            let count = self.read(rest).await?;
            if count == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            rest = rest.get_mut(count..).unwrap_or_default();
        }
        Ok(())
    }

    /// Writes as much of `bytes` as there is room for, at least one byte.
    ///
    /// # Errors
    ///
    /// The connection failed, or the runtime has stopped.
    pub async fn write(&self, bytes: &[u8]) -> io::Result<usize> {
        loop {
            let tick = self.io.ready(Direction::Write).await?;
            let mut stream = self.io.get();
            let count = stream.write(bytes);
            if let Some(result) = self.io.settle(Direction::Write, tick, count) {
                return result;
            }
        }
    }

    /// Writes all of `bytes`, waiting while the peer does not read. A caller that drops this future cannot tell how
    /// much was sent, and has to close the connection.
    ///
    /// # Errors
    ///
    /// Those of [`Self::write`].
    pub async fn write_all(&self, bytes: &[u8]) -> io::Result<()> {
        let mut rest = bytes;
        while !rest.is_empty() {
            let count = self.write(rest).await?;
            if count == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            rest = rest.get(count..).unwrap_or_default();
        }
        Ok(())
    }

    /// Ends the bytes to the peer. Reading goes on.
    ///
    /// # Errors
    ///
    /// The connection is gone.
    pub fn shutdown(&self) -> io::Result<()> {
        self.io.get().shutdown(Shutdown::Write)
    }

    /// # Errors
    ///
    /// The system refused.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.io.get().set_nodelay(nodelay)
    }

    /// # Errors
    ///
    /// The system refused.
    pub fn nodelay(&self) -> io::Result<bool> {
        self.io.get().nodelay()
    }

    /// # Errors
    ///
    /// The connection is gone.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.io.get().peer_addr()
    }

    /// # Errors
    ///
    /// The system refused.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.get().local_addr()
    }
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.io.get().fmt(f)
    }
}
