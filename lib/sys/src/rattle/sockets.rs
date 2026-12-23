use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::os::linux;

use super::{checked, owned};

const AF_INET: u16 = 2;
const AF_INET6: u16 = 10;
/// `SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC`
const STREAM: u32 = 0x8_0801;
const IN_PROGRESS: i32 = 115;

/// `sockaddr_in` or `sockaddr_in6`, and its family.
fn encode(address: SocketAddr) -> (u16, Vec<u8>) {
    match address {
        SocketAddr::V4(address) => {
            let mut bytes = AF_INET.to_le_bytes().to_vec();
            bytes.extend_from_slice(&address.port().to_be_bytes());
            bytes.extend_from_slice(&address.ip().octets());
            bytes.extend_from_slice(&[0; 8]);
            (AF_INET, bytes)
        }
        SocketAddr::V6(address) => {
            let mut bytes = AF_INET6.to_le_bytes().to_vec();
            bytes.extend_from_slice(&address.port().to_be_bytes());
            bytes.extend_from_slice(&address.flowinfo().to_be_bytes());
            bytes.extend_from_slice(&address.ip().octets());
            bytes.extend_from_slice(&address.scope_id().to_le_bytes());
            (AF_INET6, bytes)
        }
    }
}

pub fn connect(address: SocketAddr) -> io::Result<TcpStream> {
    let (family, bytes) = encode(address);
    let stream = TcpStream::from(owned(linux::socket(u32::from(family), STREAM, 0))?);
    let answer = linux::connect(
        stream.as_raw_fd() as u32,
        Some(bytes.as_slice()),
        bytes.len() as u32,
    );
    match checked(answer) {
        Err(error) if error.raw_os_error() != Some(IN_PROGRESS) => Err(error),
        Ok(_) | Err(_) => Ok(stream),
    }
}

pub fn set_backlog(listener: &TcpListener, backlog: u32) -> io::Result<()> {
    checked(linux::listen(listener.as_raw_fd() as u32, backlog)).map(drop)
}

pub fn random(buffer: &mut [u8]) -> io::Result<()> {
    let mut filled = 0;
    while filled < buffer.len() {
        let rest = &mut buffer[filled..];
        match checked(linux::getrandom(rest, 0)) {
            Ok(count) => filled += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
