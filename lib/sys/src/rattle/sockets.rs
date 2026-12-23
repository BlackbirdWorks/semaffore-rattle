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
    // The families and lengths are literals, which the contracts of the calls ask for.
    let descriptor = if family == AF_INET {
        linux::socket(2, STREAM, 0)
    } else {
        linux::socket(10, STREAM, 0)
    };
    let stream = TcpStream::from(owned(descriptor)?);
    let fd = stream.as_raw_fd() as u32;
    let answer = if bytes.len() == 16 {
        linux::connect(fd, Some(bytes.as_slice()), 16)
    } else if bytes.len() == 28 {
        linux::connect(fd, Some(bytes.as_slice()), 28)
    } else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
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
