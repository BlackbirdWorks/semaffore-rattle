//! Why a connection cannot be made: the relay's own dial, by the type of what fails.
//!
//! The client layer words a failure to make a connection for a request, not for a start check. Semaphore reads the class
//! from typed errors of the dial (`connectcheck.Classify`: `*net.DNSError`, `syscall.ECONNREFUSED`,
//! `tls.RecordHeaderError` and `x509` errors, a deadline). This does the same, one step at a time, with the kind of the
//! error of each step:
//!
//! | step | failure | class |
//! |---|---|---|
//! | resolve the name | any error, no address, or no answer in the bound | `dns` |
//! | connect the socket | `io::ErrorKind::ConnectionRefused` | `refused` |
//! | connect the socket | `io::ErrorKind::TimedOut`, or no answer in the bound | `timeout` |
//! | connect the socket | any other kind | `other` |
//! | TLS handshake (only when `tls.enable`) | a TLS error, or `io::ErrorKind::InvalidData` | `tls` |
//! | TLS handshake | no answer in the bound, or `io::ErrorKind::TimedOut` | `timeout` |
//! | TLS handshake | any other kind, the end of the stream included | `other` |
//! | all steps pass | the client failed for another reason | none (the class is `other`) |
//!
//! A name that resolves to several addresses is tried address by address, as Go's `net.Dialer` does: one that passes
//! ends the dial, otherwise the class is that of the first failure. The roots are the system roots plus the bundle
//! of the connection (semaphore `tlsroots`), for the dial and for the client alike.

use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sr_core::poll::Class;
use sr_rt::net::{lookup_host, TcpStream};
use sr_rt::{Handle, Timer};
use sr_tls::{ClientTls, RustlsClient, RustlsSession, TlsError, TlsSession};

use crate::client;

const CHUNK: usize = 16 * 1024;

/// The certificates the platform trusts.
#[derive(Clone)]
pub enum SystemRoots {
    /// Read from the platform when the settings are built.
    Platform,
    /// Given as PEM (a test puts a run-time root here).
    Pem(Arc<[u8]>),
}

/// What a connection trusts: the system roots and, in addition, the CA bundle of the connection.
#[derive(Clone)]
pub struct Roots {
    system: SystemRoots,
    bundle: Option<Vec<u8>>,
}

impl Roots {
    /// The roots of `system` plus the PEM of `bundle`.
    #[must_use]
    pub const fn new(system: SystemRoots, bundle: Option<Vec<u8>>) -> Self {
        Self { system, bundle }
    }

    /// The TLS settings of the client. It reads files, so a caller on the runtime runs it on the blocking pool.
    ///
    /// # Errors
    /// [`TlsError`] when nothing is left to trust, or the library refuses.
    pub fn trust(&self) -> Result<Arc<RustlsClient>, TlsError> {
        let bundle = self.bundle.as_deref().unwrap_or_default();
        match &self.system {
            SystemRoots::Platform => client::trust(true, bundle),
            SystemRoots::Pem(system) => {
                let mut all = system.to_vec();
                all.push(b'\n');
                all.extend_from_slice(bundle);
                client::trust(false, &all)
            }
        }
    }
}

/// What the relay dials, kept from the connection settings.
#[derive(Clone)]
pub struct Dial {
    host: String,
    port: u16,
    tls: Option<Roots>,
    /// The bound of the whole dial.
    bound: Duration,
}

impl Dial {
    /// The dial of the first of `addresses`; `roots` is set when TLS is on.
    #[must_use]
    pub fn of(addresses: &[(String, u16)], roots: Option<Roots>, bound: Duration) -> Option<Self> {
        addresses.first().map(|(host, port)| Self {
            host: host.clone(),
            port: *port,
            tls: roots,
            bound,
        })
    }

    /// The class of the failure to make the connection, `None` when every step passes.
    pub async fn class(&self, handle: &Handle, timer: &dyn Timer) -> Option<Class> {
        let lookup = lookup_host(handle, &self.host, self.port);
        self.class_with(handle, timer, lookup).await
    }

    /// Like [`Self::class`], with the lookup of the name given (a resolver that answers as the test wants).
    pub async fn class_with<F>(
        &self,
        handle: &Handle,
        timer: &dyn Timer,
        lookup: F,
    ) -> Option<Class>
    where
        F: Future<Output = std::io::Result<Vec<SocketAddr>>>,
    {
        // one deadline for the steps: the whole dial is bounded by the connect timeout
        let now = timer.now();
        let deadline = now.checked_add(self.bound).unwrap_or(now);
        let Ok(Ok(addresses)) = sr_rt::timeout_at(timer, deadline, lookup).await else {
            return Some(Class::Dns);
        };
        if addresses.is_empty() {
            return Some(Class::Dns);
        }
        let mut first = None;
        let mut left = addresses.len();
        for address in addresses {
            match self
                .try_address(handle, timer, address, (deadline, left))
                .await
            {
                None => return None,
                Some(class) => {
                    first.get_or_insert(class);
                }
            }
            left = left.saturating_sub(1);
        }
        first
    }

    /// One address: connect, then the handshake when TLS is on. `left` addresses (this one included) share the time.
    async fn try_address(
        &self,
        handle: &Handle,
        timer: &dyn Timer,
        address: SocketAddr,
        (deadline, left): (Instant, usize),
    ) -> Option<Class> {
        let now = timer.now();
        let remaining = deadline.saturating_duration_since(now);
        let share = remaining
            .checked_div(u32::try_from(left).unwrap_or(1).max(1))
            .unwrap_or(remaining);
        let slice = now.checked_add(share).unwrap_or(deadline);
        let connect = TcpStream::connect(handle, address);
        let stream = match sr_rt::timeout_at(timer, slice, connect).await {
            Err(_) => return Some(Class::Timeout),
            Ok(Err(err)) => {
                return Some(match err.kind() {
                    ErrorKind::ConnectionRefused => Class::Refused,
                    ErrorKind::TimedOut => Class::Timeout,
                    _ => Class::Other,
                });
            }
            Ok(Ok(stream)) => stream,
        };
        let roots = self.tls.clone()?;
        let trust = handle.spawn_blocking(move || roots.trust()).await.ok()?;
        // nothing to trust: no certificate can pass
        let Ok(trust) = trust else {
            return Some(Class::Tls);
        };
        let mut session = trust.session(&self.host).ok()?;
        match sr_rt::timeout_at(timer, deadline, shake(&stream, &mut session)).await {
            Err(_) => Some(Class::Timeout),
            Ok(result) => result.err(),
        }
    }
}

fn io_class(err: &std::io::Error) -> Class {
    match err.kind() {
        ErrorKind::InvalidData => Class::Tls,
        ErrorKind::TimedOut => Class::Timeout,
        _ => Class::Other,
    }
}

/// Runs the handshake to its end.
async fn shake(stream: &TcpStream, session: &mut RustlsSession) -> Result<(), Class> {
    let mut buffer = vec![0_u8; CHUNK];
    loop {
        while session.wants_write() {
            let length = session.write_tls(&mut buffer);
            if length == 0 {
                break;
            }
            let owed = buffer.get(..length).unwrap_or_default();
            stream.write_all(owed).await.map_err(|err| io_class(&err))?;
        }
        if !session.is_handshaking() {
            return Ok(());
        }
        let length = stream
            .read(&mut buffer)
            .await
            .map_err(|err| io_class(&err))?;
        if length == 0 {
            return Err(Class::Other);
        }
        let mut rest = buffer.get(..length).unwrap_or_default();
        while !rest.is_empty() {
            let taken = session.read_tls(rest).min(rest.len());
            session.process().map_err(|_| Class::Tls)?;
            if taken == 0 {
                break;
            }
            rest = rest.get(taken..).unwrap_or_default();
        }
    }
}
