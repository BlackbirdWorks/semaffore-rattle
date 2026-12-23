//! The client: one exchange on a pooled or a new connection.

use std::fmt;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sr_http1::{BodyLength, Event, Limits, Request, ResponseHead, ResponseParser};
use sr_rt::net::{lookup_host, TcpStream};
use sr_rt::{timeout_at, Handle, Timer};
use sr_tls::{ClientTls, RustlsClient, StreamError, TlsStream};

use crate::error::{Cause, HttpError};
use crate::pool::{Counted, Key, Pool};
use crate::port::{HttpRequest, HttpResponse, HttpSend, RequestHook, RequestSpan, SendFuture};

const READ_CHUNK: usize = 16 * 1024;

/// The limits of a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// The time for the name lookup, the TCP connection and the TLS handshake together.
    pub connect_timeout: Duration,
    /// Idle connections kept, over all servers.
    pub max_idle: usize,
    /// Idle connections kept for one scheme, host and port.
    pub max_idle_per_host: usize,
    /// How long an idle connection may be used again.
    pub idle_timeout: Duration,
    /// Bytes of the status line and the headers of an answer.
    pub max_head: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            max_idle: 64,
            max_idle_per_host: 32,
            idle_timeout: Duration::from_secs(20),
            max_head: 64 * 1024,
        }
    }
}

enum Stream<S> {
    Plain(TcpStream),
    Tls(Box<TlsStream<S>>),
}

struct Connection<S> {
    stream: Stream<S>,
    _counted: Counted,
}

impl<S: sr_tls::TlsSession> Connection<S> {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), Cause> {
        match &mut self.stream {
            Stream::Plain(tcp) => tcp
                .write_all(bytes)
                .await
                .map_err(|error| Cause::Io(error.kind())),
            Stream::Tls(tls) => tls.write_all(bytes).await.map_err(stream_cause),
        }
    }

    async fn read(&mut self, out: &mut [u8]) -> Result<usize, Cause> {
        match &mut self.stream {
            Stream::Plain(tcp) => tcp.read(out).await.map_err(|error| Cause::Io(error.kind())),
            Stream::Tls(tls) => tls.read(out).await.map_err(stream_cause),
        }
    }
}

fn failed(cause: Cause, status: Option<u16>, answered: bool) -> Broken {
    let error = match status {
        Some(status) => HttpError::after_head(cause, status),
        None => HttpError::new(cause),
    };
    Broken { error, answered }
}

fn stream_cause(error: StreamError) -> Cause {
    match error {
        StreamError::Tls(error) => Cause::Tls(error),
        StreamError::Io(ErrorKind::UnexpectedEof) => Cause::Closed,
        StreamError::Io(kind) => Cause::Io(kind),
    }
}

/// Why an exchange on one connection failed, and whether a byte of an answer had come.
struct Broken {
    error: HttpError,
    answered: bool,
}

struct Answer {
    response: HttpResponse,
    reusable: bool,
}

type Session<T> = <T as ClientTls>::Session;

/// The client over the network.
pub struct HttpClient<T: ClientTls = RustlsClient> {
    handle: Handle,
    timer: Arc<dyn Timer>,
    tls: Option<T>,
    hook: Option<Arc<dyn RequestHook>>,
    config: Config,
    pool: Pool<Connection<Session<T>>>,
    open: Arc<AtomicUsize>,
}

impl<T> HttpClient<T>
where
    T: ClientTls + Send + Sync,
    T::Session: Send,
{
    /// A client that resolves and connects on the runtime of `handle`. Without `tls` it refuses `https`.
    #[must_use]
    pub fn new(handle: Handle, timer: Arc<dyn Timer>, tls: Option<T>, config: Config) -> Self {
        Self {
            handle,
            timer,
            tls,
            hook: None,
            config,
            pool: Pool::new(
                config.max_idle,
                config.max_idle_per_host,
                config.idle_timeout,
            ),
            open: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// The same client, telling `hook` of every request.
    #[must_use]
    pub fn with_hook(mut self, hook: Arc<dyn RequestHook>) -> Self {
        self.hook = Some(hook);
        self
    }

    /// Connections that are open, in use or idle.
    #[must_use]
    pub fn open_connections(&self) -> usize {
        self.open.load(Ordering::Acquire)
    }

    /// Connections that wait to be used again. Those past their lifetime are closed first.
    #[must_use]
    pub fn idle_connections(&self) -> usize {
        self.pool.len(self.timer.now())
    }

    async fn connect(&self, request: &HttpRequest) -> Result<Connection<Session<T>>, HttpError> {
        let url = &request.url;
        let tls = if url.is_https() {
            let tls = self.tls.as_ref().ok_or(HttpError::new(Cause::NoTls))?;
            Some(
                tls.session(url.host())
                    .map_err(|error| HttpError::new(Cause::Tls(error)))?,
            )
        } else {
            None
        };
        let dial = async {
            let tcp = self.dial(url.host(), url.port()).await?;
            let counted = Counted::new(&self.open);
            let stream = match tls {
                None => Stream::Plain(tcp),
                Some(session) => Stream::Tls(Box::new(
                    TlsStream::handshake(tcp, session)
                        .await
                        .map_err(stream_cause)?,
                )),
            };
            Ok::<_, Cause>(Connection {
                stream,
                _counted: counted,
            })
        };
        let now = self.timer.now();
        let deadline = now.checked_add(self.config.connect_timeout).unwrap_or(now);
        match timeout_at(&*self.timer, deadline, dial).await {
            Ok(made) => made.map_err(HttpError::new),
            Err(_) => Err(HttpError::new(Cause::ConnectTimeout)),
        }
    }

    /// The first address of `host` that takes a connection, in the resolver's order.
    async fn dial(&self, host: &str, port: u16) -> Result<TcpStream, Cause> {
        let addresses = lookup_host(&self.handle, host, port)
            .await
            .map_err(|_| Cause::Dns)?;
        let mut last = Cause::Dns;
        for address in addresses {
            match TcpStream::connect(&self.handle, address).await {
                Ok(tcp) => {
                    // a request is one write: waiting to fill a segment only delays it
                    let _ = tcp.set_nodelay(true);
                    return Ok(tcp);
                }
                Err(error) => last = Cause::Connect(error.kind()),
            }
        }
        Err(last)
    }

    async fn exchange(&self, request: &HttpRequest) -> Result<HttpResponse, HttpError> {
        let url = &request.url;
        let key: Key = (url.is_https(), url.host().to_owned(), url.port());
        let (bytes, keep_alive) = encode(request).map_err(HttpError::new)?;
        if let Some(mut connection) = self.pool.take(&key, self.timer.now()) {
            match self.converse(&mut connection, request, &bytes).await {
                Ok(answer) => return Ok(self.keep(key, connection, answer, keep_alive)),
                // the server may have closed it while it was idle: nothing came back, so send again
                Err(broken) if !broken.answered && request.method.is_idempotent() => {}
                Err(broken) => return Err(broken.error),
            }
        }
        let mut connection = self.connect(request).await?;
        let answer = self
            .converse(&mut connection, request, &bytes)
            .await
            .map_err(|broken| broken.error)?;
        Ok(self.keep(key, connection, answer, keep_alive))
    }

    fn keep(
        &self,
        key: Key,
        connection: Connection<Session<T>>,
        answer: Answer,
        keep_alive: bool,
    ) -> HttpResponse {
        if answer.reusable && keep_alive {
            self.pool.put(key, connection, self.timer.now());
        }
        answer.response
    }

    async fn converse(
        &self,
        connection: &mut Connection<Session<T>>,
        request: &HttpRequest,
        bytes: &[u8],
    ) -> Result<Answer, Broken> {
        let mut answered = false;
        let mut status = None;
        if let Err(cause) = connection.write_all(bytes).await {
            return Err(failed(cause, None, false));
        }
        let limits = Limits::new(self.config.max_head, request.max_body);
        let mut parser = ResponseParser::new(limits, request.method.name());
        let mut chunk = vec![0_u8; READ_CHUNK];
        let mut head: Option<ResponseHead> = None;
        let mut body = Vec::new();
        let protocol = |error| match error {
            sr_http1::ParseError::BodyTooLarge => Cause::BodyTooLarge,
            sr_http1::ParseError::Incomplete => Cause::Closed,
            other => Cause::Protocol(other),
        };
        loop {
            let length = connection
                .read(&mut chunk)
                .await
                .map_err(|cause| failed(cause, status, answered))?;
            if length == 0 {
                // the end of the stream ends a body that has no other end
                let end = parser
                    .eof()
                    .map_err(|error| failed(protocol(error), status, answered))?;
                match (end, head.take()) {
                    (Some(Event::End(_)), Some(parsed)) => {
                        return Ok(Answer {
                            response: HttpResponse {
                                status: parsed.status(),
                                headers: parsed.headers().clone(),
                                body,
                            },
                            reusable: false,
                        });
                    }
                    _ => return Err(failed(Cause::Closed, status, answered)),
                }
            }
            answered = true;
            let mut input = chunk.get(..length).unwrap_or_default();
            loop {
                let (used, event) = parser
                    .feed(input)
                    .map_err(|error| failed(protocol(error), status, answered))?;
                input = input.get(used..).unwrap_or_default();
                match event {
                    Some(Event::Head(parsed)) => {
                        status = Some(parsed.status());
                        head = Some(parsed);
                    }
                    Some(Event::Data(data)) => body.extend_from_slice(data),
                    Some(Event::End(_)) => {
                        let Some(parsed) = head.take() else {
                            return Err(failed(Cause::Closed, status, answered));
                        };
                        return Ok(Answer {
                            reusable: parsed.keep_alive() && input.is_empty(),
                            response: HttpResponse {
                                status: parsed.status(),
                                headers: parsed.headers().clone(),
                                body,
                            },
                        });
                    }
                    None => break,
                }
            }
        }
    }
}

/// The bytes of the request, and whether it lets the connection be used again.
fn encode(request: &HttpRequest) -> Result<(Vec<u8>, bool), Cause> {
    let mut headers = request.headers.clone();
    if !headers.contains("host") {
        headers
            .append("host", request.url.authority())
            .map_err(|error| Cause::Request(error.into()))?;
    }
    let length = u64::try_from(request.body.0.len()).unwrap_or(u64::MAX);
    let mut bytes = Vec::new();
    let mut encoder = Request::new(
        request.method.name(),
        request.url.target(),
        &headers,
        BodyLength::Known(length),
    )
    .write(&mut bytes)
    .map_err(Cause::Request)?;
    encoder
        .data(&mut bytes, &request.body.0)
        .map_err(Cause::Request)?;
    encoder.finish(&mut bytes).map_err(Cause::Request)?;
    Ok((bytes, encoder.keep_alive()))
}

impl<T> HttpSend for HttpClient<T>
where
    T: ClientTls + Send + Sync,
    T::Session: Send,
{
    fn send(&self, mut request: HttpRequest, deadline: Instant) -> SendFuture<'_> {
        Box::pin(async move {
            let span = self
                .hook
                .as_ref()
                .map(|hook| hook.start(request.method, &request.url, &mut request.headers));
            let outcome = timeout_at(&*self.timer, deadline, self.exchange(&request))
                .await
                .unwrap_or_else(|_| Err(HttpError::new(Cause::Timeout)));
            end_span(span, &outcome);
            outcome
        })
    }
}

// a plain fn: Rattle can't send an `async` block that consumes a boxed trait object itself
fn end_span(span: Option<Box<dyn RequestSpan>>, outcome: &Result<HttpResponse, HttpError>) {
    if let Some(span) = span {
        span.finish(outcome.as_ref().map(|answer| answer.status));
    }
}

impl<T: ClientTls> fmt::Debug for HttpClient<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpClient")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}
