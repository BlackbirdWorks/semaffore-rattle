//! The server span of the main port (Go `apiChain` with `tracing.Handler`, outermost, and the filter that leaves the
//! health and probe paths and `observability.tracing.skipPaths` out).
//!
//! This is a wrapper that the wiring puts around the main service only when a tracer is configured: with no tracer the
//! relay serves the bare service and no code of this module runs.

use std::borrow::Cow;
use std::net::{IpAddr, SocketAddr};

use sr_core::source::BoxFuture;
use sr_core::trace::{ServerStart, SharedTracer, Span, SpanEnd};

use crate::ofrep::split_target;
use crate::server::{route_template, MainService};
use crate::service::{Body, BodyError, Head, Request, Response, Service, Version};

/// The most bytes of a path or a host that a span carries (Go `requestlog.MaxFieldBytes`).
const MAX_FIELD_BYTES: usize = 2048;

const HEALTH_PATHS: [&str; 4] = ["/health", "/livez", "/readyz", "/startupz"];

/// The value as it is when it has at most [`MAX_FIELD_BYTES`] bytes, else its first bytes cut at a character boundary
/// and a marker with the length (Go `requestlog.Bound`).
fn bound(value: &str) -> Cow<'_, str> {
    if value.len() <= MAX_FIELD_BYTES {
        return Cow::Borrowed(value);
    }
    let mut end = MAX_FIELD_BYTES;
    while end > 0 && !value.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    let head = value.get(..end).unwrap_or_default();
    Cow::Owned(format!("{head}...[cut: {} bytes]", value.len()))
}

/// The path as the router sees it (Go `cleanedPath`): `//` and dot segments removed, a trailing slash kept, the escapes
/// of a segment decoded except an encoded slash, which stays data of its segment.
fn cleaned_path(path: &str) -> Cow<'_, str> {
    let plain = path.starts_with('/')
        && !path.contains('%')
        && !path.contains("//")
        && !path
            .split('/')
            .any(|segment| segment == "." || segment == "..");
    if plain {
        return Cow::Borrowed(path);
    }
    let mut kept: Vec<String> = Vec::new();
    for segment in path.split('/') {
        let decoded = unescape(segment);
        match decoded.as_str() {
            "" | "." => {}
            ".." => {
                kept.pop();
            }
            _ => kept.push(decoded.replace('/', "%2F")),
        }
    }
    let mut cleaned = format!("/{}", kept.join("/"));
    if path.ends_with('/') && cleaned.len() > 1 {
        cleaned.push('/');
    }
    Cow::Owned(cleaned)
}

/// One path segment with its escapes decoded; a segment that is not valid UTF-8 after decoding stays as it is.
fn unescape(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let hex = |from: usize| {
            bytes
                .get(from..from.saturating_add(2))
                .and_then(|pair| std::str::from_utf8(pair).ok())
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
        };
        if let (b'%', Some(decoded)) = (byte, hex(at.saturating_add(1))) {
            out.push(decoded);
            at = at.saturating_add(3);
        } else {
            out.push(byte);
            at = at.saturating_add(1);
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| segment.to_owned())
}

/// A header value as text: visible ASCII and tabs only.
fn visible(value: &[u8]) -> Option<&str> {
    value
        .iter()
        .all(|&b| b == b'\t' || (b' '..0x7F).contains(&b))
        .then(|| std::str::from_utf8(value).ok())
        .flatten()
}

fn header<'a>(head: &'a Head, name: &str) -> Option<&'a str> {
    head.headers.get(name).and_then(visible)
}

/// The right-most `X-Forwarded-For` entry of the last line, when it is an address (Go `forwardedClient`).
fn forwarded_client(head: &Head) -> Option<String> {
    let line = head.headers.get_all("x-forwarded-for").last()?;
    let entry = visible(line)?.rsplit(',').next()?.trim();
    if let Ok(socket) = entry.parse::<SocketAddr>() {
        return Some(socket.ip().to_string());
    }
    entry
        .trim_matches(['[', ']'])
        .parse::<IpAddr>()
        .ok()
        .map(|ip| ip.to_string())
}

const fn version_text(version: Version) -> &'static str {
    match version {
        Version::Http10 => "1.0",
        Version::Http11 => "1.1",
        Version::H2 => "2.0",
    }
}

/// The bytes the handlers read from the body.
struct Counted<'a> {
    inner: &'a mut dyn Body,
    read: u64,
}

impl Body for Counted<'_> {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        Box::pin(async move {
            let part = self.inner.chunk().await?;
            if let Some(data) = &part {
                let length = u64::try_from(data.len()).unwrap_or(u64::MAX);
                self.read = self.read.saturating_add(length);
            }
            Ok(part)
        })
    }
}

/// The main service inside a server span.
pub struct Traced {
    inner: MainService,
    tracer: SharedTracer,
}

impl Traced {
    /// Wrap `inner`; every request but the probes and the skipped paths starts a server span on `tracer`.
    #[must_use]
    pub fn new(inner: MainService, tracer: SharedTracer) -> Self {
        Self { inner, tracer }
    }

    /// The server span of a request: built apart from [`Traced::spanned`], so that its future keeps the span alone and
    /// none of the parts borrowed for it.
    fn started(&self, path: &str, head: &Head) -> Box<dyn Span> {
        let client = self
            .tracer
            .trusted_caller()
            .then(|| forwarded_client(head))
            .flatten();
        // none of these is checked before this point, and the span queue is bounded by count, not by bytes
        let shown_path = bound(path);
        let shown_host = bound(
            header(head, "host")
                .or(head.authority.as_deref())
                .unwrap_or(""),
        );
        let shown_method = bound(&head.method);
        let shown_agent = header(head, "user-agent").map(bound);
        let start = ServerStart {
            method: &shown_method,
            route: route_template(&head.method, path),
            path: &shown_path,
            host: &shown_host,
            peer: Some(head.peer),
            client: client.as_deref(),
            user_agent: shown_agent.as_deref(),
            http_version: version_text(head.version),
            traceparent: header(head, "traceparent"),
            tracestate: header(head, "tracestate"),
        };
        self.tracer.server(&start)
    }

    async fn spanned(&self, path: String, request: Request<'_>) -> Response {
        let mut span = self.started(&path, &request.head);
        let mut body = Counted {
            inner: request.body,
            read: 0,
        };
        let counted = Request {
            head: request.head,
            body: &mut body,
        };
        // the handlers start their child spans from this handle
        let response = self.inner.call_traced(Some(span.trace()), counted).await;
        span.finish(SpanEnd {
            status: Some(response.status),
            failed: false,
            request_body: body.read,
            response_body: u64::try_from(response.body.len()).unwrap_or(u64::MAX),
        });
        response
    }
}

impl Service for Traced {
    fn call<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Response> {
        let path = split_target(&request.head.target).0;
        let cleaned = cleaned_path(path);
        if HEALTH_PATHS.contains(&cleaned.as_ref()) || self.tracer.skips(&cleaned) {
            return self.inner.call(request);
        }
        let path = path.to_owned();
        Box::pin(self.spanned(path, request))
    }
}
