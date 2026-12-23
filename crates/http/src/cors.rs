//! CORS of the main port.
//!
//! Go: `internal/relay/api` `browserPolicy` (a constant policy, no bootstrap key) and the
//! `huma-middleware` `cors` handler it feeds: any origin, no credentials, the methods the API uses, any request header
//! (at most 64 names and 4096 bytes), `ETag` and `Retry-After` exposed, no `Access-Control-Max-Age`.
//!
//! `tower-http`'s `CorsLayer` is not used: it answers a preflight with 200 and lets a refused preflight reach the router,
//! where the Go handler answers 204 and 403 and the router never sees either.

use sr_http1::HeaderMap;

use crate::service::Response;

const METHODS: [&str; 6] = ["GET", "HEAD", "PUT", "PATCH", "POST", "DELETE"];
const ALLOW_METHODS: &str = "GET, HEAD, PUT, PATCH, POST, DELETE";
const ORIGIN: &str = "origin";
const VARY: &str = "vary";
const ALLOW_ORIGIN: &str = "access-control-allow-origin";
const MAX_REQUEST_HEADERS: usize = 64;
const MAX_REQUEST_HEADERS_LEN: usize = 4096;
const REQUEST_METHOD: &str = "access-control-request-method";
const REQUEST_HEADERS: &str = "access-control-request-headers";

/// What the CORS policy makes of a request.
pub enum Request {
    /// No usable `Origin`: nothing is granted.
    None,
    /// A request with one `Origin`: the answer carries the grant.
    Simple,
    /// A preflight: answered here, the router never sees it.
    Preflight(Preflight),
}

/// A preflight request and whether the policy allows it.
pub struct Preflight {
    allowed: bool,
    reflected: Option<Vec<u8>>,
}

/// Classify a request; costs one header lookup when it has no `Origin`.
#[must_use]
pub fn of(headers: &HeaderMap, method: &str) -> Request {
    let mut lines = headers.get_all(ORIGIN);
    // an empty first `Origin` counts as no `Origin`
    if lines.next().is_none_or(<[u8]>::is_empty) {
        return Request::None;
    }
    let single = lines.next().is_none();
    let asked = headers
        .get(REQUEST_METHOD)
        .filter(|v| method == "OPTIONS" && !v.is_empty());
    let Some(asked) = asked else {
        return if single {
            Request::Simple
        } else {
            Request::None
        };
    };
    let lines = headers.get_all(REQUEST_HEADERS).count();
    let list = headers.get(REQUEST_HEADERS).map(visible);
    let allowed = single
        && lines <= 1
        && METHODS.iter().any(|m| m.as_bytes() == asked)
        && !matches!(list, Some(None))
        && headers_ok(list.flatten().unwrap_or(""));
    let reflected = headers
        .get(REQUEST_HEADERS)
        .filter(|v| !v.is_empty())
        .map(<[u8]>::to_vec);
    Request::Preflight(Preflight { allowed, reflected })
}

/// The text of a value that holds visible ASCII, spaces and tabs only.
fn visible(value: &[u8]) -> Option<&str> {
    value
        .iter()
        .all(|&b| b == b'\t' || (b' '..0x7F).contains(&b))
        .then(|| std::str::from_utf8(value).ok())
        .flatten()
}

/// The list of names of `Access-Control-Request-Headers`: tokens only, bounded.
fn headers_ok(list: &str) -> bool {
    if list.len() > MAX_REQUEST_HEADERS_LEN {
        return false;
    }
    let mut count = 0_usize;
    for name in list.split(',') {
        count = count.saturating_add(1);
        if count > MAX_REQUEST_HEADERS {
            return false;
        }
        let name = name.trim_matches([' ', '\t']);
        if !name.is_empty() && !name.bytes().all(is_tchar) {
            return false;
        }
    }
    true
}

const fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

impl Preflight {
    /// The answer: 204 with the grant, or 403 for a refused preflight.
    #[must_use]
    pub fn respond(&self) -> Response {
        let mut response = Response {
            status: if self.allowed { 204 } else { 403 },
            ..Response::default()
        };
        if !self.allowed {
            return response;
        }
        let headers = &mut response.headers;
        push(headers, ALLOW_ORIGIN, b"*");
        push(
            headers,
            "access-control-allow-methods",
            ALLOW_METHODS.as_bytes(),
        );
        if let Some(reflected) = &self.reflected {
            push(headers, "access-control-allow-headers", reflected);
        }
        response
    }
}

/// The values are constants or bytes that came in a header, so none is refused.
fn push(headers: &mut HeaderMap, name: &str, value: &[u8]) {
    let _ = headers.append(name, value);
}

/// The grant of an answer to a request with an `Origin`; `Vary` is the layer's, on every answer of the policy.
pub fn grant(headers: &mut HeaderMap) {
    push(headers, ALLOW_ORIGIN, b"*");
    push(
        headers,
        "access-control-expose-headers",
        b"ETag, Retry-After",
    );
}

/// The two `Vary` lines a preflight answer adds to the `Origin` one, granted or not.
pub fn vary_preflight(headers: &mut HeaderMap) {
    push(headers, VARY, b"Access-Control-Request-Method");
    push(headers, VARY, b"Access-Control-Request-Headers");
}
