//! A client that speaks HTTP to a TLS listener gets an answer it can read (`tlsRecordHeaderLooksLikeHTTP`).

/// What `net/http` writes to a client that speaks HTTP to a TLS listener.
pub const PLAIN_HTTP_ANSWER: &[u8] =
    b"HTTP/1.0 400 Bad Request\r\n\r\nClient sent an HTTP request to an HTTPS server.\n";

/// Whether the first five bytes of a connection start an HTTP request.
#[must_use]
pub fn looks_like_plain_http(first: &[u8]) -> bool {
    matches!(
        first.get(..5),
        Some(b"GET /" | b"HEAD " | b"POST " | b"PUT /" | b"OPTIO")
    )
}
