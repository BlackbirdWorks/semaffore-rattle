//! The texts of the errors.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::io::ErrorKind;

use sr_http1::{ParseError, WriteError};
use sr_httpclient::{Cause, HttpError, HttpResponse, StreamError};
use sr_tls::TlsError;

#[test]
fn every_error_says_what_happened() {
    let tls = TlsError::NoRoots;
    for (cause, want) in [
        (
            Cause::Request(WriteError::Method),
            "the request cannot be written: invalid method",
        ),
        (Cause::NoTls, "the client has no tls configuration"),
        (Cause::Dns, "the host name cannot be resolved"),
        (
            Cause::Connect(ErrorKind::ConnectionRefused),
            "cannot connect: connection refused",
        ),
        (Cause::ConnectTimeout, "the connect timeout passed"),
        (Cause::Tls(tls.clone()), "tls: no root certificate to trust"),
        (
            Cause::Io(ErrorKind::BrokenPipe),
            "the connection failed: broken pipe",
        ),
        (
            Cause::Closed,
            "the server closed the connection before the answer ended",
        ),
        (
            Cause::Protocol(ParseError::Status),
            "invalid answer: invalid status line",
        ),
        (Cause::BodyTooLarge, "the body of the answer is too large"),
        (Cause::Timeout, "the request timeout passed"),
    ] {
        let error = HttpError::after_head(cause.clone(), 503);
        assert_eq!((error.cause(), error.status()), (&cause, Some(503)));
        assert_eq!(error.to_string(), want);
    }
    for (error, want) in [
        (StreamError::Tls(tls), "tls: no root certificate to trust"),
        (
            StreamError::Io(ErrorKind::BrokenPipe),
            "the connection failed: broken pipe",
        ),
    ] {
        assert_eq!(error.to_string(), want);
    }
    let response = HttpResponse {
        status: 200,
        headers: sr_http1::HeaderMap::new(),
        body: b"verysecret".to_vec(),
    };
    assert_eq!(
        format!("{response:?}"),
        "HttpResponse { status: 200, headers: [], body_bytes: 10 }"
    );
}
