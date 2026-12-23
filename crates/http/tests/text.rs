//! What the public types print: nothing of a request's target or headers.
#![allow(clippy::expect_used)]

use sr_core::source::BoxFuture;
use sr_http::service::{Body, BodyError, Head, Request, Version};
use sr_http1::HeaderMap;

struct Empty;

impl Body for Empty {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn a_request_prints_its_method_and_version_alone() {
    let mut headers = HeaderMap::new();
    headers.append("x-note", "hidden-value").expect("header");
    let mut body = Empty;
    let request = Request {
        head: Head {
            method: "GET".to_owned(),
            target: "/hidden-path".to_owned(),
            version: Version::Http11,
            headers,
            authority: None,
            peer: "127.0.0.1:1".parse().expect("address"),
            no_delay: true,
        },
        body: &mut body,
    };
    assert_eq!(
        format!("{request:?}"),
        "Head { method: \"GET\", version: Http11, .. }"
    );
    assert_eq!(BodyError.to_string(), "the request body could not be read");
}
