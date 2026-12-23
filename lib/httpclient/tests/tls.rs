#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::Arc;

use sr_httpclient::{Cause, Config, HttpRequest, Method};
use sr_tls::TlsError;
use support::{always, answer, certs, client_tls, Harness, Reply};

#[test]
fn https_carries_large_bodies_both_ways_and_is_pooled() {
    let harness = Harness::new();
    let made = certs("localhost\n127.0.0.1");
    let big = "x".repeat(300_000);
    let server = harness.tls_server(&made, always(answer(&big)));
    let client = harness.tls_client(Some(client_tls(&made.ca)), Config::default());
    for name in ["first", "second"] {
        let mut request = HttpRequest::new(Method::Post, server.tls_url("/"), 1 << 20);
        request.body.0 = big.clone().into_bytes();
        let response = harness.send(&client, request).expect(name);
        assert!(response.body == big.as_bytes(), "{name}");
        assert!(
            server.seen().pop().expect(name).body == big.as_bytes(),
            "{name}"
        );
    }
    assert_eq!((server.accepted(), client.idle_connections()), (1, 1));
    harness.finish(client, vec![server]);
}

#[test]
fn a_body_that_ends_with_the_connection_needs_close_notify() {
    let harness = Harness::new();
    let made = certs("127.0.0.1");
    let wire = b"HTTP/1.1 200 OK\r\n\r\nall of it".to_vec();
    let server = harness.tls_server(
        &made,
        Arc::new(move |_, _| Reply::SendThenClose(wire.clone())),
    );
    let client = harness.tls_client(Some(client_tls(&made.ca)), Config::default());
    let response = harness.get(&client, server.tls_url("/")).expect("answer");
    assert_eq!(response.body, b"all of it");
    harness.finish(client, vec![server]);
}

#[test]
fn a_certificate_that_does_not_prove_the_server_is_refused() {
    let good = certs("127.0.0.1");
    let other_name = certs("elsewhere.example");
    let other_ca = certs("127.0.0.1");
    for (name, served, trusted) in [
        ("wrong authority", &good, &other_ca),
        ("wrong name", &other_name, &other_name),
    ] {
        let harness = Harness::new();
        let server = harness.tls_server(served, always(answer("")));
        let client = harness.tls_client(Some(client_tls(&trusted.ca)), Config::default());
        let error = harness.get(&client, server.tls_url("/")).expect_err(name);
        let fits = match error.cause() {
            Cause::Tls(TlsError::UnknownIssuer(_) | TlsError::BadPeerCertificate(_)) => {
                name == "wrong authority"
            }
            Cause::Tls(TlsError::WrongName(_)) => name == "wrong name",
            _ => false,
        };
        assert!(fits, "{name}: {error:?}");
        assert_eq!(client.open_connections(), 0, "{name}");
        assert_eq!(server.requests(), 0, "{name}");
        harness.finish(client, vec![server]);
    }
}
