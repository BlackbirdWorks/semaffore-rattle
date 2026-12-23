#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use sr_tls::{
    looks_like_plain_http, ClientSettings, ClientTls, Rustls, ServerSettings, ServerTls,
    TlsBackend, TlsError, TlsSession, Version, PLAIN_HTTP_ANSWER,
};
use support::{certs, client, server, BOTH};

#[test]
fn a_bad_pair_is_a_typed_error() {
    let made = certs();
    let other = certs();
    // PEM armour is put together here, so that no key header stands in the repository
    let armoured = |label: &str| {
        format!("-----BEGIN {label}-----\nAAAA\n-----END {label}-----\n").into_bytes()
    };
    let bad_key = armoured(&["PRIVATE", "KEY"].join(" "));
    let bad_cert = armoured("CERTIFICATE");
    let broken = b"-----BEGIN CERTIFICATE-----\n!!\n-----END CERTIFICATE-----\n".to_vec();
    let cases: [(&str, &[u8], &[u8], TlsError); 8] = [
        ("empty chain", b"", &made.key, TlsError::NoCertificate),
        (
            "key as chain",
            &made.key,
            &made.key,
            TlsError::NoCertificate,
        ),
        ("broken chain", &broken, &made.key, TlsError::BadCertificate),
        // the relay checks the key first, and a certificate that does not parse matches no key
        (
            "chain not x509",
            &bad_cert,
            &made.key,
            TlsError::KeyMismatch,
        ),
        ("no key", &made.cert, b"", TlsError::NoKey),
        (
            "certificate as key",
            &made.cert,
            &made.cert,
            TlsError::NoKey,
        ),
        (
            "key not a key",
            &made.cert,
            &bad_key,
            TlsError::UnsupportedKey,
        ),
        ("another key", &made.cert, &other.key, TlsError::KeyMismatch),
    ];
    for (name, cert, key, want) in cases {
        let got = Rustls
            .server(cert, key, &ServerSettings::new(BOTH, Version::Tls12))
            .map(|_| ());
        assert_eq!(got, Err(want), "{name}");
    }
}

#[test]
fn a_bad_client_bundle_is_a_typed_error() {
    let cases: [(&str, &[u8]); 2] = [
        ("no certificate", b"not pem"),
        (
            "not x509",
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        ),
    ];
    for (name, bundle) in cases {
        let got = Rustls.client(&ClientSettings::new(false, bundle, BOTH, Version::Tls13));
        assert!(matches!(got, Err(TlsError::BadCaBundle(_))), "{name}");
    }
    let none = Rustls.client(&ClientSettings::new(false, b"", BOTH, Version::Tls13));
    assert!(matches!(none, Err(TlsError::NoRoots)));
}

#[test]
fn the_error_texts_are_those_of_the_relay() {
    for (error, want) in [
        (
            TlsError::NoCertificate,
            "tls: failed to find any PEM data in certificate input",
        ),
        (
            TlsError::BadCertificate,
            "tls: failed to parse the certificate",
        ),
        (
            TlsError::NoKey,
            "tls: failed to find any PEM data in key input",
        ),
        (TlsError::BadKey, "tls: failed to parse private key"),
        (TlsError::UnsupportedKey, "tls: unknown private key type"),
        (
            TlsError::KeyMismatch,
            "tls: private key does not match public key",
        ),
    ] {
        assert_eq!(error.to_string(), want);
    }
}

#[test]
fn plain_http_is_told_apart() {
    for (name, first, want) in [
        ("get", &b"GET / HTTP/1.1"[..], true),
        ("head", b"HEAD / HTTP/1.1", true),
        ("post", b"POST /ofrep", true),
        ("put", b"PUT / HTTP/1.1", true),
        ("options", b"OPTIONS *", true),
        ("handshake record", &[22, 3, 1, 0, 200], false),
        ("too short", b"GET ", false),
        ("another word", b"HELLO", false),
    ] {
        assert_eq!(looks_like_plain_http(first), want, "{name}");
    }
    assert!(PLAIN_HTTP_ANSWER.starts_with(b"HTTP/1.0 400 Bad Request\r\n"));

    let made = certs();
    let mut session = server(&made, BOTH, Version::Tls12)
        .session()
        .expect("server");
    session.read_tls(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(matches!(session.process(), Err(TlsError::Protocol(_))));
}

/// The first flight of a client and the answer of a server to it.
fn flights(made: &support::Certs) -> (Vec<u8>, Vec<u8>) {
    let (mut client, mut server) = support::pair(made);
    let take = |session: &mut support::Session| {
        let (mut out, mut chunk) = (Vec::new(), [0_u8; 4096]);
        loop {
            match session.write_tls(&mut chunk) {
                0 => return out,
                length => out.extend_from_slice(&chunk[..length]),
            }
        }
    };
    let hello = take(&mut client);
    let mut rest = &hello[..];
    while !rest.is_empty() {
        rest = &rest[server.read_tls(rest)..];
        server.process().expect("hello");
    }
    (hello, take(&mut server))
}

#[test]
fn mutated_flights_never_panic_and_stay_bounded() {
    let made = certs();
    let there = server(&made, BOTH, Version::Tls12);
    let here = client(&made.ca, BOTH, Version::Tls13);
    let (hello, answer) = flights(&made);
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound.max(1) as u64) as usize
    };
    for round in 0..20_000 {
        let to_server = round % 2 == 0;
        let mut bytes = if to_server {
            hello.clone()
        } else {
            answer.clone()
        };
        for _ in 0..=next(8) {
            let at = next(bytes.len());
            match next(5) {
                0 => bytes.truncate(at),
                1 => bytes.insert(at, next(256) as u8),
                2 => bytes.extend_from_within(at..),
                _ => {
                    if let Some(byte) = bytes.get_mut(at) {
                        *byte ^= 1 << next(8);
                    }
                }
            }
        }
        let mut session = if to_server {
            there.session().expect("server")
        } else {
            here.session("localhost").expect("client")
        };
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let taken = session.read_tls(rest);
            rest = &rest[taken..];
            if session.process().is_err() || taken == 0 {
                break;
            }
        }
        session.transport_eof();
        let result = session.process();
        assert!(
            !matches!(result, Err(TlsError::Internal(_))),
            "round {round}: {result:?}"
        );
        let (mut written, mut chunk) = (0, [0_u8; 4096]);
        loop {
            match session.write_tls(&mut chunk) {
                0 => break,
                length => written += length,
            }
            assert!(written < 256 * 1024, "round {round}");
        }
    }
}

#[test]
fn every_error_says_what_failed_and_keeps_its_detail() {
    type Make = fn(String) -> TlsError;
    let cases: [(Make, &str); 14] = [
        (TlsError::BadCaBundle, "tls: the CA bundle cannot be used"),
        (TlsError::Generate, "tls: cannot generate the certificate"),
        (TlsError::Config, "tls: cannot build the configuration"),
        (
            TlsError::UnknownIssuer,
            "tls: unknown certificate authority",
        ),
        (TlsError::Expired, "tls: certificate expired"),
        (TlsError::NotYetValid, "tls: certificate not valid yet"),
        (
            TlsError::WrongName,
            "tls: certificate not valid for the name",
        ),
        (
            TlsError::BadPeerCertificate,
            "tls: invalid peer certificate",
        ),
        (TlsError::Alert, "tls: alert from the peer"),
        (TlsError::NoCommonProtocol, "tls: no common protocol"),
        (TlsError::Protocol, "tls: protocol error"),
        (TlsError::Internal, "tls: internal error"),
        (|_| TlsError::NoRoots, "tls: no root certificate to trust"),
        (|_| TlsError::BadServerName, "tls: not a server name"),
    ];
    for (make, want) in cases {
        let bare = make(String::new());
        assert_eq!(bare.to_string(), want);
        let detailed = make("why".to_owned());
        if detailed != bare {
            assert_eq!(detailed.to_string(), format!("{want}: why"));
        }
    }
}

#[test]
fn sides_with_no_protocol_in_common_do_not_connect() {
    let made = certs();
    let mut there = server(&made, &[sr_tls::Protocol::Http11], Version::Tls12)
        .session()
        .expect("server");
    let mut here = client(&made.ca, &[sr_tls::Protocol::H2], Version::Tls13)
        .session("localhost")
        .expect("client");
    let (by_client, error) = support::handshake(&mut here, &mut there).expect_err("refused");
    assert!(
        !by_client && matches!(error, TlsError::NoCommonProtocol(_)),
        "{error:?}"
    );
    assert_eq!(there.write_plain(b"x"), 0);
    assert!(!there.wants_read());
    assert_eq!(there.read_plain(&mut [0; 8]), Err(error));
}
