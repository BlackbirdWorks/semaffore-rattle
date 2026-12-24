//! The wiring of the `tls` block and the protocol `h2` of a listener: which listeners get a certificate, and what a
//! certificate that cannot be loaded says at the start.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;

use common::{free_port, leaving_no_descriptor, run, wiring, Relay, TempDir, BOUND};
use semaffore::wire::{from_bootstrap, WireError};
use sr_config::Bootstrap;
use sr_crypto::base64::Encoding;
use sr_http::tls::{Identity, TlsError};
use sr_tls::{ClientSettings, ClientTls, Rustls, TlsBackend, TlsSession, Version};

fn bootstrap(api: &str, ops: &str) -> Bootstrap {
    let api_port = free_port();
    let ops_port = free_port();
    let ops_listener = if ops.is_empty() {
        String::new()
    } else {
        format!("    - {{name: o, role: ops, address: \"127.0.0.2:{ops_port}\", {ops}}}\n")
    };
    Bootstrap::from_yaml(&format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: .}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nserver:\n  listeners:\n    - {{name: a, address: \"127.0.0.1:{api_port}\", {api}}}\n{ops_listener}"
    ))
    .unwrap()
}

#[test]
fn only_a_listener_with_tls_or_h2_gets_a_certificate() {
    struct Case {
        name: &'static str,
        api: &'static str,
        ops: &'static str,
        want: (bool, bool),
        http2: bool,
    }
    let cases = [
        Case {
            name: "cleartext",
            api: "protocols: [http1]",
            ops: "",
            want: (false, false),
            http2: false,
        },
        Case {
            name: "h2 alone: generated certificate",
            api: "protocols: [http1, h2]",
            ops: "",
            want: (true, false),
            http2: true,
        },
        Case {
            name: "empty tls block",
            api: "tls: {}",
            ops: "",
            want: (true, false),
            http2: false,
        },
        Case {
            name: "ops with tls, api without",
            api: "",
            ops: "tls: {selfSigned: {hosts: [localhost]}}",
            want: (false, true),
            http2: false,
        },
    ];
    run(|handle| async move {
        for case in cases {
            let file = bootstrap(case.api, case.ops);
            let parts = from_bootstrap(&wiring(&handle), &file, &|_| None, None)
                .await
                .unwrap_or_else(|e| panic!("{}: {e}", case.name));
            assert_eq!(
                (parts.main_tls.is_some(), parts.ops_tls.is_some()),
                case.want,
                "{}",
                case.name
            );
            assert_eq!(
                parts.main_tls.as_ref().is_some_and(Identity::http2),
                case.http2,
                "{}",
                case.name
            );
            assert_eq!(
                parts.settings.certificates.snapshot().len(),
                usize::from(case.want.0) + usize::from(case.want.1),
                "{}",
                case.name
            );
        }
    });
}

#[test]
fn a_certificate_that_cannot_be_loaded_ends_the_start_with_its_class() {
    run(|handle| async move {
        let bad = bootstrap(
            "tls: {certFile: /nonexistent/tls.crt, keyFile: /nonexistent/tls.key}",
            "",
        );
        let error = from_bootstrap(&wiring(&handle), &bad, &|_| None, None)
            .await
            .err();
        assert!(
            matches!(
                error,
                Some(WireError::Tls(TlsError::Read {
                    what: "certificate",
                    ..
                }))
            ),
            "{:?}",
            error.map(|e| e.to_string())
        );
        let unset = bootstrap(
            "tls: {cert: {fromEnv: SEMAFFORE_TEST_UNSET_CERT}, key: {fromEnvB64: SEMAFFORE_TEST_UNSET_KEY}}",
            "",
        );
        let text = from_bootstrap(&wiring(&handle), &unset, &|_| None, None)
            .await
            .err()
            .map(|e| e.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "server.listeners[0].tls: cert: environment variable SEMAFFORE_TEST_UNSET_CERT is not set"
            )
        );
    });
}

/// A certificate for `localhost`, its key and the authority that signed it, made for this run.
struct Pair {
    ca: Vec<u8>,
    cert: String,
    key: String,
}

fn pem(fill: impl Fn(&mut [u8]) -> usize) -> String {
    let mut out = vec![0; 8192];
    let length = fill(&mut out);
    out.truncate(length);
    String::from_utf8(out).unwrap()
}

fn pair() -> Pair {
    // 2096
    let made = sr_tls_ffi::test_certs_new("localhost", 0, 4_000_000_000);
    Pair {
        ca: pem(|out| sr_tls_ffi::test_certs_ca_pem(&made, out)).into_bytes(),
        cert: pem(|out| sr_tls_ffi::test_certs_cert_pem(&made, out)),
        key: pem(|out| sr_tls_ffi::test_certs_key_pem(&made, out)),
    }
}

/// Base64 in lines of 76 characters, as `base64` writes it without `-w0`.
fn wrapped(text: &str) -> String {
    let mut out = String::new();
    for (index, c) in Encoding::Standard
        .encode(text.as_bytes())
        .chars()
        .enumerate()
    {
        if index > 0 && index % 76 == 0 {
            out.push('\n');
        }
        out.push(c);
    }
    out.push('\n');
    out
}

/// A TLS handshake with the listener on `port` by a client that trusts `ca` alone.
fn handshake(port: u16, ca: &[u8]) -> std::io::Result<()> {
    let mut socket = TcpStream::connect(("127.0.0.1", port))?;
    socket.set_read_timeout(Some(BOUND))?;
    let client = Rustls
        .client(&ClientSettings::new(false, ca, &[], Version::Tls13))
        .map_err(std::io::Error::other)?;
    let mut session = client.session("localhost").map_err(std::io::Error::other)?;
    let mut room = vec![0; 16 * 1024];
    loop {
        while session.wants_write() {
            let length = session.write_tls(&mut room);
            socket.write_all(&room[..length])?;
        }
        if !session.is_handshaking() {
            return Ok(());
        }
        let length = socket.read(&mut room)?;
        if length == 0 {
            session.transport_eof();
        }
        let mut rest = &room[..length];
        while !rest.is_empty() {
            let taken = session.read_tls(rest);
            rest = &rest[taken..];
            session.process().map_err(std::io::Error::other)?;
        }
        session.process().map_err(std::io::Error::other)?;
    }
}

#[test]
fn a_pair_from_the_environment_is_served() {
    let made = pair();
    let plain = "tls: {cert: {fromEnv: C}, key: {fromEnv: K}}";
    let encoded = "tls: {cert: {fromEnvB64: C}, key: {fromEnvB64: K}}";
    let url = |text: &str| Encoding::UrlSafeNoPad.encode(text.as_bytes());
    let standard = |text: &str| Encoding::Standard.encode(text.as_bytes());
    // the forms semaphore's `decodeBase64` takes
    let cases = [
        ("fromEnv", plain, made.cert.clone(), made.key.clone()),
        (
            "fromEnvB64",
            encoded,
            standard(&made.cert),
            standard(&made.key),
        ),
        (
            "fromEnvB64 in lines",
            encoded,
            wrapped(&made.cert),
            wrapped(&made.key),
        ),
        (
            "fromEnvB64, URL alphabet without padding",
            encoded,
            url(&made.cert),
            url(&made.key),
        ),
    ];
    leaving_no_descriptor(|| {
        for (name, tls, cert, key) in cases {
            let dir = TempDir::new();
            let port = free_port();
            let config = dir.path().join("bootstrap.yaml");
            std::fs::write(
                &config,
                format!(
                    "version: 2\nconnections:\n  fs: {{type: file, path: {}}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nserver:\n  listeners:\n    - {{name: a, address: \"127.0.0.1:{port}\", {tls}}}\n",
                    dir.path().display()
                ),
            )
            .unwrap();
            std::fs::write(dir.path().join("a.json"), "{}").unwrap();
            let env = [
                ("SEMAPHORE_CONFIG", config.to_str().unwrap()),
                ("C", cert.as_str()),
                ("K", key.as_str()),
            ];
            let mut relay = Relay::start(dir.path(), &[], &env);
            assert!(
                relay.has_listened(port),
                "{name}: port {port}: {}",
                relay.output()
            );
            // the handshake verifies only against the authority of the pair from the environment
            if let Err(error) = handshake(port, &made.ca) {
                panic!("{name}: {error}: {}", relay.output());
            }
        }
    });
}

#[test]
fn a_value_of_the_pair_that_cannot_be_used_ends_the_start() {
    let not_base64 = "environment variable C is not valid base64";
    let empty = "environment variable C is empty";
    let cases = [
        ("not base64", "fromEnvB64", "!!!".to_owned(), not_base64),
        ("bad padding", "fromEnvB64", "YWI=Y".to_owned(), not_base64),
        ("empty", "fromEnv", String::new(), empty),
        ("white space", "fromEnv", " \n".to_owned(), empty),
        ("empty, encoded", "fromEnvB64", String::new(), empty),
        (
            "white space, encoded",
            "fromEnvB64",
            sr_crypto::base64::Encoding::Standard.encode(b" \n"),
            empty,
        ),
    ];
    run(|handle| async move {
        for (name, form, value, want) in cases {
            for at in ["cert", "key"] {
                let tls = if at == "cert" {
                    format!("tls: {{cert: {{{form}: C}}, key: {{fromEnv: O}}}}")
                } else {
                    format!("tls: {{cert: {{fromEnv: O}}, key: {{{form}: C}}}}")
                };
                // the other half is only read, never parsed: both are resolved before the pair is loaded
                let env = HashMap::from([("C", value.clone()), ("O", "other".to_owned())]);
                let file = bootstrap(&tls, "");
                let text =
                    from_bootstrap(&wiring(&handle), &file, &move |n| env.get(n).cloned(), None)
                        .await
                        .err()
                        .map(|e| e.to_string());
                assert_eq!(
                    text,
                    Some(format!("server.listeners[0].tls: {at}: {want}")),
                    "{name} {at}"
                );
            }
        }
    });
}
