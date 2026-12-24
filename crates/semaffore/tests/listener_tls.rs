//! The wiring of the `tls` block and the protocol `h2` of a listener: which listeners get a certificate, and what a
//! certificate that cannot be loaded says at the start.

#![allow(clippy::unwrap_used, clippy::panic)]

mod common;

use std::collections::HashMap;

use common::{free_port, run, wiring};
use semaffore::wire::{from_bootstrap, WireError};
use sr_config::Bootstrap;
use sr_http::tls::{Identity, TlsError};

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
