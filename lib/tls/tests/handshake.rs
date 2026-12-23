#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use sr_tls::{
    ClientSettings, ClientTls, Protocol, Rustls, SelfSignedSpec, ServerSettings, ServerTls,
    TlsBackend, TlsError, TlsSession, Version,
};
use support::{certs, certs_valid, client, handshake, pair, server, BOTH, FUTURE, PAST};

#[test]
fn versions_and_protocols_are_negotiated() {
    use Protocol::{Http11, H2};
    use Version::{Tls12, Tls13};
    struct Case {
        name: &'static str,
        server: &'static [Protocol],
        client: &'static [Protocol],
        min: Version,
        max: Version,
        want: (Option<Protocol>, Version),
    }
    let case = |name, server, client, min, max, want| Case {
        name,
        server,
        client,
        min,
        max,
        want,
    };
    let cases = [
        case(
            "h2 preferred",
            BOTH,
            &[Http11, H2],
            Tls12,
            Tls13,
            (Some(H2), Tls13),
        ),
        case(
            "client without h2",
            BOTH,
            &[Http11],
            Tls12,
            Tls13,
            (Some(Http11), Tls13),
        ),
        case(
            "server without h2",
            &[Http11],
            BOTH,
            Tls12,
            Tls13,
            (Some(Http11), Tls13),
        ),
        case("client offers none", BOTH, &[], Tls12, Tls13, (None, Tls13)),
        case("server offers none", &[], BOTH, Tls12, Tls13, (None, Tls13)),
        case("tls 1.2", BOTH, BOTH, Tls12, Tls12, (Some(H2), Tls12)),
        case(
            "tls 1.3 lowest",
            BOTH,
            BOTH,
            Tls13,
            Tls13,
            (Some(H2), Tls13),
        ),
    ];
    let made = certs();
    for case in cases {
        let mut there = server(&made, case.server, case.min)
            .session()
            .expect(case.name);
        let mut here = client(&made.ca, case.client, case.max)
            .session("localhost")
            .expect(case.name);
        assert_eq!(here.protocol_version(), None, "{}", case.name);
        handshake(&mut here, &mut there).expect(case.name);
        for session in [&here, &there] {
            let got = (session.alpn(), session.protocol_version().expect(case.name));
            assert_eq!(got, case.want, "{}", case.name);
        }
    }
}

#[test]
fn a_client_below_the_minimum_version_is_refused() {
    let made = certs();
    let mut there = server(&made, BOTH, Version::Tls13)
        .session()
        .expect("server");
    let mut here = client(&made.ca, BOTH, Version::Tls12)
        .session("localhost")
        .expect("client");
    let (by_client, error) = handshake(&mut here, &mut there).expect_err("refused");
    assert!(
        !by_client && matches!(error, TlsError::Protocol(_)),
        "{error:?}"
    );
}

#[test]
fn a_certificate_the_client_cannot_accept_is_a_typed_error() {
    type Check = fn(&TlsError) -> bool;
    let good = certs();
    let other = certs();
    let expired = certs_valid("localhost", PAST, PAST + 60);
    let early = certs_valid("localhost", FUTURE, FUTURE + 60);
    struct Case<'a> {
        name: &'static str,
        presented: &'a support::Certs,
        trusted: &'a [u8],
        host: &'static str,
        check: Check,
        word: &'static str,
    }
    let case = |name, presented, trusted, host, check, word| Case {
        name,
        presented,
        trusted,
        host,
        check,
        word,
    };
    let cases = [
        case(
            "wrong ca",
            &good,
            &other.ca[..],
            "localhost",
            (|e| {
                matches!(
                    e,
                    TlsError::UnknownIssuer(_) | TlsError::BadPeerCertificate(_)
                )
            }) as Check,
            "certificate",
        ),
        case(
            "wrong name",
            &good,
            &good.ca[..],
            "other.invalid",
            |e| matches!(e, TlsError::WrongName(_)),
            "other.invalid",
        ),
        case(
            "expired",
            &expired,
            &expired.ca[..],
            "localhost",
            |e| matches!(e, TlsError::Expired(_)),
            "expired",
        ),
        case(
            "not yet valid",
            &early,
            &early.ca[..],
            "localhost",
            |e| matches!(e, TlsError::NotYetValid(_)),
            "not valid yet",
        ),
    ];
    for Case {
        name,
        presented,
        trusted,
        host,
        check,
        word,
    } in cases
    {
        let mut there = server(presented, BOTH, Version::Tls12)
            .session()
            .expect(name);
        let mut here = client(trusted, BOTH, Version::Tls13)
            .session(host)
            .expect(name);
        let (by_client, error) = handshake(&mut here, &mut there).expect_err(name);
        assert!(by_client && check(&error), "{name}: {error:?}");
        let shown = error.to_string().to_lowercase();
        assert!(shown.contains(word), "{name}: {shown}");
        assert_eq!(here.process(), Err(error), "{name}: the error stays");
        // the alert reaches the server
        let mut wire = support::Wire::default();
        let seen = wire.carry(&mut here, &mut there).expect_err(name);
        assert!(matches!(seen, TlsError::Alert(_)), "{name}: {seen:?}");
    }
}

#[test]
fn a_certificate_is_described() {
    let made = certs_valid("localhost\n127.0.0.1\n::1", PAST, FUTURE);
    let server = server(&made, BOTH, Version::Tls12);
    let info = server.certificate();
    assert_eq!((info.not_before(), info.not_after()), (PAST, FUTURE));
    assert_eq!(info.names(), ["localhost", "127.0.0.1", "::1"]);
    assert_eq!(info.fingerprint_sha256().len(), 64);
    assert!(info
        .fingerprint_sha256()
        .bytes()
        .all(|b| b.is_ascii_hexdigit()));
    assert_eq!(info.pem(), "", "only a generated certificate is shown");
}

#[test]
fn a_generated_certificate_is_pinned_and_described() {
    // the client checks against the real clock
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let now = i64::try_from(since.expect("clock").as_secs()).expect("seconds");
    let spec = SelfSignedSpec::new("0.0.0.0", vec!["relay.internal".to_owned()], None);
    let server = Rustls
        .self_signed(&spec, now, &ServerSettings::new(BOTH, Version::Tls12))
        .expect("generated");
    let info = server.certificate();
    assert_eq!(
        (info.not_before(), info.not_after()),
        (now - 300, now + 365 * 86_400)
    );
    assert_eq!(
        info.names(),
        ["localhost", "relay.internal", "127.0.0.1", "::1"]
    );
    assert!(info.pem().ends_with("-----\n") && !info.pem().contains('\r'));

    // pinned by its own PEM; valid at the time of this test run
    let mut there = server.session().expect("server session");
    let mut here = client(info.pem().as_bytes(), BOTH, Version::Tls13)
        .session("relay.internal")
        .expect("client session");
    handshake(&mut here, &mut there).expect("pinned");
}

#[test]
fn a_reloaded_pair_serves_new_sessions_and_old_ones_go_on() {
    let first = certs();
    let second = certs();
    let mut current = server(&first, BOTH, Version::Tls12);
    let mut old_server = current.session().expect("old");
    let mut old_client = client(&first.ca, BOTH, Version::Tls13)
        .session("localhost")
        .expect("old client");
    handshake(&mut old_client, &mut old_server).expect("first pair");
    current = server(&second, BOTH, Version::Tls12);

    let mut new_server = current.session().expect("new");
    let mut new_client = client(&second.ca, BOTH, Version::Tls13)
        .session("localhost")
        .expect("new client");
    handshake(&mut new_client, &mut new_server).expect("second pair");

    assert_eq!(old_client.write_plain(b"still here"), 10);
    support::Wire::default()
        .carry(&mut old_client, &mut old_server)
        .expect("carry");
    let mut got = Vec::new();
    support::drain(&mut old_server, &mut got);
    assert_eq!(got, b"still here");
}

#[test]
fn a_bad_server_name_is_refused() {
    let made = certs();
    let client = client(&made.ca, BOTH, Version::Tls13);
    for name in ["", "two words", "a/b"] {
        assert!(
            matches!(client.session(name), Err(TlsError::BadServerName)),
            "{name:?}"
        );
    }
    let (_, _) = pair(&made);
}

#[test]
fn the_system_roots_can_be_read_with_or_without_a_bundle() {
    let made = certs();
    for bundle in [&[][..], &made.ca[..]] {
        let client = Rustls.client(&ClientSettings::new(true, bundle, BOTH, Version::Tls13));
        // a machine with no root store answers `NoRoots` when there is no bundle either
        assert!(matches!(client, Ok(_) | Err(TlsError::NoRoots)));
    }
}
