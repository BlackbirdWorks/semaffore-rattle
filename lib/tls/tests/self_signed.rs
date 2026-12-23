#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_tls::SelfSignedSpec;

#[test]
fn the_names_of_a_generated_certificate() {
    let spec = |bind: &str, hosts: &[&str], hostname: Option<&str>| {
        SelfSignedSpec::new(
            bind,
            hosts.iter().map(|h| (*h).to_owned()).collect(),
            hostname.map(str::to_owned),
        )
    };
    let fixed = ["127.0.0.1", "::1"];
    let cases: [(&str, SelfSignedSpec, &[&str], &[&str]); 5] = [
        ("nothing", spec("", &[], None), &["localhost"], &[]),
        (
            "unspecified bind",
            spec("::", &["0.0.0.0", " ", "localhost"], None),
            &["localhost"],
            &[],
        ),
        (
            "host name, bind and hosts",
            spec(
                "10.0.0.1",
                &["relay", "10.0.0.2", "relay", "127.0.0.1"],
                Some(" box "),
            ),
            &["localhost", "box", "relay"],
            &["10.0.0.1", "10.0.0.2"],
        ),
        (
            "unusable machine values are left out",
            spec("-bad", &[], Some("under_score")),
            &["localhost"],
            &[],
        ),
        (
            "a name as bind host",
            spec("relay.local", &[], Some("10.1.1.1")),
            &["localhost", "relay.local"],
            &["10.1.1.1"],
        ),
    ];
    for (name, input, dns, ips) in cases {
        let want: Vec<&str> = dns.iter().chain(&fixed).chain(ips).copied().collect();
        assert_eq!(input.names(), want, "{name}");
    }
}

#[test]
fn a_generated_certificate_is_renewed_thirty_days_before_its_end() {
    let end = 100 * 86_400;
    for (name, now, want) in [
        ("before", end - 30 * 86_400 - 1, false),
        ("at", end - 30 * 86_400, true),
        ("after the end", end + 1, true),
    ] {
        assert_eq!(sr_tls::renewal_due(end, now), want, "{name}");
    }
}
