//! Property and regression tests for `parse_headers`, `parse_resource_attributes`, and `build_propagator`.
//! The properties of the original run here as loops over a fixed-seed generator.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::BTreeMap;

use sr_log::Logger;
use sr_otel::{
    build_propagator, build_resource, parse_headers, parse_resource_attributes, propagator_fields,
};
use support::{attr, vars};

#[test]
fn parser_regressions() {
    struct Case {
        name: &'static str,
        raw: &'static str,
        want: &'static [(&'static str, &'static str)],
    }
    struct PropCase {
        name: &'static str,
        spec: Option<&'static str>,
        want: &'static [&'static str],
    }
    let header_cases = [
        Case {
            name: "empty and malformed entries skipped",
            raw: " , =val, noequals, k = v ",
            want: &[("k", "v")],
        },
        Case {
            name: "duplicate header keys keep last value",
            raw: "x-team=first, x-team=second",
            want: &[("x-team", "second")],
        },
        Case {
            name: "multibyte utf8 value preserved",
            raw: "x-note=héllo%20wörld",
            want: &[("x-note", "héllo%20wörld")],
        },
    ];
    for case in header_cases {
        let want: BTreeMap<String, String> = case
            .want
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        assert_eq!(parse_headers(case.raw), want, "{}", case.name);
    }

    let attr_cases = [
        Case {
            name: "percent-encoded space and empty entries",
            raw: "team=core%20api, , =ignored, bare",
            want: &[("team", "core api")],
        },
        Case {
            name: "truncated and invalid percent escapes do not panic",
            raw: "a=%, b=%2, c=%ZZ, d=ok%2Fpath",
            want: &[("a", "%"), ("b", "%2"), ("c", "%ZZ"), ("d", "ok/path")],
        },
        Case {
            name: "duplicate keys preserved in order and UTF-8 accepted",
            raw: "env=dev, env=prod, label=café",
            want: &[("env", "dev"), ("env", "prod"), ("label", "café")],
        },
    ];
    for case in attr_cases {
        let want: Vec<(String, String)> = case
            .want
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        assert_eq!(parse_resource_attributes(case.raw), want, "{}", case.name);
    }

    let prop_cases = [
        PropCase {
            name: "none disables propagators",
            spec: Some("none"),
            want: &[],
        },
        PropCase {
            name: "mixed case, spaces, duplicates, and unknown ignored",
            spec: Some(" B3 , b3, unknown , TRACECONTEXT , "),
            want: &["b3", "traceparent", "tracestate"],
        },
        PropCase {
            name: "empty defaults to w3c tracecontext and baggage",
            spec: Some("   "),
            want: &["baggage", "traceparent", "tracestate"],
        },
    ];
    for case in prop_cases {
        let want: Vec<String> = case.want.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(propagator_fields(case.spec), want, "{}", case.name);
    }
}

/// xorshift64, so that every run draws the same inputs.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }

    fn text(&mut self, alphabet: &[char]) -> String {
        let length = self.below(80);
        (0..length)
            .map(|_| alphabet[usize::try_from(self.below(alphabet.len() as u64)).unwrap()])
            .collect()
    }
}

fn alphabet() -> Vec<char> {
    "abzABZ019_=, %.-:/\t\"\\;é€\u{1F600}\u{0}"
        .chars()
        .collect()
}

#[test]
fn parse_headers_and_names_hold_invariants() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for round in 0..512 {
        let raw = rng.text(&alphabet());
        let first = parse_headers(&raw);
        assert_eq!(first, parse_headers(&raw), "round {round}: {raw:?}");
        for key in first.keys() {
            assert!(!key.is_empty(), "round {round}: {raw:?}");
            assert_eq!(key.as_str(), key.trim(), "round {round}: {raw:?}");
        }
    }
}

#[test]
fn parse_resource_attributes_and_build_resource_hold_invariants() {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    for round in 0..256 {
        let raw = rng.text(&alphabet());
        let first = parse_resource_attributes(&raw);
        assert_eq!(
            first,
            parse_resource_attributes(&raw),
            "round {round}: {raw:?}"
        );
        for (key, _) in &first {
            assert!(!key.is_empty(), "round {round}: {raw:?}");
            assert_eq!(key.as_str(), key.trim(), "round {round}: {raw:?}");
        }
        let res = build_resource(None, "1.0.0", &vars(&[("OTEL_RESOURCE_ATTRIBUTES", &raw)]));
        let service = attr(&res, "service.name").unwrap_or_default();
        assert!(!service.is_empty(), "round {round}: {raw:?}");
    }
}

fn check_propagator(spec: Option<&str>) {
    let first = propagator_fields(spec);
    assert_eq!(first, propagator_fields(spec), "{spec:?}");
    let mut own: Vec<String> = build_propagator(spec, &Logger::disabled())
        .fields()
        .into_iter()
        .map(str::to_owned)
        .collect();
    own.sort();
    own.dedup();
    assert_eq!(first, own, "{spec:?}");
}

#[test]
fn build_propagator_and_fields_hold_invariants() {
    let tokens = [
        "tracecontext",
        "baggage",
        "b3",
        "b3multi",
        "none",
        "TRACECONTEXT",
        "B3",
        "unknown",
        "",
    ];
    let mut rng = Rng(0x1234_5678_9ABC_DEF1);
    check_propagator(None);
    for _ in 0..256 {
        check_propagator(Some(&rng.text(&alphabet())));
        let chosen: Vec<&str> = (0..rng.below(8))
            .map(|_| tokens[usize::try_from(rng.below(tokens.len() as u64)).unwrap()])
            .collect();
        let separator = if rng.below(2) == 0 { "," } else { " , " };
        check_propagator(Some(&chosen.join(separator)));
    }
}
