//! The properties of semaffore's `fuzz_parsers.rs` over a fixed-seed generator: the same input gives the same answer,
//! keys are trimmed and not empty, and nothing panics.
#![allow(clippy::arithmetic_side_effects, clippy::indexing_slicing)]

use sr_otlp::env::{self, Signal, Variables};
use sr_otlp::propagation::Propagators;
use sr_otlp::resource::{self, Detected};
use sr_otlp::sampler::SamplerChoice;

const PIECES: [&str; 32] = [
    "a",
    "B",
    "0",
    "1",
    "f",
    "=",
    ",",
    " ",
    "\t",
    "%",
    "-",
    "+",
    "d",
    "@",
    ";",
    "_",
    "é",
    "ö",
    "\u{0}",
    "\u{1f600}",
    "b3",
    "b3multi",
    "none",
    "tracecontext",
    "baggage",
    "00",
    "4bf92f3577b34da6a3ce929d0e0e4736",
    "00f067aa0ba902b7",
    "://",
    "service.name",
    "%C3",
    "?",
];

fn next(seed: &mut u64) -> usize {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    usize::try_from(*seed % 1_000_003).unwrap_or(0)
}

#[test]
fn parsers_are_total_and_hold_their_properties() {
    let mut seed = 0x9e37_79b9_7f4a_7c15;
    for round in 0..20_000 {
        let length = next(&mut seed) % 24;
        let raw: String = (0..length)
            .map(|_| PIECES[next(&mut seed) % PIECES.len()])
            .collect();
        let case = format!("round {round}: {raw:?}");

        let headers = env::parse_headers(&raw);
        assert_eq!(headers, env::parse_headers(&raw), "{case}");
        assert!(
            headers.keys().all(|k| !k.is_empty() && k == k.trim()),
            "{case}"
        );

        let attributes = resource::parse_attributes(&raw);
        assert!(
            attributes
                .iter()
                .all(|(k, _)| !k.is_empty() && k == k.trim()),
            "{case}"
        );

        let variables = Variables::read(|_| Some(raw.clone()));
        let built = resource::build(None, "1", &variables, &Detected::new("linux", "x86_64"));
        assert!(
            built.attributes().iter().any(|p| p.key() == "service.name"),
            "{case}"
        );
        let _ = env::export_headers(Signal::Traces, &variables);
        let _ = env::signal_endpoint(Some(&raw), Signal::Metrics, &variables);
        let _ = env::timeout(Signal::Traces, &variables);
        let _ = SamplerChoice::resolve(None, Some(&raw), Some(&raw));
        let _ = SamplerChoice::resolve(None, Some("traceidratio"), Some(&raw));

        let propagators = Propagators::from_spec(Some(&raw));
        assert_eq!(propagators, Propagators::from_spec(Some(&raw)), "{case}");
        let all = Propagators::from_spec(Some("tracecontext,baggage,b3,b3multi"));
        for spec in [&all, &Propagators::from_spec(Some("b3multi"))] {
            let got = spec
                .extract(|name| (name != "x-b3-flags" || round % 2 == 0).then_some(raw.as_str()));
            assert!(
                got.context()
                    .is_none_or(sr_otlp::span::SpanContext::is_valid),
                "{case}"
            );
            let _ = spec.inject(got.context(), got.baggage());
        }
        let parent = format!("00-{raw}-00f067aa0ba902b7-01");
        let _ = all.extract(|name| {
            (name == "traceparent" || name == "tracestate").then_some(parent.as_str())
        });
    }
}
