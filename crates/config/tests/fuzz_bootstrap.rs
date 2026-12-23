//! Property tests of the bootstrap YAML reader (`FuzzParseConfig` in semaphore reads the flag file; the bootstrap file
//! has the same exposure: text from outside): no panic, no hang, and a document that was read is read the same twice.
//! A crash found by a run becomes a row of `REGRESSIONS`.
//! The properties run over a fixed-seed generator.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use common::fuzz::{bounded, go_corpus, Rng, CASES};
use common::Json;
use sr_config::Bootstrap;

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

/// Read `text`; true when it was accepted. A document read twice gives the same answer.
fn read(text: String) -> bool {
    bounded(move || {
        let first = Bootstrap::from_yaml(&text);
        let second = Bootstrap::from_yaml(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        if let (Err(a), Err(b)) = (&first, &second) {
            assert_eq!(a.to_string(), b.to_string());
        }
        first.is_ok()
    })
}

/// The documents of the golden rows and the complete fixtures: valid or nearly valid bootstrap files.
fn seeds() -> Vec<String> {
    let mut out = vec![include_str!("fixtures/bootstrap-s3-valkey.yaml").to_owned()];
    out.push(include_str!("fixtures/bootstrap-full-ignored.yaml").to_owned());
    let rows = include_str!("golden/bootstrap_rows.jsonl");
    for line in rows.lines() {
        let Some(row) = common::parse(line) else {
            continue;
        };
        if let Some(doc) = row.at("doc").as_str() {
            out.push(doc.to_owned());
        }
    }
    out
}

const PIECES: &[&str] = &[
    "",
    ":",
    "- ",
    "{",
    "}",
    "[",
    "]",
    "&a ",
    "*a",
    "<<: ",
    "!!str ",
    "\t",
    "\"",
    "'",
    "|\n",
    "\n  ",
    "version: 2\n",
    "null",
    "~",
    "1e999",
    "0x1F",
    "%",
    "\u{feff}",
    "\\u0000",
    "---\n",
    "...\n",
];

#[test]
fn any_text_never_panics() {
    let mut rng = Rng::new(1);
    for _ in 0..CASES {
        read(rng.text(300));
    }
}

#[test]
fn any_bytes_that_are_text_never_panic() {
    let mut rng = Rng::new(2);
    for _ in 0..CASES {
        if let Some(text) = rng.bytes_as_text(300) {
            read(text);
        }
    }
}

#[test]
fn a_nearly_valid_document_never_panics() {
    let mut rng = Rng::new(3);
    let seeds = seeds();
    for _ in 0..CASES {
        let seed = rng.pick(&seeds).clone();
        read(rng.damaged(&seed, PIECES));
    }
}

#[test]
// depths up to 1500: the scanner of the YAML parser is quadratic in unclosed flow nesting
fn a_nesting_of_any_depth_is_bounded() {
    let mut rng = Rng::new(4);
    for _ in 0..CASES {
        let depth = rng.below(1500);
        let open = rng.pick(&["[", "{a: ", "- ", "? "]);
        read(format!("version: 2\nserver: {}", open.repeat(depth)));
    }
}

#[test]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    texts.extend(go_corpus(include_str!(
        "fuzz_seeds/FuzzParseConfig-159b86cba7016a58"
    )));
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(
        accepted >= 2,
        "the complete fixtures are valid: {accepted} accepted"
    );
}
