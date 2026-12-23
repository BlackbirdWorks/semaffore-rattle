//! Property tests of the segments document reader (`FuzzSegmentsDocument` in semaphore): no panic, no hang, a document
//! read twice reads the same. A crash found by a run becomes a row of `REGRESSIONS`.
//! The properties run over a fixed-seed generator.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use common::fuzz::{bounded, go_corpus, Rng, CASES};
use sr_config::SegmentsDocument;

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

fn read(text: String) -> bool {
    bounded(move || {
        let first = SegmentsDocument::from_yaml(&text);
        let second = SegmentsDocument::from_yaml(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        first.is_ok()
    })
}

fn seeds() -> Vec<String> {
    let mut out = vec![
        include_str!("fixtures/segments-dynamic.yaml").to_owned(),
        include_str!("fixtures/segments-mixed.yaml").to_owned(),
        include_str!("fixtures/segments-static.yaml").to_owned(),
        include_str!("fixtures/segments-valkey-lookup.yaml").to_owned(),
        include_str!("fixtures/invalid-segments-keys-snapshot.yaml").to_owned(),
    ];
    out.extend(go_corpus(include_str!(
        "fuzz_seeds/FuzzSegmentsDocument-empty-static-members"
    )));
    out
}

/// A document built from members: names, member lists and the kind keys in any mixture.
fn generated(rng: &mut Rng) -> String {
    const FIELDS: &[&str] = &["members", "keys", "snapshot", "lookup", "rule", "query"];
    let mut out = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n".to_owned();
    for _ in 0..rng.below(5) {
        let name = if rng.below(2) == 0 {
            format!(
                "name: {}, ",
                rng.word_of("abcdefghijklmnopqrstuvwxyz", 0, 6)
            )
        } else {
            String::new()
        };
        let members: Vec<String> = (0..rng.below(5))
            .map(|_| match rng.below(4) {
                0 => rng.word_of("abcdefghijklmnopqrstuvwxyz0123456789-", 0, 8),
                1 => "\"\"".to_owned(),
                2 => "~".to_owned(),
                _ => rng.text(6),
            })
            .collect();
        let field = rng.pick(FIELDS);
        out.push_str(&format!(
            "  - {{{name}{field}: [{}]}}\n",
            members.join(", ")
        ));
    }
    out
}

const PIECES: &[&str] = &[
    "", ":", "- ", "{", "}", "[", "]", "&a ", "*a", "<<: ", "\t", "\"", "'", "\n  ", "null", "~",
    "---\n",
];

#[test]
fn any_text_never_panics() {
    let mut rng = Rng::new(10);
    for _ in 0..CASES {
        read(rng.text(300));
    }
}

#[test]
fn a_generated_document_never_panics() {
    let mut rng = Rng::new(11);
    for _ in 0..CASES {
        read(generated(&mut rng));
    }
}

#[test]
fn a_nearly_valid_document_never_panics() {
    let mut rng = Rng::new(12);
    let seeds = seeds();
    for case in 0..CASES {
        let seed = if case % 2 == 0 {
            rng.pick(&seeds).clone()
        } else {
            generated(&mut rng)
        };
        read(rng.damaged(&seed, PIECES));
    }
}

#[test]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(accepted >= 1, "some fixtures are valid");
}
