//! Property tests of the flag file reader (`Flags::from_yaml`, the entry point of a flag file; `FuzzParseConfig` in
//! semaphore): arbitrary bytes and generated YAML with anchors, aliases and merges: no panic, no hang. A crash found by
//! a run becomes a row of `REGRESSIONS`.
//! The properties run over a fixed-seed generator.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use common::fuzz::{bounded, go_corpus, Rng, CASES};
use common::Json;
use sr_config::{ConfigError, Flags};

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

fn read(text: String) -> bool {
    bounded(move || {
        let first = Flags::from_yaml(&text);
        let second = Flags::from_yaml(&text);
        assert_eq!(first.is_ok(), second.is_ok(), "unstable for {text:?}");
        first.is_ok()
    })
}

fn seeds() -> Vec<String> {
    let mut out: Vec<String> = [
        include_str!("fixtures/flags-basic.yaml"),
        include_str!("fixtures/flags-goff.yaml"),
        include_str!("fixtures/flags-numbers.yaml"),
        include_str!("fixtures/flags-quoted-strings.yaml"),
        include_str!("fixtures/flags-rollouts.yaml"),
    ]
    .map(str::to_owned)
    .into();
    for (file, key) in [
        (include_str!("fixtures/flag_file_rows.jsonl"), "yaml"),
        (include_str!("fixtures/flag_file_faults.jsonl"), "input"),
    ] {
        for line in file.lines() {
            let Some(row) = common::parse(line) else {
                continue;
            };
            if let Some(text) = row.at(key).as_str() {
                out.push(text.to_owned());
            }
        }
    }
    out.extend(go_corpus(include_str!(
        "fuzz_seeds/FuzzParseConfig-159b86cba7016a58"
    )));
    out
}

/// Flag files made of anchors, aliases and merges over small flags.
fn generated(rng: &mut Rng) -> String {
    const VALUES: &[&str] = &["1", "true", "\"x\"", "{a: 1}", "[1, 2]", "*a", "*b", "<<"];
    const ANCHORS: &[&str] = &["", "&a ", "&b ", "<<: *a\n    ", "<<: [*a, *b]\n    "];
    let mut out = String::new();
    for _ in 0..rng.below(5) {
        let name = rng.word_of("abcdefghijklmnopqrstuvwxyz", 1, 4);
        let anchor = rng.pick(ANCHORS);
        let members: Vec<String> = (0..rng.below(4))
            .map(|_| {
                let key = rng.word_of("abcdefghijklmnopqrstuvwxyz", 1, 4);
                format!("{key}: {}", rng.pick(VALUES))
            })
            .collect();
        out.push_str(&format!(
            "{name}:\n  variations: {anchor}{{{}}}\n  defaultRule: {{variation: a}}\n",
            members.join(", ")
        ));
    }
    out
}

/// A billion-laughs shape inside the variations of one flag: each level has the previous one `fan` times.
fn explosive(levels: usize, fan: usize) -> String {
    let mut lines = vec!["f:\n  variations:\n    a0: &a0 [x, x]\n".to_owned()];
    for level in 1..levels {
        let before = level.saturating_sub(1);
        let aliases = vec![format!("*a{before}"); fan].join(", ");
        lines.push(format!("    a{level}: &a{level} [{aliases}]\n"));
    }
    lines.push("  defaultRule: {variation: a0}\n".to_owned());
    lines.concat()
}

/// Small expansions are read, large ones are refused: both reach the aliases.
#[test]
fn an_alias_explosion_is_expanded_up_to_a_bound() {
    struct Case {
        levels: usize,
        fan: usize,
        accepted: bool,
    }
    let cases = [
        Case {
            levels: 2,
            fan: 2,
            accepted: true,
        },
        Case {
            levels: 4,
            fan: 5,
            accepted: true,
        },
        Case {
            levels: 10,
            fan: 5,
            accepted: false,
        },
        Case {
            levels: 11,
            fan: 5,
            accepted: false,
        },
    ];
    for Case {
        levels,
        fan,
        accepted,
    } in cases
    {
        let text = explosive(levels, fan);
        assert_eq!(read(text.clone()), accepted, "{levels} levels of {fan}");
        if !accepted {
            let refusal = Flags::from_yaml(&text);
            assert!(
                matches!(&refusal, Err(ConfigError::Invalid { reason, .. }) if reason == "the document is too deep or too large"),
                "{levels} levels of {fan}: {refusal:?}"
            );
        }
    }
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
    "!!binary ",
    "\t",
    "\"",
    "'",
    "\n  ",
    "null",
    "~",
    "---\n",
    "...\n",
    "? ",
];

#[test]
fn any_text_never_panics() {
    let mut rng = Rng::new(5);
    for _ in 0..CASES {
        read(rng.text(300));
    }
}

#[test]
fn any_bytes_that_are_text_never_panic() {
    let mut rng = Rng::new(6);
    for _ in 0..CASES {
        if let Some(text) = rng.bytes_as_text(300) {
            read(text);
        }
    }
}

#[test]
fn generated_anchors_aliases_and_merges_never_panic() {
    let mut rng = Rng::new(7);
    for _ in 0..CASES {
        read(generated(&mut rng));
    }
}

#[test]
fn an_alias_explosion_is_bounded() {
    for levels in 1..12 {
        for fan in 2..6 {
            read(explosive(levels, fan));
        }
    }
}

#[test]
fn a_nearly_valid_file_never_panics() {
    let mut rng = Rng::new(8);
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
// depths up to 1500: the scanner of the YAML parser is quadratic in unclosed flow nesting
fn a_nesting_of_any_depth_is_bounded() {
    let mut rng = Rng::new(9);
    for _ in 0..CASES {
        let depth = rng.below(1500);
        let open = rng.pick(&["[", "{a: ", "- ", "? "]);
        read(format!("f: {}", open.repeat(depth)));
    }
}

#[test]
fn the_seeds_and_the_regressions_never_panic() {
    let mut texts = seeds();
    texts.extend(REGRESSIONS.iter().map(|(_, text)| (*text).to_owned()));
    let accepted = texts.into_iter().filter(|text| read(text.clone())).count();
    assert!(
        accepted >= 5,
        "the fixtures are valid flag files: {accepted}"
    );
}
