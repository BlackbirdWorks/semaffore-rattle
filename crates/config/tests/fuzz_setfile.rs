//! Property tests of the flag set file readers (`SetFile::from_yaml`, `FuzzDecodeSetFile` in semaphore, and
//! `FlagSetDocument::from_yaml`): no panic, no hang, and a file is read to what it says or refused. A crash found by a
//! run becomes a row of `REGRESSIONS`.
//! The properties run over a fixed-seed generator.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use std::collections::BTreeSet;

use common::fuzz::{bounded, Rng, CASES};
use sr_config::{ApiKey, ConfigError, Entry, FlagSetDocument, SetFile};

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

const SEEDS: &[&str] = &[
    include_str!("fixtures/setfile-s3-valkey.yaml"),
    include_str!("fixtures/flagset-document.yaml"),
    // rows of `FuzzDecodeSetFile`
    "flags:\n  - {key: ../../etc/passwd}\n  - {key: /abs.yaml}\n  - {key: \"a\\u0000b.yaml\"}\n",
    "name: a\n---\nname: b\n",
    "a: &a [*a, *a]\nflags: *a\n",
    "flags: &f [{key: x.yaml}]\nsegments: *f\n",
    "\u{feff}name: shop\n",
    "{<<,000,{}}",
    "name: n\nflags: [{<<,000,{}}]\n",
    "",
];

/// Read `text` with both readers, twice each.
fn read(text: String) {
    bounded(move || {
        let file = SetFile::from_yaml(&text).ok();
        assert_eq!(
            file,
            SetFile::from_yaml(&text).ok(),
            "unstable for {text:?}"
        );
        let document = FlagSetDocument::from_yaml(&text).ok();
        assert_eq!(
            document,
            FlagSetDocument::from_yaml(&text).ok(),
            "unstable for {text:?}"
        );
    });
}

const PIECES: &[&str] = &[
    "", ":", "- ", "{", "}", "[", "]", "&a ", "*a", "<<: ", "!!str ", "\t", "\"", "'", "\n  ",
    "null", "~", "---\n", "? ",
];

/// An optional text of an entry or a name, never one that YAML reads as anything but a string.
fn word(rng: &mut Rng) -> Option<String> {
    (rng.below(2) == 0).then(|| {
        format!(
            "w-{}",
            rng.word_of("abcdefghijklmnopqrstuvwxyz0123456789/.", 0, 8)
        )
    })
}

fn entry(rng: &mut Rng) -> Entry {
    Entry {
        connection: word(rng),
        key: word(rng),
        prefix: word(rng),
    }
}

fn set_file(rng: &mut Rng) -> SetFile {
    SetFile {
        name: word(rng),
        api_keys: (0..rng.below(3))
            .map(|_| {
                ApiKey::from(format!(
                    "w-{}",
                    rng.word_of("abcdefghijklmnopqrstuvwxyz", 1, 8)
                ))
            })
            .collect(),
        flags: (0..rng.below(4)).map(|_| entry(rng)).collect(),
        segments: (0..rng.below(4)).map(|_| entry(rng)).collect(),
    }
}

fn entries(list: &[Entry]) -> String {
    let rows: Vec<String> = list
        .iter()
        .map(|entry| {
            let members: Vec<String> = [
                ("connection", &entry.connection),
                ("key", &entry.key),
                ("prefix", &entry.prefix),
            ]
            .into_iter()
            .filter_map(|(name, value)| value.as_ref().map(|v| format!("{name}: \"{v}\"")))
            .collect();
            format!("{{{}}}", members.join(", "))
        })
        .collect();
    format!("[{}]", rows.join(", "))
}

fn written(file: &SetFile) -> String {
    let keys: Vec<&str> = file.api_keys.iter().map(ApiKey::expose).collect();
    let name = file
        .name
        .as_ref()
        .map_or(String::new(), |name| format!("name: \"{name}\"\n"));
    format!(
        "{name}apiKeys: [{}]\nflags: {}\nsegments: {}\n",
        keys.join(", "),
        entries(&file.flags),
        entries(&file.segments)
    )
}

#[test]
fn any_text_never_panics() {
    let mut rng = Rng::new(13);
    for _ in 0..CASES {
        read(rng.text(300));
    }
}

#[test]
fn a_nearly_valid_file_never_panics() {
    let mut rng = Rng::new(14);
    for _ in 0..CASES {
        let seed = rng.pick(SEEDS);
        read(rng.damaged(seed, PIECES));
    }
}

#[test]
// the same depths as the flag file: the YAML scanner is quadratic in unclosed flow nesting
fn a_nesting_of_any_depth_is_bounded() {
    let mut rng = Rng::new(15);
    for _ in 0..CASES {
        let depth = rng.below(1500);
        let open = rng.pick(&["[", "{a: ", "- ", "? "]);
        read(format!("flags: {}", open.repeat(depth)));
    }
}

#[test]
fn a_set_file_reads_to_what_it_says() {
    let mut rng = Rng::new(16);
    for _ in 0..CASES {
        let file = set_file(&mut rng);
        let text = written(&file);
        assert_eq!(SetFile::from_yaml(&text).ok(), Some(file), "{text:?}");
    }
}

#[test]
fn a_set_file_with_an_unknown_key_is_refused() {
    let mut rng = Rng::new(17);
    for _ in 0..CASES {
        let extra = format!("x-{}", rng.word_of("abcdefghijklmnopqrstuvwxyz", 0, 6));
        let text = format!("{}{extra}: 1\n", written(&set_file(&mut rng)));
        let read = SetFile::from_yaml(&text);
        assert!(
            matches!(read, Err(ConfigError::Yaml(_))),
            "{text:?}: {read:?}"
        );
    }
}

#[test]
fn a_document_is_read_only_with_its_header_and_unique_names() {
    let mut rng = Rng::new(18);
    for _ in 0..CASES {
        let version = *rng.pick(&["semaphore/v1", "semaphore/v2"]);
        let kind = *rng.pick(&["FlagSet", "Segments"]);
        let names: Vec<String> = (0..rng.below(4))
            .map(|_| format!("n-{}", rng.word_of("ab", 1, 2)))
            .collect();
        let sets: Vec<String> = names
            .iter()
            .map(|name| format!("{{name: {name}}}"))
            .collect();
        let text = format!(
            "apiVersion: {version}\nkind: {kind}\nflagSets: [{}]\n",
            sets.join(", ")
        );
        let unique = names.iter().collect::<BTreeSet<_>>().len() == names.len();
        let read = FlagSetDocument::from_yaml(&text)
            .map(|doc| {
                doc.flag_sets
                    .into_iter()
                    .map(|set| set.name)
                    .collect::<Vec<_>>()
            })
            .map_err(|error| match error {
                ConfigError::Invalid { path, .. } => path,
                other @ (ConfigError::Yaml(_)
                | ConfigError::Read(_)
                | ConfigError::NotSupported { .. }
                | ConfigError::Many(_)) => format!("{other:?}"),
            });
        let want = match (version, kind, unique) {
            ("semaphore/v1", "FlagSet", true) => Ok(names),
            ("semaphore/v1", "FlagSet", false) => Err("flagSets".to_owned()),
            ("semaphore/v1", _, _) => Err("kind".to_owned()),
            _ => Err("apiVersion".to_owned()),
        };
        assert_eq!(read, want, "{text:?}");
    }
}

#[test]
fn the_seeds_and_the_regressions_never_panic() {
    for text in SEEDS.iter().chain(REGRESSIONS.iter().map(|(_, text)| text)) {
        read((*text).to_owned());
    }
}
