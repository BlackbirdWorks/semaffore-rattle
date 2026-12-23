//! The depth limits of `yaml.v3` hold for every reader, and a long run of openers is left early: no reader may take the
//! quadratic time of a parser that scans all of it first.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use sr_config::{Bootstrap, ConfigError, FlagSetDocument, Flags, SegmentsDocument, SetFile};

const TOO_DEEP: &str = "too deep";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Flags,
    Segments,
    FlagSets,
    SetFile,
    Bootstrap,
}

const READERS: [Reader; 5] = [
    Reader::Flags,
    Reader::Segments,
    Reader::FlagSets,
    Reader::SetFile,
    Reader::Bootstrap,
];

impl Reader {
    fn read(self, text: &str) -> Result<(), ConfigError> {
        match self {
            Self::Flags => Flags::from_yaml(text).map(drop),
            Self::Segments => SegmentsDocument::from_yaml(text).map(drop),
            Self::FlagSets => FlagSetDocument::from_yaml(text).map(drop),
            Self::SetFile => SetFile::from_yaml(text).map(drop),
            Self::Bootstrap => Bootstrap::from_yaml(text).map(drop),
        }
    }

    /// A document of this reader with `value` under a key it does not know.
    fn with_unknown(self, value: &str) -> String {
        match self {
            Self::Flags => format!(
                "f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  zz: {value}\n"
            ),
            Self::FlagSets => format!("flagSets: []\nzz: {value}\n"),
            Self::Segments => format!("apiVersion: semaphore/v1\nkind: Segments\nzz: {value}\n"),
            Self::SetFile | Self::Bootstrap => format!("zz: {value}\n"),
        }
    }

    /// Whether the reader ignores an unknown key; the others refuse the file for the key itself.
    const fn is_lenient(self) -> bool {
        matches!(self, Self::Flags | Self::Segments | Self::FlagSets)
    }
}

/// `Segments` and `Flags` word the refusal as semaphore does for their files, the others name the reason.
fn refused_for_depth(reader: Reader, error: &ConfigError) -> bool {
    match reader {
        Reader::Segments => matches!(error, ConfigError::Read(_)),
        Reader::Flags | Reader::FlagSets | Reader::SetFile | Reader::Bootstrap => {
            error.to_string().contains(TOO_DEEP)
        }
    }
}

#[test]
fn flow_nesting_is_bounded_at_ten_thousand_levels() {
    struct Case {
        levels: usize,
        within: bool,
    }
    let cases = [
        Case {
            levels: 300,
            within: true,
        },
        Case {
            levels: 9_999,
            within: true,
        },
        Case {
            levels: 10_001,
            within: false,
        },
    ];
    for case in cases {
        let value = format!("{}{}", "[".repeat(case.levels), "]".repeat(case.levels));
        for reader in READERS {
            let name = format!("{reader:?} at {} levels", case.levels);
            let read = reader.read(&reader.with_unknown(&value));
            if !case.within {
                let error = read.expect_err(&name);
                assert!(refused_for_depth(reader, &error), "{name}: {error}");
            } else if reader.is_lenient() {
                assert!(read.is_ok(), "{name}: {read:?}");
            } else {
                let error = read.expect_err(&name);
                assert!(!error.to_string().contains(TOO_DEEP), "{name}: {error}");
            }
        }
    }
}

#[test]
fn a_long_run_of_openers_is_refused_early() {
    struct Case {
        name: &'static str,
        before: &'static str,
        opener: &'static str,
    }
    let cases = [
        Case {
            name: "brackets",
            before: "f: ",
            opener: "[",
        },
        Case {
            name: "braces",
            before: "f: ",
            opener: "{a: ",
        },
        Case {
            name: "after an explicit key",
            before: "? a\n: b\nf: ",
            opener: "[",
        },
    ];
    for case in cases {
        let text = format!("{}{}", case.before, case.opener.repeat(160_000));
        for reader in READERS {
            let name = format!("{}, {reader:?}", case.name);
            // the openers never close: a reader that went through all of them would refuse the end of the text, so
            // the depth as the reason shows that it left early
            let error = reader.read(&text).expect_err(&name);
            assert!(refused_for_depth(reader, &error), "{name}: {error}");
        }
    }
}

/// With the fixed `simple_keys` scanner in `libyaml-rs`, inputs that are both deep and large are read without any work
/// cap, matching `yaml.v3`. The time it takes depends on the machine and is not asserted.
#[test]
fn a_text_both_deep_and_large_is_judged_as_yaml_v3_judges_it() {
    struct Case {
        name: &'static str,
        in_flag_file: bool,
        want_ok: bool,
    }
    let cases = [
        Case {
            name: "root list, 1,100,000 items at 9,999 levels",
            in_flag_file: false,
            want_ok: false,
        },
        Case {
            name: "flag file, 1,100,000 items at 9,999 levels under an unknown key",
            in_flag_file: true,
            want_ok: true,
        },
    ];
    let payload = format!(
        "{}{}{}",
        "[".repeat(9_999),
        "0,".repeat(1_100_000),
        "]".repeat(9_999)
    );
    for Case {
        name,
        in_flag_file,
        want_ok,
    } in cases
    {
        let text = if in_flag_file {
            Reader::Flags.with_unknown(&payload)
        } else {
            payload.clone()
        };
        let read = Flags::from_yaml(&text);
        if want_ok {
            assert!(read.is_ok(), "{name}: {read:?}");
        } else {
            let error = read.expect_err(name);
            assert!(!error.to_string().contains(TOO_DEEP), "{name}: {error}");
        }
    }
}

/// An implicit `key: value` pair inside a flow sequence pushes neither a flow level nor a block indent in `yaml.v3`,
/// so 9,999 nested pairs inside a flag file are accepted while 10,001 are refused for flow depth.
#[test]
fn implicit_pairs_in_flow_sequences_do_not_count_as_block_levels() {
    struct Case {
        name: &'static str,
        levels: usize,
        want_ok: bool,
    }
    let cases = [
        Case {
            name: "9,999 nested flow pairs",
            levels: 9_999,
            want_ok: true,
        },
        Case {
            name: "10,001 nested flow pairs",
            levels: 10_001,
            want_ok: false,
        },
    ];
    for Case {
        name,
        levels,
        want_ok,
    } in cases
    {
        let payload = format!("{}0{}", "[k: ".repeat(levels), "]".repeat(levels));
        let text = Reader::Flags.with_unknown(&payload);
        let read = Flags::from_yaml(&text);
        if want_ok {
            assert!(read.is_ok(), "{name}: {read:?}");
        } else {
            let error = read.expect_err(name);
            assert!(error.to_string().contains(TOO_DEEP), "{name}: {error}");
        }
    }
}

/// The readers here are not those of the original, and they recurse: a stack overflow kills the process silently, so
/// every free value is nested far past the cap on a stack as small as that of a worker thread.
#[test]
fn closed_nesting_of_every_free_value_is_bounded_on_a_small_stack() {
    let bootstrap = "version: 2\nconnections:\n  f: {type: file, path: x}\nflags:\n  sources: [{connection: f, key: a.yaml}]\n";
    for depth in [150_usize, 199, 200, 201, 2_000, 9_000] {
        for (open, leaf, close) in [("[", "1", "]"), ("{a: ", "1", "}")] {
            let deep = format!("{}{leaf}{}", open.repeat(depth), close.repeat(depth));
            let texts = [
                format!("{bootstrap}evaluation: {{contextEnrichment: {{a: {deep}}}}}\n"),
                format!("{bootstrap}notifiers: {deep}\n"),
                format!("{bootstrap}exporters: {{e: {{kind: {deep}}}}}\n"),
                format!("version: 2\nconnections:\n  f: {{type: valkey, client: {{a: {deep}}}}}\n"),
                format!("f: {{variations: {{a: {deep}}}, defaultRule: {{variation: a}}}}\n"),
                format!("f: {{metadata: {{a: {deep}}}, defaultRule: {{variation: a}}}}\n"),
                format!("name: {deep}\n"),
                format!("apiVersion: semaphore/v1\nkind: FlagSet\nextra: {deep}\nflagSets: []\n"),
                format!("apiVersion: semaphore/v1\nkind: Segments\nsegments: {deep}\n"),
            ];
            common::fuzz::bounded(move || {
                for text in &texts {
                    let _ = sr_config::Bootstrap::from_yaml(text);
                    let _ = sr_config::Flags::from_yaml(text);
                    let _ = sr_config::SetFile::from_yaml(text);
                    let _ = sr_config::FlagSetDocument::from_yaml(text);
                    let _ = sr_config::SegmentsDocument::from_yaml(text);
                }
            });
        }
    }
}
