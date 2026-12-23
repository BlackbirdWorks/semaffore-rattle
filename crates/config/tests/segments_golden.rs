//! The segments reader replayed over the documents the Go relay's reader judged
//! (`tools/golden/segments_reader`): the same ones accepted, with the same definitions.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use common::{object, text, Value};

use sr_config::{ConfigError, Duration, SegmentDefinition, SegmentsDocument};

fn number(value: Option<impl Into<i128>>) -> Value {
    value.map_or(Value::Null, |n| {
        common::parse(&n.into().to_string()).expect("a number")
    })
}

fn definition(seg: &SegmentDefinition) -> Value {
    let version = seg.version.as_ref().map_or(Value::Null, |v| {
        object([
            ("value", text(v.value.as_deref())),
            ("key", text(v.key.as_deref())),
            ("interval", text(v.interval.as_deref())),
        ])
    });
    let flag = |b: Option<bool>| b.map_or(Value::Null, Value::Bool);
    let nanos = |duration: Option<Duration>| {
        number(duration.map(|d| i128::try_from(d.get().as_nanos()).unwrap()))
    };
    let lru = seg.lru.map_or(Value::Null, |l| {
        object([
            ("maxEntries", number(l.max_entries)),
            ("shards", number(l.shards)),
            ("ttl", nanos(l.ttl)),
            ("negativeTtl", nanos(l.negative_ttl)),
            ("enabled", flag(l.enabled)),
            ("hold", flag(l.hold)),
        ])
    });
    let word = |debug: Option<String>| {
        text(
            debug
                .map(|debug| {
                    let mut chars = debug.chars();
                    chars.next().map_or_else(String::new, |first| {
                        format!("{}{}", first.to_ascii_lowercase(), chars.as_str())
                    })
                })
                .as_deref(),
        )
    };
    let members = seg.members.as_ref().map_or(Value::Null, |all| {
        Value::Array(all.iter().map(|m| text(Some(m))).collect())
    });
    object([
        ("name", text(Some(&seg.name))),
        ("connection", text(seg.connection.as_deref())),
        ("members", members),
        ("mode", word(seg.mode.map(|v| format!("{v:?}")))),
        ("key", text(seg.key.as_deref())),
        ("layout", word(seg.layout.map(|v| format!("{v:?}")))),
        (
            "missingKey",
            word(seg.missing_key.map(|v| format!("{v:?}"))),
        ),
        ("onError", word(seg.on_error.map(|v| format!("{v:?}")))),
        ("version", version),
        ("lru", lru),
    ])
}

#[test]
fn the_segments_reader_answers_as_the_go_reader() {
    let mut wrong = Vec::new();
    let text = include_str!("golden/segments_reader.jsonl");
    let lines: Vec<&str> = text.lines().collect();
    let rows = lines.len();
    for line in lines {
        let row: Value = common::parse(line).unwrap();
        let name = row.at("name").as_str().unwrap();
        let doc = row.at("doc").as_str().unwrap();
        let read = SegmentsDocument::from_yaml_noting(doc)
            .ok()
            .map(|(document, _)| document.segments.iter().map(definition).collect::<Vec<_>>());
        let want = row
            .at("accept")
            .as_bool()
            .unwrap()
            .then(|| row.at("segments").as_array().cloned().unwrap_or_default());
        if read != want {
            wrong.push(format!("{name}: {doc:?} go {want:?} rust {read:?}"));
        }
    }
    assert!(rows > 300, "{rows} rows");
    assert!(
        wrong.is_empty(),
        "{} rows\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The header is read by a walk of the nodes (`headerOf`), which the alias ratio of `yaml.v3` does not count, so it
/// refuses nothing that the decode took. Go accepts and refuses these sizes.
#[test]
fn an_aliased_root_merge_is_bounded_by_the_decode_only() {
    struct Case {
        name: &'static str,
        input: usize,
        want: bool,
    }
    let cases = [
        Case {
            name: "900 merged keys",
            input: 900,
            want: true,
        },
        Case {
            name: "2000 merged keys",
            input: 2000,
            want: false,
        },
    ];
    for case in cases {
        let keys = (0..case.input).fold(String::new(), |keys, n| format!("{keys}k{n}: 1, "));
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nx: &a {{{keys}}}\n<<: *a\nsegments: []\n"
        );
        let got = SegmentsDocument::from_yaml_noting(&text);
        assert_eq!(got.is_ok(), case.want, "{}", case.name);
    }
}

/// The members of one static segment are bounded by their bytes too (`MaxSegmentMemberBytes`, 4 MiB); the document is
/// too large for the fixture.
#[test]
fn members_of_more_than_four_mebibytes_are_refused() {
    struct Case {
        name: &'static str,
        input: usize,
        want: Option<&'static str>,
    }
    let document = |count: usize| {
        let members = (0..count)
            .map(|n| format!("m{n:0>4095}"))
            .collect::<Vec<_>>()
            .join(",");
        format!("apiVersion: semaphore/v1\nkind: Segments\nsegments: [{{name: a, members: [{members}]}}]")
    };
    let cases = [
        Case {
            name: "exactly 4 MiB",
            input: 1024,
            want: None,
        },
        Case {
            name: "one member more",
            input: 1025,
            want: Some("segments[0].members"),
        },
    ];
    for case in cases {
        let got = SegmentsDocument::from_yaml(&document(case.input));
        match case.want {
            None => assert!(
                matches!(got.map(|document| document.segments.len()), Ok(1)),
                "{}",
                case.name
            ),
            Some(want) => assert!(
                matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == want),
                "{}",
                case.name
            ),
        }
    }
}

#[test]
fn a_document_without_its_header_is_refused() {
    struct Case {
        name: &'static str,
        text: &'static str,
        path: &'static str,
    }
    let cases = [
        Case {
            name: "no header",
            text: "segments: []\n",
            path: "kind",
        },
        Case {
            name: "no kind",
            text: "apiVersion: semaphore/v1\nsegments: []\n",
            path: "kind",
        },
        Case {
            name: "no apiVersion",
            text: "kind: Segments\nsegments: []\n",
            path: "apiVersion",
        },
    ];
    for case in cases {
        let got = SegmentsDocument::from_yaml(case.text);
        assert!(
            matches!(&got, Err(sr_config::ConfigError::Invalid { path, .. }) if path == case.path),
            "{}: {got:?}",
            case.name
        );
    }
}
