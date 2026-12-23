//! `FromRequest` and `Target.Behind` of semaphore (`internal/relay/configsync`): the 13 rows of
//! `TestFromRequestAndBehind` first, then the inputs that a Go program of the same logic (`url.ParseQuery`,
//! `strconv.ParseInt`, `time.Parse(time.RFC3339)`, `Target.Behind`) answered. The served flag set has the tag `abc` and
//! the date 1000 (unix seconds); each row is the query, whether it names a configuration, and whether it is behind.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use sr_config::ApiKey;
use sr_core::state::{FlagSetState, Snapshot};
use sr_eval::Queries;
use sr_http::configsync::{behind, names_of, Target};
use sr_time::Timestamp;

const ROWS: &[(&str, bool, bool)] = &[
    ("", false, false),
    ("a=1&b=2", false, false),
    ("flagConfigEtag=abc", true, false),
    ("flagConfigEtag=def", true, true),
    (
        "flagConfigEtag=abc&flagConfigLastModified=2000",
        true,
        false,
    ),
    ("flagConfigLastModified=1001", true, true),
    ("flagConfigLastModified=1000", true, false),
    ("flagConfigLastModified=5", true, false),
    ("flagConfigLastModified=1970-01-01T00:20:01Z", true, true),
    ("flagConfigLastModified=1970-01-01T00:00:01Z", true, false),
    ("flagConfigLastModified=-5", false, false),
    ("flagConfigLastModified=yesterday", false, false),
    ("flagConfigEtag=", false, false),
    ("flagConfigEtag=%ff", true, true),
    ("flagConfigEtag=%e2%82", true, true),
    ("flagConfigEtag=a%20b", true, true),
    ("flagConfigEtag=a+b", true, true),
    ("flagConfigEtag=%zz", false, false),
    ("flagConfigEtag=%4", false, false),
    ("flagConfigEtag", false, false),
    ("flagConfigEtag=abc&flagConfigEtag=def", true, false),
    ("flagConfigEtag=&flagConfigEtag=def", false, false),
    ("flagConfigEtag=def;x=1", false, false),
    ("%66lagConfigEtag=def", true, true),
    ("%66lagConfigEtag=abc", true, false),
    ("flagConfigLastModified=1970-01-01T0:20:01Z", true, true),
    ("flagConfigLastModified=1970-01-01T0:00:01Z", true, false),
    ("flagConfigEtag=def&x=1;y", true, true),
    ("flagConfigLastModified=1970-01-01T00:20:60Z", false, false),
    ("flagConfigLastModified=1970-01-01T00:20:01z", false, false),
    ("flagConfigLastModified=1970-01-01t00:20:01Z", false, false),
    (
        "flagConfigLastModified=1970-01-01%2000:20:01Z",
        false,
        false,
    ),
    ("flagConfigLastModified=1970-01-01T00:20:01", false, false),
    (
        "flagConfigLastModified=1970-01-01T00:20:01+01",
        false,
        false,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:20:01%2B0100",
        false,
        false,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:20:01%2B01:00",
        true,
        false,
    ),
    (
        "flagConfigLastModified=1970-01-01T01:20:01%2B01:00",
        true,
        true,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:20:01-00:00",
        true,
        true,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:20:01%2B24:00",
        true,
        false,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:20:01%2B25:00",
        false,
        false,
    ),
    ("flagConfigLastModified=1970-01-01T00:20:01.5Z", true, true),
    (
        "flagConfigLastModified=1970-01-01T00:20:00.999Z",
        true,
        true,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:16:40.000Z",
        true,
        false,
    ),
    ("flagConfigLastModified=1970-01-01T00:20:01,5Z", true, true),
    (
        "flagConfigLastModified=1970-01-01T00:20:01.1234567890123Z",
        true,
        true,
    ),
    ("flagConfigLastModified=1970-01-01T00:20:01.Z", false, false),
    ("flagConfigLastModified=19700101T002001Z", false, false),
    ("flagConfigLastModified=2999-01-01T00:00:00Z", true, true),
    ("flagConfigLastModified=0001-01-01T00:00:00Z", true, false),
    ("flagConfigLastModified=999-01-01T00:00:00Z", false, false),
    ("flagConfigLastModified=1970-02-30T00:00:00Z", false, false),
    ("flagConfigLastModified=2024-02-29T00:00:00Z", true, true),
    ("flagConfigLastModified=2023-02-29T00:00:00Z", false, false),
    ("flagConfigLastModified=1970-13-01T00:00:00Z", false, false),
    ("flagConfigLastModified=1970-01-01T24:00:00Z", false, false),
    ("flagConfigLastModified=1970-01-01T00:60:00Z", false, false),
    ("flagConfigLastModified=1970-01-01T00:20:01Zx", false, false),
    (
        "flagConfigLastModified=%201970-01-01T00:20:01Z",
        false,
        false,
    ),
    ("flagConfigLastModified=99999999999", true, true),
    ("flagConfigLastModified=99999999999999999999", false, false),
    ("flagConfigLastModified=+1001", false, false),
    ("flagConfigLastModified=0x3e9", false, false),
    ("flagConfigLastModified=1_001", false, false),
    ("flagConfigLastModified=%201001", false, false),
    ("flagConfigLastModified=1001%20", false, false),
    ("flagConfigLastModified=1001.5", false, false),
    ("flagConfigLastModified=", false, false),
    (
        "flagConfigLastModified=1970-01-01T00:20:01%2B01:60",
        true,
        false,
    ),
    (
        "flagConfigLastModified=1970-01-01T00:20:01%2B01:61",
        false,
        false,
    ),
    ("flagConfigetag=def", false, false),
    ("FlagConfigEtag=def", false, false),
    ("flagConfig%45tag=def", true, true),
    ("flagConfigEtag=def&flagConfigLastModified=bad", true, true),
    ("flagConfigLastModified=1001&flagConfigEtag=", true, true),
    (
        "flagConfigLastModified=1001&flagConfigLastModified=5",
        true,
        true,
    ),
    (
        "flagConfigLastModified=5&flagConfigLastModified=1001",
        true,
        false,
    ),
    ("flagConfigLastModified=1969-12-31T23:59:59Z", true, false),
    ("flagConfigLastModified=2262-04-12T00:00:00Z", true, true),
    ("flagConfigLastModified=9999-12-31T23:59:59Z", true, true),
];

#[test]
fn queries_name_and_are_behind_as_the_go_relay_reads_them() {
    let served = Timestamp::from_second(1000).unwrap();
    for (query, named, behind) in ROWS {
        let target = Target::from_query(query);
        assert_eq!(target.is_some(), *named, "named: {query}");
        let got = target.is_some_and(|t| t.behind("abc", Some(served)));
        assert_eq!(got, *behind, "behind: {query}");
    }
    assert!(ROWS.len() >= 60);
}

/// The bulk handler's question: the flag set's own date and tag, and for the merged public flag set the newest date of
/// the keyless flag sets and all their names.
#[test]
fn the_flag_set_a_request_is_behind() {
    let set = |name: &str, keys: &[&str]| {
        FlagSetState::new(
            name.to_owned(),
            keys.iter().map(|k| ApiKey::from((*k).to_owned())).collect(),
            (BTreeMap::new(), Queries::default()),
            "abc".to_owned(),
            Arc::default(),
        )
    };
    let at = |second| Timestamp::from_second(second).unwrap();
    let snapshot = Snapshot::new(vec![set("a", &[]), set("b", &[]), set("k", &["x"])])
        .with_modified(BTreeMap::from([
            ("a".to_owned(), at(1000)),
            ("b".to_owned(), at(3000)),
            ("k".to_owned(), at(500)),
        ]));
    let public = snapshot.public().unwrap();
    let keyed = snapshot.sets().find(|set| set.name == "k").unwrap().clone();
    let cases = [
        ("no flag set", None, "2000", false, "", vec![]),
        ("a keyed one", Some(&keyed), "600", true, "k", vec!["k"]),
        (
            "public: newest",
            Some(&public),
            "2000",
            false,
            "",
            vec!["a", "b"],
        ),
        (
            "public: later",
            Some(&public),
            "3001",
            true,
            "",
            vec!["a", "b"],
        ),
    ];
    for (name, flag_set, date, want, slot, names) in cases {
        let target = Target::from_query(&format!("flagConfigLastModified={date}")).unwrap();
        assert_eq!(behind(&snapshot, flag_set, &target), want, "{name}");
        let names: Vec<String> = names.into_iter().map(str::to_owned).collect();
        assert_eq!(
            names_of(&snapshot, flag_set),
            (slot.to_owned(), names),
            "{name}"
        );
    }
}
