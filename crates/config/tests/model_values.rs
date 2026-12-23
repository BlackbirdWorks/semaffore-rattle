//! The values the model hands to its consumers: free values, variations, the fields of a scheduled step and the parts
//! of a flag set file that may be shown.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

use std::collections::HashSet;

use sr_config::{
    semaphore_serves, ApiKey, Flags, Mapping, SegmentsDocument, SetFile, Value, Variations,
};

const STEPPED: &str = "\
f:
  variations: {b: 2, a: 1}
  defaultRule: {variation: a}
  spanAttributes: {requestHeaders: [x-team], flagMetadata: [owner]}
  scheduledRollout:
    - date: 2025-01-01T00:00:00Z
      trackEvents: false
      disable: true
      version: '2'
      variations: {c: 3}
      targeting: [{name: r, query: 'k eq 1', variation: c}]
      bucketingKey: team
      defaultRule: {variation: c}
      spanAttributes: {requestHeaders: [x-step]}
      experimentation: {start: 2025-01-01T00:00:00Z, end: 2025-02-01T00:00:00Z}
      metadata: {owner: me}
";

#[test]
fn every_field_of_a_flag_and_its_step_is_read() {
    let flags = Flags::from_yaml(STEPPED).unwrap();
    let flag = &flags.0["f"];
    let spans = flag.span_attributes.as_ref().unwrap();
    assert_eq!(spans.request_headers, ["x-team"]);
    assert_eq!(spans.flag_metadata, ["owner"]);
    let step = &flag.scheduled_rollout.as_ref().unwrap()[0];
    assert!(step.date.is_some());
    assert_eq!(step.track_events, Some(false));
    assert_eq!(step.disable, Some(true));
    assert_eq!(step.version.as_deref(), Some("2"));
    assert!(step.variations.as_ref().unwrap().contains_key("c"));
    assert_eq!(step.targeting.as_ref().unwrap().len(), 1);
    assert_eq!(step.bucketing_key.as_deref(), Some("team"));
    let default = step.default_rule.as_ref().unwrap();
    assert_eq!(default.variation.as_deref(), Some("c"));
    let added = step.span_attributes.as_ref().unwrap();
    assert_eq!(added.request_headers, ["x-step"]);
    assert!(added.flag_metadata.is_empty());
    let window = step.experimentation.as_ref().unwrap();
    assert!(window.start.is_some() && window.end.is_some());
    let owner = step.metadata.as_ref().unwrap().get("owner");
    assert_eq!(owner, Some(&Value::from("me")));
}

#[test]
fn variations_are_held_in_the_order_of_their_names() {
    let flags = Flags::from_yaml(STEPPED).unwrap();
    let held: &Variations = flags.0["f"].variations().unwrap();
    let names: Vec<&str> = held.iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["a", "b"]);
    let values: Vec<Option<i64>> = held.values().map(Value::as_i64).collect();
    assert_eq!(values, [Some(1), Some(2)]);
    assert_eq!(held.len(), 2);
    assert!(!held.is_empty());
    assert!(held.contains_key("b"));
    assert!(!held.contains_key("c"));
}

#[test]
fn a_value_is_read_only_as_its_own_type() {
    struct Case {
        name: &'static str,
        value: Value,
        signed: Option<i64>,
        unsigned: Option<u64>,
        float: Option<f64>,
    }
    let cases = [
        Case {
            name: "a positive integer",
            value: Value::from(3_i64),
            signed: Some(3),
            unsigned: Some(3),
            float: Some(3.0),
        },
        Case {
            name: "a negative integer",
            value: Value::from(-3_i64),
            signed: Some(-3),
            unsigned: None,
            float: Some(-3.0),
        },
        Case {
            name: "a text",
            value: Value::from("3"),
            signed: None,
            unsigned: None,
            float: None,
        },
        Case {
            name: "a boolean",
            value: Value::from(true),
            signed: None,
            unsigned: None,
            float: None,
        },
        Case {
            name: "a float that is not finite",
            value: Value::from(f64::NAN),
            signed: None,
            unsigned: None,
            float: None,
        },
    ];
    for case in cases {
        assert_eq!(case.value.as_i64(), case.signed, "{}", case.name);
        assert_eq!(case.value.as_u64(), case.unsigned, "{}", case.name);
        assert_eq!(case.value.as_f64(), case.float, "{}", case.name);
        assert_eq!(case.value.as_sequence(), None, "{}", case.name);
        assert_eq!(case.value.as_mapping(), None, "{}", case.name);
        assert_eq!(case.value.get("a"), None, "{}", case.name);
    }
    assert!(Value::from(f64::NAN).is_null());
}

#[test]
fn a_mapping_keeps_the_last_entry_of_a_key_and_is_equal_in_any_order() {
    let entry = |key: &str, value: i64| (key.to_owned(), Value::from(value));
    let written = Mapping::from(vec![entry("b", 1), entry("a", 2), entry("b", 3)]);
    let order: Vec<&str> = written.iter().map(|(key, _)| key).collect();
    assert_eq!(order, ["a", "b"]);
    assert_eq!(written.get("b"), Some(&Value::from(3_i64)));
    assert_eq!(written.len(), 2);
    assert!(!written.is_empty());
    assert_eq!(
        written,
        Mapping::from(vec![entry("b", 3), entry("a", 2)]),
        "in any order"
    );
    assert_ne!(written, Mapping::from(vec![entry("b", 3)]));
    let list = Value::Sequence(vec![Value::from(1_i64)]);
    assert_eq!(list.as_sequence().map(Vec::len), Some(1));
    let map = Value::Mapping(written);
    assert_eq!(map.get("a"), Some(&Value::from(2_i64)));
}

#[test]
fn equal_api_keys_are_one_member_of_a_set() {
    let keys: HashSet<ApiKey> = ["one", "one", "two"]
        .into_iter()
        .map(|key| ApiKey::from(key.to_owned()))
        .collect();
    assert_eq!(keys.len(), 2);
}

#[test]
fn the_shown_part_of_a_set_file_names_every_field_but_the_keys() {
    let set = SetFile::from_yaml(
        "name: checkout\napiKeys: [example]\nflags: [{key: a.yaml}]\nsegments: [{connection: c, prefix: s/}]\n",
    )
    .unwrap();
    assert_eq!(
        set.without_keys(),
        r#"{"name":"checkout","flags":[{"connection":null,"key":"a.yaml","prefix":null}],"segments":[{"connection":"c","key":null,"prefix":"s/"}]}"#
    );
}

#[test]
fn a_connection_without_an_adapter_serves_what_semaphore_would() {
    struct Case {
        name: &'static str,
        kind: &'static str,
        definition: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "redis",
            kind: "redis",
            definition: "{name: a, connection: c, mode: lookup, key: k}",
            want: true,
        },
        Case {
            name: "dynamodb by the default key",
            kind: "dynamodb",
            definition: "{name: a, connection: c}",
            want: true,
        },
        Case {
            name: "dynamodb with a key",
            kind: "dynamodb",
            definition: "{name: a, connection: c, key: k}",
            want: false,
        },
        Case {
            name: "mongodb snapshot",
            kind: "mongodb",
            definition: "{name: a, connection: c}",
            want: true,
        },
        Case {
            name: "mongodb lookup",
            kind: "mongodb",
            definition: "{name: a, connection: c, mode: lookup}",
            want: false,
        },
        Case {
            name: "another kind",
            kind: "http",
            definition: "{name: a, connection: c}",
            want: false,
        },
    ];
    for case in cases {
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {}\n",
            case.definition
        );
        let document = SegmentsDocument::from_yaml(&text).unwrap();
        let got = semaphore_serves(case.kind, &document.segments[0]);
        assert_eq!(got, case.want, "{}", case.name);
    }
}
