#![allow(clippy::panic)]

use sr_json::{parse, Value};

#[test]
fn a_value_is_read_as_the_kind_it_is_and_no_other() {
    for (text, kind) in [
        ("null", "null"),
        ("true", "bool"),
        ("1", "number"),
        (r#""a""#, "str"),
        ("[1]", "array"),
        (r#"{"a":1}"#, "object"),
    ] {
        let Ok(value) = parse(text.as_bytes()) else {
            panic!("{text}")
        };
        assert_eq!(value.is_object(), kind == "object", "{text}");
        assert_eq!(value.is_string(), kind == "str", "{text}");
        assert_eq!(value.as_object().is_some(), kind == "object", "{text}");
        assert_eq!(value.as_array().is_some(), kind == "array", "{text}");
        assert_eq!(value.as_str(), (kind == "str").then_some("a"), "{text}");
        assert_eq!(value.as_bool(), (kind == "bool").then_some(true), "{text}");
        assert_eq!(value.as_u64(), (kind == "number").then_some(1), "{text}");
    }
}

#[test]
fn a_member_is_read_by_name() {
    for (text, name, want) in [
        (r#"{"a":true}"#, "a", Some(Value::Bool(true))),
        (r#"{"a":true}"#, "b", None),
        ("[true]", "a", None),
        ("null", "a", None),
    ] {
        let Ok(value) = parse(text.as_bytes()) else {
            panic!("{text}")
        };
        assert_eq!(value.get(name), want.as_ref(), "{text} {name}");
        let null = Value::Null;
        assert_eq!(
            value.at(name),
            want.as_ref().unwrap_or(&null),
            "{text} {name}"
        );
    }
}
