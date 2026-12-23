use sr_config::{Mapping, Number, Value};

#[test]
fn a_value_has_the_json_form_of_an_answer() {
    let mapping = Mapping::from(vec![("b".to_owned(), Value::Null)]);
    for (name, value, want) in [
        ("null", Value::Null, "null"),
        ("bool", Value::Bool(true), "true"),
        ("number", Value::Number(Number::from(2_i64)), "2"),
        ("string", Value::String("a".to_owned()), r#""a""#),
        (
            "sequence",
            Value::Sequence(vec![Value::Bool(false)]),
            "[false]",
        ),
        ("mapping", Value::Mapping(mapping), r#"{"b":null}"#),
        (
            "timestamp",
            Value::Timestamp("t".to_owned()),
            r#"{"!timestamp":"t"}"#,
        ),
    ] {
        assert_eq!(
            sr_json::to_string(&value.to_json()),
            want.to_owned(),
            "{name}"
        );
    }
}
