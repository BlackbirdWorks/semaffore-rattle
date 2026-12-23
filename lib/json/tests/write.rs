//! The compact writer is `serde_json::to_vec`; the Go writer is semaffore's `gojson::to_vec` (its test rows).
#![allow(clippy::unwrap_used)]

use sr_json::{parse, to_go_vec, to_string, to_vec, Number, Style, Value, Writer};

#[test]
fn encodes_as_go_does() {
    struct Case {
        name: &'static str,
        json: &'static str,
        want: &'static str,
    }
    const fn row(name: &'static str, json: &'static str, want: &'static str) -> Case {
        Case { name, json, want }
    }
    let cases = [
        row("integral float", "100.0", "100"),
        row(
            "list with an integral float",
            r#"[3, 1.0, "z"]"#,
            r#"[3,1,"z"]"#,
        ),
        row(
            "object member",
            "{\"k\": 1.0, \"a\": \"\u{e9}<\"}",
            "{\"a\":\"\u{e9}\\u003c\",\"k\":1}",
        ),
        row(
            "html and line separators",
            "\"al\\\"pha\\n\u{e9}<>&\\u2028x\\u2029\"",
            "\"al\\\"pha\\n\u{e9}\\u003c\\u003e\\u0026\\u2028x\\u2029\"",
        ),
        row(
            "keys are escaped too",
            r#"{"<&>":1}"#,
            r#"{"\u003c\u0026\u003e":1}"#,
        ),
        row("fraction", "1.5", "1.5"),
        row("negative zero", "-0.0", "-0"),
        row("zero", "0.0", "0"),
        row("integer stays", "9007199254740993", "9007199254740993"),
        row("float past 2^53", "9007199254740993.0", "9007199254740992"),
        row("1e20 has no exponent", "1e20", "100000000000000000000"),
        row("1e21 has the exponent", "1e21", "1e+21"),
        row("1.5e300", "1.5e300", "1.5e+300"),
        row("1e-6 has no exponent", "1e-6", "0.000001"),
        row("1e-7 has the exponent", "1e-7", "1e-7"),
        row("negative small", "-2.5e-10", "-2.5e-10"),
        row("negative big", "-1e22", "-1e+22"),
        row("shortest digits", "0.1", "0.1"),
        row(
            "control characters",
            r#""\u0001\t\b\f""#,
            r#""\u0001\t\b\f""#,
        ),
        row(
            "euro is not a separator",
            "\"\u{20ac} 5 \u{2030}\"",
            "\"\u{20ac} 5 \u{2030}\"",
        ),
        row(
            "true false null",
            "[true,false,null,{}]",
            "[true,false,null,{}]",
        ),
    ];
    for case in cases {
        let value = parse(case.json.as_bytes()).unwrap();
        let got = String::from_utf8(to_go_vec(&value)).unwrap();
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[test]
fn floats_are_written_as_serde_json_writes_them() {
    struct Case {
        name: &'static str,
        input: f64,
        want: &'static str,
    }
    const fn row(name: &'static str, input: f64, want: &'static str) -> Case {
        Case { name, input, want }
    }
    let cases = [
        row("zero", 0.0, "0.0"),
        row("negative zero", -0.0, "-0.0"),
        row("one", 1.0, "1.0"),
        row("negative fraction", -1.5, "-1.5"),
        row("hundred", 100.0, "100.0"),
        row("1e15 is fixed", 1e15, "1000000000000000.0"),
        row("1e16 has the exponent", 1e16, "1e+16"),
        row("1e17", 1e17, "1e+17"),
        row("1.5e16", 1.5e16, "1.5e+16"),
        row(
            "long big",
            123_456_789_012_345_680.0,
            "1.2345678901234568e+17",
        ),
        row("1e20", 1e20, "1e+20"),
        row("1e22", 1e22, "1e+22"),
        row("tenth", 0.1, "0.1"),
        row("1e-5 is fixed", 1e-5, "0.00001"),
        row("small fixed", 0.000_012_34, "0.00001234"),
        row("1e-6 has the exponent", 1e-6, "1e-6"),
        row("1.5e-7", 1.5e-7, "1.5e-7"),
        row("smallest", 5e-324, "5e-324"),
        row("largest", f64::MAX, "1.7976931348623157e+308"),
        row(
            "smallest normal",
            f64::MIN_POSITIVE,
            "2.2250738585072014e-308",
        ),
        row("2^53", 9_007_199_254_740_992.0, "9007199254740992.0"),
        row(
            "17 digits fixed",
            1_234_567_890_123_456.8,
            "1234567890123456.8",
        ),
        row(
            "17 digits exponent",
            12_345_678_901_234_567.0,
            "1.2345678901234568e+16",
        ),
    ];
    for case in cases {
        let value = Value::Number(Number::from_f64(case.input).unwrap());
        assert_eq!(to_string(&value), case.want, "{}", case.name);
        assert_eq!(
            parse(case.want.as_bytes()),
            Ok(value),
            "{} reads back",
            case.name
        );
    }
}

#[test]
fn round_trips_to_canonical_text() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "answer",
            input: r#"{ "value": true, "key": "bool-flag", "reason": "STATIC", "metadata": { "n": 1.50 } }"#,
            want: r#"{"key":"bool-flag","metadata":{"n":1.5},"reason":"STATIC","value":true}"#,
        },
        Case {
            name: "nested",
            input: "[[],[[]],{\"a\":{}}]",
            want: "[[],[[]],{\"a\":{}}]",
        },
        Case {
            name: "needless escapes",
            input: r#""\u0041\/\u003c""#,
            want: r#""A/<""#,
        },
    ];
    for case in cases {
        let value = parse(case.input.as_bytes()).unwrap();
        assert_eq!(to_vec(&value), case.want.as_bytes(), "{}", case.name);
    }
}

#[test]
fn streaming_writer_writes_the_same_bytes() {
    struct Case {
        name: &'static str,
        style: Style,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "compact",
            style: Style::Compact,
            want: r#"{"key":"a<b","n":[1,-2,2.0,true,null,{},[]],"v":{"x":1.0}}"#,
        },
        Case {
            name: "go",
            style: Style::Go,
            want: r#"{"key":"a\u003cb","n":[1,-2,2,true,null,{},[]],"v":{"x":1}}"#,
        },
    ];
    let inner = parse(br#"{"x":1.0}"#).unwrap();
    for case in cases {
        let mut w = Writer::new(case.style);
        w.begin_object();
        w.key("key");
        w.string("a<b");
        w.key("n");
        w.begin_array();
        w.number(Number::from(1_u64));
        w.number(Number::from(-2_i64));
        w.f64(2.0);
        w.bool(true);
        w.null();
        w.begin_object();
        w.end_object();
        w.begin_array();
        w.end_array();
        w.end_array();
        w.key("v");
        w.value(&inner);
        w.end_object();
        assert_eq!(w.finish(), case.want.as_bytes(), "{}", case.name);
    }
}

#[test]
fn a_float_that_is_not_finite_is_null() {
    for (name, input) in [("nan", f64::NAN), ("infinity", f64::INFINITY)] {
        let mut w = Writer::with_capacity(Style::Compact, 8);
        w.f64(input);
        assert_eq!(w.finish(), b"null", "{name}");
    }
}

/// Two shortest texts as near to the float: `serde_json` and Go take the even one, where std rounds up.
#[test]
fn a_tie_between_shortest_digits_goes_to_the_even_one() {
    let cases = [
        (4_818_914_614_076_835_636_u64, "142706638055481.62"),
        (4_832_973_853_429_484_089, "1278763222078094.2"),
        (4_815_609_003_084_495_880, "90071891450096.12"),
        (4_834_868_307_484_455_913, "1752376735821050.2"),
        (4_822_457_558_789_897_492, "253423660338664.62"),
    ];
    for (bits, want) in cases {
        let value = f64::from_bits(bits);
        for (name, input, sign) in [("positive", value, ""), ("negative", -value, "-")] {
            let number = Value::Number(Number::from_f64(input).unwrap());
            let want = format!("{sign}{want}");
            assert_eq!(to_string(&number), want, "{name} {bits}");
            assert_eq!(to_go_vec(&number), want.as_bytes(), "go {name} {bits}");
        }
    }
}
