//! What `serde_json::from_slice::<Value>` accepts and refuses, with its texts (checked against serde_json 1.0.157).
#![allow(clippy::arithmetic_side_effects, clippy::panic, clippy::unwrap_used)]

use sr_json::{parse, to_string, ErrorKind, Number, Value};

struct Case {
    name: &'static str,
    input: &'static [u8],
    want: Result<&'static str, &'static str>,
}

const fn ok(name: &'static str, input: &'static [u8], text: &'static str) -> Case {
    Case {
        name,
        input,
        want: Ok(text),
    }
}

const fn no(name: &'static str, input: &'static [u8], text: &'static str) -> Case {
    Case {
        name,
        input,
        want: Err(text),
    }
}

fn run(cases: &[Case]) {
    for case in cases {
        let got = parse(case.input)
            .map(|v| to_string(&v))
            .map_err(|e| e.to_string());
        let want = case.want.map(str::to_owned).map_err(str::to_owned);
        assert_eq!(got, want, "{}", case.name);
    }
}

#[test]
fn structure() {
    run(&[
        ok("y empty object", b"{}", "{}"),
        ok("y empty array", b"[]", "[]"),
        ok(
            "y whitespace",
            b" \t\r\n[ \t\r\n1 , { \"a\" : null } ] \n",
            r#"[1,{"a":null}]"#,
        ),
        ok("y literals", b"[true,false,null]", "[true,false,null]"),
        ok("y top string", b"\"a\"", "\"a\""),
        ok(
            "y sorted keys, last wins",
            br#"{"a":1,"a":2,"b":0,"B":1,"":3}"#,
            r#"{"":3,"B":1,"a":2,"b":0}"#,
        ),
        no(
            "n empty",
            b"",
            "EOF while parsing a value at line 1 column 0",
        ),
        no(
            "n space",
            b" ",
            "EOF while parsing a value at line 1 column 1",
        ),
        no(
            "n open object",
            b"{",
            "EOF while parsing an object at line 1 column 1",
        ),
        no(
            "n open array",
            b"[",
            "EOF while parsing a list at line 1 column 1",
        ),
        no(
            "n open array value",
            b"[1",
            "EOF while parsing a list at line 1 column 2",
        ),
        no(
            "n open array comma",
            b"[1,",
            "EOF while parsing a value at line 1 column 3",
        ),
        no(
            "n array trailing comma",
            b"[1,]",
            "trailing comma at line 1 column 4",
        ),
        no(
            "n array leading comma",
            b"[,1]",
            "expected value at line 1 column 2",
        ),
        no(
            "n array no comma",
            b"[1 2]",
            "expected `,` or `]` at line 1 column 4",
        ),
        no(
            "n object open key",
            b"{\"a\"",
            "EOF while parsing an object at line 1 column 4",
        ),
        no(
            "n object open colon",
            b"{\"a\":",
            "EOF while parsing a value at line 1 column 5",
        ),
        no(
            "n object open value",
            b"{\"a\":1",
            "EOF while parsing an object at line 1 column 6",
        ),
        no(
            "n object open comma",
            b"{\"a\":1,",
            "EOF while parsing a value at line 1 column 7",
        ),
        no(
            "n object trailing comma",
            b"{\"a\":1,}",
            "trailing comma at line 1 column 8",
        ),
        no(
            "n bare key",
            b"{a:1}",
            "key must be a string at line 1 column 2",
        ),
        no(
            "n number key",
            b"{1:2}",
            "key must be a string at line 1 column 2",
        ),
        no(
            "n comma only",
            b"{,}",
            "key must be a string at line 1 column 2",
        ),
        no(
            "n no colon",
            b"{\"a\" 1}",
            "expected `:` at line 1 column 6",
        ),
        no(
            "n no comma",
            b"{\"a\":1 \"b\":2}",
            "expected `,` or `}` at line 1 column 8",
        ),
        no(
            "n tru",
            b"tru",
            "EOF while parsing a value at line 1 column 3",
        ),
        no("n trux", b"trux", "expected ident at line 1 column 4"),
        no(
            "n nul",
            b"nul",
            "EOF while parsing a value at line 1 column 3",
        ),
        no(
            "n fals",
            b"fals",
            "EOF while parsing a value at line 1 column 4",
        ),
        no(
            "n bad ident in object",
            b"{\"a\":tru}",
            "expected ident at line 1 column 9",
        ),
        no("n letter", b"x", "expected value at line 1 column 1"),
        no("n form feed", b"\x0c1", "expected value at line 1 column 1"),
        no(
            "n BOM",
            b"\xef\xbb\xbf{}",
            "expected value at line 1 column 1",
        ),
        no(
            "n bare invalid byte",
            b"\xff",
            "expected value at line 1 column 1",
        ),
        no(
            "n two values",
            b"2 3",
            "trailing characters at line 1 column 3",
        ),
        no(
            "n trailing word",
            b"{} x",
            "trailing characters at line 1 column 4",
        ),
        no(
            "n trailing bracket",
            b"[] ]",
            "trailing characters at line 1 column 4",
        ),
        no(
            "line two",
            b"{\n  \"a\": x\n}",
            "expected value at line 2 column 8",
        ),
        no(
            "line three",
            b"[\n1,\n]",
            "trailing comma at line 3 column 1",
        ),
        no(
            "line of string",
            b"\n\n\"abc",
            "EOF while parsing a string at line 3 column 4",
        ),
    ]);
}

#[test]
fn numbers() {
    run(&[
        ok("y zero", b"0", "0"),
        ok("y negative zero is a float", b"-0", "-0.0"),
        ok("y negative zero fraction", b"-0.0", "-0.0"),
        ok("y u64 max", b"18446744073709551615", "18446744073709551615"),
        ok(
            "y past u64",
            b"18446744073709551616",
            "1.8446744073709552e+19",
        ),
        ok("y i64 min", b"-9223372036854775808", "-9223372036854775808"),
        ok(
            "y past i64",
            b"-9223372036854775809",
            "-9.223372036854776e+18",
        ),
        ok(
            "y 30 digits",
            b"123456789012345678901234567890",
            "1.2345678901234568e+29",
        ),
        ok(
            "y exponent forms",
            b"[1E2,1e+2,1e-2,1.5E1]",
            "[100.0,100.0,0.01,15.0]",
        ),
        ok("y underflow", b"1e-400", "0.0"),
        ok("y zero with huge exponent", b"0e400", "0.0"),
        ok(
            "y zero with endless exponent",
            b"0e99999999999999999999",
            "0.0",
        ),
        ok(
            "y endless negative exponent",
            b"1.5e-99999999999999999999",
            "0.0",
        ),
        ok(
            "y long then small",
            b"100000000000000000000000000000e-400",
            "0.0",
        ),
        no("n huge", b"1e400", "number out of range at line 1 column 5"),
        no(
            "n huge negative",
            b"-1e400",
            "number out of range at line 1 column 6",
        ),
        no(
            "n just past max",
            b"1e309",
            "number out of range at line 1 column 5",
        ),
        no(
            "n huge in list",
            b"[1e400]",
            "number out of range at line 1 column 6",
        ),
        no(
            "n endless exponent",
            b"9999999999999999999999e999999999999",
            "number out of range at line 1 column 33",
        ),
        no("n leading zero", b"01", "invalid number at line 1 column 2"),
        no("n double zero", b"00", "invalid number at line 1 column 2"),
        no(
            "n minus",
            b"-",
            "EOF while parsing a value at line 1 column 1",
        ),
        no("n minus letter", b"-a", "invalid number at line 1 column 2"),
        no(
            "n minus leading zero",
            b"-01",
            "invalid number at line 1 column 3",
        ),
        no(
            "n dot end",
            b"1.",
            "EOF while parsing a value at line 1 column 2",
        ),
        no("n dot letter", b"1.a", "invalid number at line 1 column 3"),
        no(
            "n dot exponent",
            b"1.e3",
            "invalid number at line 1 column 3",
        ),
        no("n leading dot", b".1", "expected value at line 1 column 1"),
        no("n plus", b"+1", "expected value at line 1 column 1"),
        no(
            "n bare e",
            b"1e",
            "EOF while parsing a value at line 1 column 2",
        ),
        no(
            "n bare e sign",
            b"1e+",
            "EOF while parsing a value at line 1 column 3",
        ),
        no("n e letter", b"1ea", "invalid number at line 1 column 3"),
    ]);
}

#[test]
fn strings_and_escapes() {
    run(&[
        ok("y solidus", br#""\/""#, r#""/""#),
        ok(
            "y every escape",
            b"\"\x7f\\b\\f\\n\\r\\t\\u0000\\u001f\\\"\\\\<>&\xe2\x80\xa8\"",
            "\"\x7f\\b\\f\\n\\r\\t\\u0000\\u001f\\\"\\\\<>&\u{2028}\"",
        ),
        ok("y pair", br#""\ud83d\ude00""#, "\"\u{1f600}\""),
        ok(
            "y bmp escape",
            br#""\u00e9\u20AC\u00Fa\u000A""#,
            "\"\u{e9}\u{20ac}\u{fa}\\n\"",
        ),
        ok(
            "y raw utf8",
            "\"\u{e9}\u{20ac}\u{1f600}\"".as_bytes(),
            "\"\u{e9}\u{20ac}\u{1f600}\"",
        ),
        no(
            "n open",
            b"\"",
            "EOF while parsing a string at line 1 column 1",
        ),
        no(
            "n open text",
            b"\"ab",
            "EOF while parsing a string at line 1 column 3",
        ),
        no(
            "n open escape",
            b"[\"\\",
            "EOF while parsing a string at line 1 column 3",
        ),
        no(
            "n open unicode",
            b"\"\\u",
            "EOF while parsing a string at line 1 column 3",
        ),
        no(
            "n short unicode",
            br#""\u12""#,
            "EOF while parsing a string at line 1 column 6",
        ),
        no(
            "n bad hex",
            br#""\u12G4""#,
            "invalid escape at line 1 column 7",
        ),
        no(
            "n bad escape",
            br#""\x""#,
            "invalid escape at line 1 column 3",
        ),
        no(
            "n control",
            b"\"\x01\"",
            "control character (\\u0000-\\u001F) found while parsing a string at line 1 column 2",
        ),
        no(
            "n newline",
            b"\"a\nb\"",
            "control character (\\u0000-\\u001F) found while parsing a string at line 2 column 0",
        ),
        no(
            "n lone high",
            br#""\ud800""#,
            "unexpected end of hex escape at line 1 column 8",
        ),
        no(
            "n high then text",
            br#""\ud800x""#,
            "unexpected end of hex escape at line 1 column 8",
        ),
        no(
            "n high then other escape",
            br#""\ud800\n""#,
            "unexpected end of hex escape at line 1 column 9",
        ),
        no(
            "n high then bmp",
            br#""\ud800\u0041""#,
            "lone leading surrogate in hex escape at line 1 column 13",
        ),
        no(
            "n high then high",
            br#""\ud800\ud800""#,
            "lone leading surrogate in hex escape at line 1 column 13",
        ),
        no(
            "n lone low",
            br#""\udc00""#,
            "lone leading surrogate in hex escape at line 1 column 7",
        ),
        no(
            "n invalid utf8",
            b"\"\xff\"",
            "invalid unicode code point at line 1 column 2",
        ),
    ]);
}

#[test]
fn nesting_is_limited_to_127() {
    struct Depth {
        name: &'static str,
        open: &'static str,
        inner: &'static str,
        close: &'static str,
        levels: usize,
        want: Option<&'static str>,
    }
    let cases = [
        Depth {
            name: "arrays at the limit",
            open: "[",
            inner: "",
            close: "]",
            levels: 127,
            want: None,
        },
        Depth {
            name: "arrays over",
            open: "[",
            inner: "",
            close: "]",
            levels: 128,
            want: Some("recursion limit exceeded at line 1 column 128"),
        },
        Depth {
            name: "objects at the limit",
            open: "{\"a\":",
            inner: "1",
            close: "}",
            levels: 127,
            want: None,
        },
        Depth {
            name: "objects over",
            open: "{\"a\":",
            inner: "1",
            close: "}",
            levels: 128,
            want: Some("recursion limit exceeded at line 1 column 636"),
        },
        Depth {
            name: "very deep, never closed",
            open: "[",
            inner: "",
            close: "",
            levels: 200_000,
            want: Some("recursion limit exceeded at line 1 column 128"),
        },
    ];
    for case in cases {
        let text = case.open.repeat(case.levels) + case.inner + &case.close.repeat(case.levels);
        let got = parse(text.as_bytes()).err().map(|e| e.to_string());
        assert_eq!(got.as_deref(), case.want, "{}", case.name);
    }
}

#[test]
fn error_carries_kind_line_and_column() {
    let Err(error) = parse(b"[\n1,\n]") else {
        panic!("accepted");
    };
    assert_eq!(*error.kind(), ErrorKind::TrailingComma);
    assert_eq!((error.line(), error.column()), (3, 1));
}

#[test]
fn numbers_keep_their_kind() {
    struct Kind {
        name: &'static str,
        input: &'static str,
        want: Number,
    }
    let cases = [
        Kind {
            name: "unsigned",
            input: "1",
            want: Number::from(1_u64),
        },
        Kind {
            name: "non negative signed is unsigned",
            input: "7",
            want: Number::from(7_i64),
        },
        Kind {
            name: "negative",
            input: "-1",
            want: Number::from(-1_i64),
        },
        Kind {
            name: "float",
            input: "1.0",
            want: Number::from_f64(1.0).unwrap(),
        },
    ];
    for case in cases {
        assert_eq!(
            parse(case.input.as_bytes()),
            Ok(Value::Number(case.want)),
            "{}",
            case.name
        );
    }
    let one = Number::from(1_u64);
    assert_eq!(
        (one.as_u64(), one.as_i64(), one.as_f64(), one.is_f64()),
        (Some(1), Some(1), 1.0, false)
    );
    let minus = Number::from(-1_i64);
    assert_eq!(
        (minus.as_u64(), minus.as_i64(), minus.as_f64()),
        (None, Some(-1), -1.0)
    );
    let big = Number::from(u64::MAX);
    assert_eq!((big.as_i64(), big.as_u64()), (None, Some(u64::MAX)));
    let half = Number::from_f64(0.5).unwrap();
    assert_eq!(
        (half.as_u64(), half.as_i64(), half.as_f64(), half.is_f64()),
        (None, None, 0.5, true)
    );
    assert_ne!(Number::from_f64(1.0).unwrap(), one);
    assert_eq!(Number::from_f64(f64::NAN), None);
    assert_eq!(Number::from_f64(f64::INFINITY), None);
}
