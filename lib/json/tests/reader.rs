//! The pull reader: members in the order written, repeats included, the text of numbers, and the syntax check of
//! `serde_json::from_str::<IgnoredAny>` (semaffore's `yamltree/json.rs` and `jsonlogic.rs`).
#![allow(clippy::unwrap_used)]

use sr_json::{is_json, Event, Reader};

fn describe(mut reader: Reader<'_>) -> Result<String, String> {
    let mut out = Vec::new();
    while let Some(event) = reader.next_event().map_err(|e| e.to_string())? {
        out.push(match event {
            Event::BeginObject => "{".to_owned(),
            Event::EndObject => "}".to_owned(),
            Event::BeginArray => "[".to_owned(),
            Event::EndArray => "]".to_owned(),
            Event::Key(k) => format!("key:{k}"),
            Event::String(s) => format!("str:{s}"),
            Event::Number(n) => format!("num:{n}"),
            Event::Bool(b) => format!("bool:{b}"),
            Event::Null => "null".to_owned(),
        });
    }
    Ok(out.join(" "))
}

struct Case {
    name: &'static str,
    input: &'static str,
    want: Result<&'static str, &'static str>,
}

const fn row(
    name: &'static str,
    input: &'static str,
    want: Result<&'static str, &'static str>,
) -> Case {
    Case { name, input, want }
}

#[test]
fn syntax_mode() {
    let cases = [
        row("order and repeats", r#"{"b":1.50,"a":[1E400,-0,null,true],"b":"x"}"#, Ok("{ key:b num:1.50 key:a [ num:1E400 num:-0 null bool:true ] key:b str:x }")),
        row("lone high", r#""u\ud800""#, Ok("str:u\u{fffd}")),
        row("lone low", r#""\udc00v""#, Ok("str:\u{fffd}v")),
        row("high then letter escape", r#""\ud800\n""#, Ok("str:\u{fffd}\n")),
        row("high then bmp", r#""\ud800\u0041""#, Ok("str:\u{fffd}A")),
        row("high then pair", r#""\ud800\ud83d\ude00""#, Ok("str:\u{fffd}\u{1f600}")),
        row("control character", "\"\u{1}\"", Err("control character (\\u0000-\\u001F) found while parsing a string at line 1 column 2")),
        row("bad escape", r#""\ud800\x""#, Err("invalid escape at line 1 column 9")),
        row("trailing", "1 2", Err("trailing characters at line 1 column 3")),
    ];
    for case in cases {
        let got = describe(Reader::syntax(case.input.as_bytes()));
        let want = case.want.map(str::to_owned).map_err(str::to_owned);
        assert_eq!(got, want, "{}", case.name);
    }
}

#[test]
fn value_mode_reports_the_same_events() {
    let got = describe(Reader::new(br#"{"context":{"a":1},"context":{"b":2}}"#));
    assert_eq!(
        got.as_deref(),
        Ok("{ key:context { key:a num:1 } key:context { key:b num:2 } }")
    );
}

#[test]
fn a_reader_that_failed_stays_failed() {
    let mut reader = Reader::new(b"[x]");
    assert!(matches!(reader.next_event(), Ok(Some(Event::BeginArray))));
    let first = reader.next_event().map(|_| ());
    assert!(first.is_err(), "refused");
    assert_eq!(reader.next_event().map(|_| ()), first);
}

#[test]
fn is_json_takes_what_serde_json_ignores() {
    let deep = "[".repeat(100_000) + &"]".repeat(100_000);
    let cases = [
        ("very deep", deep.as_str(), true),
        ("huge number", "1e400", true),
        ("lone surrogate", r#""\ud800""#, true),
        ("repeated member", r#"{"a":1,"a":2}"#, true),
        ("yaml", "a: 1", false),
        ("empty", "", false),
        ("open", "[", false),
        ("mismatched", "[}", false),
        ("control character", "\"\t\"", false),
    ];
    for (name, input, want) in cases {
        assert_eq!(is_json(input.as_bytes()), want, "{name}");
    }
}
