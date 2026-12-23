//! The body of an evaluation request is read as semaphore's `jsonkit.Unmarshal` reads it (rows of issue 77, made by
//! `tools/golden/body`): member names that differ in case, repeated members, invalid UTF-8, lone surrogates.
#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

use sr_http::request::decode_context;
use sr_json::{Map, Value};

#[test]
fn bodies_are_read_as_semaphore_reads_them() {
    let rows = sr_json::parse(include_bytes!("request_body_rows.json")).unwrap();
    let rows = rows.as_array().unwrap();
    let mut failures = Vec::new();
    for row in rows {
        let hex = row.at("body").as_str().unwrap();
        let body = sr_crypto::hex::decode(hex).unwrap();
        let shown = String::from_utf8_lossy(&body);
        let got = decode_context(&body).map(|context| context.map_or(Value::Null, Value::Object));
        if row.at("error").as_bool().unwrap() {
            if got.is_ok() {
                failures.push(format!("{shown}: Go refuses it, got {got:?}"));
            }
        } else if got.as_ref() != Ok(row.at("context")) {
            failures.push(format!(
                "{shown}: want {:?}, got {got:?}",
                row.at("context")
            ));
        }
    }
    assert_eq!(rows.len(), ROWS, "the rows of the fixture");
    assert!(
        failures.is_empty(),
        "{} of {} rows differ:\n{}",
        failures.len(),
        rows.len(),
        failures.join("\n")
    );
}

/// What a member that is not the context may hold: `serde` skips it unchecked for depth and range.
#[test]
fn a_member_that_is_not_the_context_is_only_checked_for_syntax() {
    let deep = format!(
        "{{\"x\":{}{},\"context\":{{}}}}",
        "[".repeat(500),
        "]".repeat(500)
    );
    let cases: [(&str, &str, bool); 5] = [
        ("deep", &deep, true),
        (
            "number past the floats",
            "{\"x\":1e999,\"context\":{}}",
            true,
        ),
        ("broken", "{\"x\":[1,],\"context\":{}}", false),
        (
            "number past the floats in the context",
            "{\"context\":{\"a\":1e999}}",
            false,
        ),
        ("after the object", "{\"context\":{}} 1", false),
    ];
    for (name, body, read) in cases {
        let got = decode_context(body.as_bytes());
        assert_eq!(got.is_ok(), read, "{name}: {got:?}");
        if read {
            assert_eq!(got, Ok(Some(Map::new())), "{name}");
        }
    }
    let nested = |depth: usize| {
        format!(
            "{{\"context\":{{\"a\":{}{}}}}}",
            "[".repeat(depth),
            "]".repeat(depth)
        )
    };
    assert!(
        decode_context(nested(125).as_bytes()).is_ok(),
        "125 deep in the context"
    );
    assert!(
        decode_context(nested(126).as_bytes()).is_err(),
        "126 deep in the context"
    );
}

const ROWS: usize = 104;
