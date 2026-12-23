//! Rows transcribed from semaphore's rules tests (`rules/evaluate_test.go`, `rules/parser/parse_simple_test.go`):
//! the query, the context and the result. `want` is a boolean, or `"error"` when Go expects an error.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use sr_json::{Map, Value};
use sr_rules::{EvalContext, EvalError, ParseError, Query};
use support::JsonExt;

#[derive(Debug)]
enum RowError {
    Parse(ParseError),
    Eval(EvalError),
}

#[test]
fn go_rows() {
    let rows = support::rows(include_str!("go_evaluate_rows.json"));
    let mut failures = Vec::new();
    for row in &rows {
        let query = row.at("query").as_str().unwrap();
        let attrs: Map = row.at("context").as_object().unwrap().clone();
        let ctx = EvalContext::new(&attrs, "", false);
        let got: Result<bool, RowError> = Query::parse(query)
            .map_err(RowError::Parse)
            .and_then(|q| q.matches(&ctx).map_err(RowError::Eval));
        let ok = match row.at("want") {
            Value::Bool(want) => matches!(got, Ok(have) if have == *want),
            Value::String(want) if want == "error" => {
                matches!(got, Err(RowError::Parse(_) | RowError::Eval(_)))
            }
            _ => false,
        };
        if !ok {
            let rendered = match &got {
                Ok(val) => format!("Ok({val})"),
                Err(RowError::Parse(err)) => format!("Err(Parse({err}))"),
                Err(RowError::Eval(err)) => format!("Err(Eval({err}))"),
            };
            failures.push(format!(
                "{query:?} {attrs:?} want {} got {rendered}",
                sr_json::to_string(row.at("want"))
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} rows differ:\n{}",
        failures.len(),
        rows.len(),
        failures.join("\n")
    );
}
