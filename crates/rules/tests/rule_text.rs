//! Rule texts with line breaks (`tools/golden/text`), run by semaphore's one-line form (`evalcore.StrTrim`) and its
//! parser: the one-line form, whether the text parses as written, whether its one-line form parses, and the answers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use sr_json::Map;
use sr_rules::{str_trim, EvalContext, Query};
use support::JsonExt;

#[test]
fn str_trim_joins_the_lines_as_semaphore_does() {
    let rows = support::rows(include_str!("rule_text_rows.json"));
    let mut failures = Vec::new();
    for row in rows {
        let rule = row.at("rule").as_str().unwrap();
        let want = row.at("trim").as_str().unwrap();
        let got = str_trim(rule);
        if got != want {
            failures.push(format!("{rule:?}: want {want:?} got {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn the_parser_refuses_a_line_break_that_does_not_follow_a_space() {
    let rows = support::rows(include_str!("rule_text_rows.json"));
    let mut failures = Vec::new();
    for row in rows {
        let rule = row.at("rule").as_str().unwrap();
        let want = row.at("parses").as_bool().unwrap();
        let got = Query::parse(rule).is_ok();
        if got != want {
            failures.push(format!("{rule:?}: Go parses {want}, got {got}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_flag_rule_is_joined_before_it_is_parsed_and_answers_as_semaphore_does() {
    let rows = support::rows(include_str!("rule_text_rows.json"));
    let mut failures = Vec::new();
    for row in rows {
        let rule = row.at("rule").as_str().unwrap();
        let query = Query::parse_rule(rule);
        let want_parses = row.at("trimParses").as_bool().unwrap();
        if query.is_ok() != want_parses {
            failures.push(format!(
                "{rule:?}: Go parses {want_parses}, got {:?}",
                query.as_ref().err()
            ));
            continue;
        }
        let (Ok(query), Some(evals)) = (query, row.at("evals").as_array()) else {
            continue;
        };
        for eval in evals {
            let attrs: Map = eval.at("context").as_object().unwrap().clone();
            let ctx = EvalContext::new(&attrs, "", false);
            let got = query.matches(&ctx).ok();
            let want = eval.at("want").as_bool();
            if got != want {
                failures.push(format!("{rule:?} {attrs:?}: want {want:?} got {got:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
