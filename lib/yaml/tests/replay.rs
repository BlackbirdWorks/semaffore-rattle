//! Replays the recorded output of `semaffore-yaml` (libyaml) for every fixture: events with their marks, the parser's
//! fault and its context, then the scanner tokens and their fault.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fmt::Write;

use sr_yaml::{Mark, Parser, Tokens};

const FIXTURES: &[(&str, &[u8], &str)] = include!("fixtures/list.rs");

fn at(mark: Mark) -> String {
    format!("{}:{}:{}", mark.index, mark.line, mark.column)
}

fn dump(input: &[u8]) -> String {
    let mut out = String::new();
    let mut context = None;
    let mut not_utf8 = false;
    let mut parser = Parser::new(input).unwrap();
    loop {
        match parser.next_event() {
            Ok(Some(m)) => writeln!(out, "{:?} @{} {}", m.event, at(m.start), at(m.end)).unwrap(),
            Ok(None) => break,
            Err(error) => {
                not_utf8 = matches!(error, sr_yaml::Error::NotUtf8 { .. });
                context = parser.error_context();
                writeln!(out, "error {error:?}").unwrap();
                break;
            }
        }
    }
    let mut tokens = Tokens::new(input).unwrap();
    loop {
        match tokens.next_token() {
            Ok(Some(t)) => writeln!(out, "token {:?} @{}", t.kind, at(t.start)).unwrap(),
            Ok(None) => break,
            Err(fault) => {
                writeln!(out, "{fault:?}").unwrap();
                break;
            }
        }
    }
    if let Some((text, mark)) = context.filter(|_| !not_utf8) {
        writeln!(out, "context {text:?} @{}", at(mark)).unwrap();
    }
    out
}

#[test]
fn every_fixture_reads_as_libyaml_reads_it() {
    let wrong: Vec<&str> = FIXTURES
        .iter()
        .filter(|(_, input, want)| dump(input) != *want)
        .map(|(name, _, _)| *name)
        .collect();
    assert!(
        wrong.is_empty(),
        "{} of {} fixtures differ: {wrong:?}",
        wrong.len(),
        FIXTURES.len()
    );
}
