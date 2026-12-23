//! Property tests of the rule parser and evaluator (fuzz target of `FuzzNewEvaluator` in semaphore): no panic, no hang,
//! no stack overflow on any text, and the answers are stable. The seed is the Go corpus entry plus the queries of the
//! Go table rows; a crash found by a run becomes a row of `REGRESSIONS`.
//!
//! The properties are those of semaffore, driven by a generator with a fixed seed: every run reads the same texts.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::time::Duration;

use sr_json::{Map, Number, Value};
use sr_rules::jsonlogic::{is_json_logic, MAX_PRODUCED_BYTES, MAX_STEPS};
use sr_rules::{EvalContext, JsonLogic, Match, NoSegments, Query};

const LIMIT: Duration = Duration::from_secs(20);
/// The stack of a tokio worker thread, where the OFREP handlers and the flag loader run.
const STACK: usize = 2 * 1024 * 1024;
const CASES: u64 = 200;

/// Texts that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

const GO_SEED: &str = include_str!("fuzz_seeds/FuzzNewEvaluator-4ec6141365b8462e");

/// The seeds of semaffore's `rule_expression` fuzz target.
const TARGET_SEEDS: [(&str, &[u8]); 5] = [
    (
        "go_new_evaluator",
        b"                                                                                \x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f\x8f",
    ),
    (
        "jsonlogic",
        include_str!("fuzz_seeds/rule_expression/jsonlogic").as_bytes(),
    ),
    (
        "jsonlogic_array_ops",
        include_str!("fuzz_seeds/rule_expression/jsonlogic_array_ops").as_bytes(),
    ),
    (
        "jsonlogic_segment",
        include_str!("fuzz_seeds/rule_expression/jsonlogic_segment").as_bytes(),
    ),
    (
        "simple",
        include_str!("fuzz_seeds/rule_expression/simple").as_bytes(),
    ),
];

/// Parse `text` both ways and evaluate it against `context`; the answers must be the same twice.
fn exercise(text: String, context: Map) {
    support::bounded(LIMIT, STACK, move || {
        for parsed in [Query::parse(&text), Query::parse_rule(&text)] {
            let Ok(query) = parsed else { continue };
            for key in ["", "user-1"] {
                for anonymous in [false, true] {
                    let ctx = EvalContext::new(&context, key, anonymous);
                    let first = query.evaluate(&ctx, &NoSegments);
                    let second = query.evaluate(&ctx, &NoSegments);
                    assert_eq!(first, second, "unstable answer for {text:?}");
                    let _ = query.matches(&ctx);
                    let _ = query.subjects(&ctx);
                }
            }
            assert_eq!(query.segment_names().count(), query.segment_names().count());
        }
    });
}

/// xorshift64*: the same numbers on every run.
struct Rng(u64);

impl Rng {
    fn new(property: u64, case: u64) -> Self {
        Self((0x9e37_79b9_7f4a_7c15 ^ (property << 32) ^ case).max(1))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from((self.next() >> 16) % n as u64).unwrap()
    }

    fn flag(&mut self) -> bool {
        self.below(2) == 1
    }

    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from[self.below(from.len())]
    }

    /// Up to `max` characters of `class`.
    fn text(&mut self, class: &str, min: usize, max: usize) -> String {
        let class: Vec<char> = class.chars().collect();
        let len = min + self.below(max - min + 1);
        (0..len).map(|_| class[self.below(class.len())]).collect()
    }

    fn int(&mut self) -> i64 {
        match self.below(6) {
            0 => i64::MIN,
            1 => i64::MAX,
            2 => 0,
            3 => i64::try_from(self.below(100)).unwrap() - 50,
            _ => self.next() as i64,
        }
    }

    /// A float in `-1e6..1e6`.
    fn float(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1_u64 << 53) as f64 * 2e6 - 1e6
    }
}

const ALPHANUMERIC: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

fn json_value(rng: &mut Rng, depth: u32) -> Value {
    if depth > 0 && rng.below(4) == 0 {
        if rng.flag() {
            return Value::Array(
                (0..rng.below(4))
                    .map(|_| json_value(rng, depth - 1))
                    .collect(),
            );
        }
        return Value::Object(
            (0..rng.below(3))
                .map(|_| (rng.text("abxy", 1, 1), json_value(rng, depth - 1)))
                .collect(),
        );
    }
    match rng.below(7) {
        0 => Value::Null,
        1 => Value::Bool(rng.flag()),
        2 => Value::Number(Number::from(rng.int())),
        3 => Number::from_f64(rng.float()).map_or(Value::Null, Value::Number),
        4 => Value::String(rng.text(&format!("{ALPHANUMERIC}.@ -"), 0, 12)),
        5 => Value::String("1.2.3".to_owned()),
        _ => Value::String("2024-05-01T10:00:00Z".to_owned()),
    }
}

fn context(rng: &mut Rng) -> Map {
    (0..rng.below(5))
        .map(|_| {
            let name = match rng.below(3) {
                0 => rng.text("abxy", 1, 1),
                1 => "key".to_owned(),
                _ => "anonymous".to_owned(),
            };
            (name, json_value(rng, 2))
        })
        .collect()
}

fn path(rng: &mut Rng) -> String {
    match rng.below(5) {
        0 => rng.text("abxy", 1, 1),
        1 => format!("{}.{}", rng.text("abxy", 1, 1), rng.text("abxy", 1, 1)),
        2 => "key".to_owned(),
        3 => "targetingKey".to_owned(),
        _ => "anonymous".to_owned(),
    }
}

fn list(rng: &mut Rng, item: fn(&mut Rng) -> String) -> String {
    let items: Vec<String> = (0..rng.below(5)).map(|_| item(rng)).collect();
    format!("[{}]", items.join(", "))
}

fn literal(rng: &mut Rng) -> String {
    match rng.below(9) {
        0 => rng.int().to_string(),
        1 => format!("{}", rng.float()),
        2 => format!("\"{}\"", rng.text(&format!("{ALPHANUMERIC} .@-"), 0, 10)),
        3 => "true".to_owned(),
        4 => "false".to_owned(),
        5 => "null".to_owned(),
        6 => {
            let mut version = format!("{}.{}.{}", rng.below(100), rng.below(100), rng.below(100));
            if rng.flag() {
                version.push_str(&format!("-rc.{}", rng.below(10)));
            }
            version
        }
        7 => list(rng, |rng| (rng.next() as i32).to_string()),
        _ => list(rng, |rng| {
            format!("\"{}\"", rng.text("abcdefghijklmnopqrstuvwxyz", 0, 4))
        }),
    }
}

const OPERATORS: [&str; 20] = [
    "eq", "ne", "gt", "lt", "ge", "le", "co", "sw", "ew", "in", "EQ", "In", "==", "!=", ">", "<",
    ">=", "<=", "not eq", "not in",
];

fn term(rng: &mut Rng) -> String {
    match rng.below(3) {
        0 => format!("{} {} {}", path(rng), rng.pick(&OPERATORS), literal(rng)),
        1 => format!("key in segment(\"{}\")", rng.text("abc", 1, 3)),
        _ => format!("{} pr", path(rng)),
    }
}

/// A mostly valid rule: terms joined by `and`/`or`, grouped with parentheses and `not`.
fn rule(rng: &mut Rng, depth: u32) -> String {
    if depth == 0 || rng.below(3) == 0 {
        return term(rng);
    }
    match rng.below(3) {
        0 => {
            let left = rule(rng, depth - 1);
            let op = rng.pick(&["and", "or", "AND", "OR"]);
            format!("{left} {op} {}", rule(rng, depth - 1))
        }
        1 => format!("({})", rule(rng, depth - 1)),
        _ => format!("not ({})", rule(rng, depth - 1)),
    }
}

/// A rule with random bytes of punctuation and keywords spliced in or cut out.
fn damaged(rng: &mut Rng) -> String {
    let mut text = rule(rng, 4);
    let mut bounds: Vec<usize> = text.char_indices().map(|(i, _)| i).collect();
    bounds.push(text.len());
    let pos = bounds[rng.below(bounds.len())];
    let piece = rng.pick(&[
        "(", ")", "\"", "[", "]", ",", " and ", " or ", "not", "\\", "'", "\u{0}", "é", "\n", " ",
        "1e999", "-",
    ]);
    if rng.flag() && pos < text.len() {
        text.remove(pos);
    } else {
        text.insert_str(pos, piece);
    }
    text
}

/// Up to 200 characters that are no control characters.
fn any_text(rng: &mut Rng) -> String {
    let len = rng.below(201);
    let mut text = String::new();
    while text.chars().count() < len {
        let code = match rng.below(4) {
            0 | 1 => 0x20 + rng.below(0x5f),
            2 => rng.below(0x3000),
            _ => rng.below(0x11_0000),
        };
        if let Some(c) = u32::try_from(code).ok().and_then(char::from_u32) {
            if !c.is_control() {
                text.push(c);
            }
        }
    }
    text
}

#[test]
fn a_generated_rule_never_panics() {
    for case in 0..CASES {
        let mut rng = Rng::new(1, case);
        let text = rule(&mut rng, 4);
        exercise(text, context(&mut rng));
    }
}

#[test]
fn a_damaged_rule_never_panics() {
    for case in 0..CASES {
        let mut rng = Rng::new(2, case);
        let text = damaged(&mut rng);
        exercise(text, context(&mut rng));
    }
}

#[test]
fn any_text_never_panics() {
    for case in 0..CASES {
        let mut rng = Rng::new(3, case);
        let text = any_text(&mut rng);
        exercise(text, context(&mut rng));
    }
}

#[test]
fn token_soup_never_panics() {
    const TOKENS: [&str; 36] = [
        "a",
        "b.c",
        "eq",
        "ne",
        "in",
        "co",
        "sw",
        "ew",
        "gt",
        "lt",
        "and",
        "or",
        "not",
        "(",
        ")",
        "[",
        "]",
        ",",
        "\"x\"",
        "1",
        "-2",
        "3.5",
        "1.2.3",
        "true",
        "null",
        "segment(\"s\")",
        "pr",
        "==",
        "!=",
        "\"",
        "\\",
        "{",
        "}",
        "$",
        "1e400",
        "\n",
    ];
    for case in 0..CASES {
        let mut rng = Rng::new(4, case);
        let tokens: Vec<&str> = (0..rng.below(40)).map(|_| rng.pick(&TOKENS)).collect();
        exercise(tokens.join(" "), context(&mut rng));
    }
}

#[test]
fn deep_nesting_is_bounded_without_a_stack_overflow() {
    for case in 0..CASES {
        let mut rng = Rng::new(5, case);
        let depth = if rng.flag() {
            rng.below(260)
        } else {
            rng.below(4000)
        };
        let (close, list) = (rng.flag(), rng.flag());
        let (open, shut) = if list { ("[", "]") } else { ("(", ")") };
        let body = if list { "1" } else { "a eq 1" };
        let tail = if close {
            shut.repeat(depth)
        } else {
            String::new()
        };
        let text = if list {
            format!("a in {}{body}{tail}", open.repeat(depth))
        } else {
            format!("{}{body}{tail}", open.repeat(depth))
        };
        exercise(text, Map::new());
    }
}

#[test]
fn a_long_text_is_bounded() {
    let units = [
        "a eq 1 and ",
        "x in [1,",
        "((",
        "\"",
        "not ",
        "segment(\"a\") or ",
    ];
    for (at, unit) in units.into_iter().enumerate() {
        let mut rng = Rng::new(6, at as u64);
        for reps in [0, 1, rng.below(300), rng.below(30_000), 29_999] {
            exercise(unit.repeat(reps), Map::new());
        }
    }
}

#[test]
fn the_go_corpus_and_the_go_rows_never_panic() {
    let mut texts: Vec<String> = support::gofuzz_bytes(GO_SEED)
        .into_iter()
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .collect();
    assert_eq!(texts.len(), 1, "the Go corpus entry has one value");
    let rows = support::rows(include_str!("go_evaluate_rows.json"));
    texts.extend(
        rows.iter()
            .filter_map(|r| r.at("query").as_str().map(str::to_owned)),
    );
    for (_, text) in REGRESSIONS {
        texts.push((*text).to_owned());
    }
    for text in texts {
        exercise(text.clone(), Map::new());
        for cut in 0..=text.len().min(300) {
            if let Some(head) = text.get(..cut) {
                exercise(head.to_owned(), Map::new());
            }
        }
    }
}

/// The text of a seed as the fuzz target reads it: the bytes before the first NUL.
fn seed_text(data: &[u8]) -> String {
    let head = data.split(|b| *b == 0).next().unwrap_or_default();
    String::from_utf8_lossy(head).into_owned()
}

/// Every seed of the `rule_expression` fuzz target, read as the target reads it (the text before the first NUL), is a
/// rule that the parser accepts, so a run starts past it. The one that is refused is named with its reason.
#[test]
fn the_text_seeds_of_the_fuzz_target_parse() {
    // the Go corpus entry of `FuzzNewEvaluator` as written: a text that the parser must refuse without a panic
    const REFUSED: &str = "go_new_evaluator";
    let go = support::gofuzz_bytes(GO_SEED);
    for (name, data) in TARGET_SEEDS {
        let parsed = Query::parse(&seed_text(data)).map(|_| ());
        if name == REFUSED {
            assert_eq!(go, [data.to_vec()], "{name} is the Go entry");
            assert!(parsed.is_err(), "{name}");
        } else {
            assert_eq!(parsed, Ok(()), "{name}");
        }
    }
}

/// Every fuzz seed, whole and every cut of it, through both parsers and the evaluation: it returns, and an evaluation
/// stays within its budget.
#[test]
fn every_fuzz_seed_returns_within_the_limits() {
    let mut seeds: Vec<String> = support::gofuzz_bytes(GO_SEED)
        .iter()
        .map(|data| seed_text(data))
        .collect();
    seeds.push(GO_SEED.to_owned());
    seeds.extend(TARGET_SEEDS.iter().map(|(_, data)| seed_text(data)));
    let attributes = support::attributes(&support::json(r#"{"a": "x", "b": 7, "c": true}"#));
    for seed in seeds {
        for cut in 0..=seed.len() {
            let Some(head) = seed.get(..cut) else {
                continue;
            };
            exercise(head.to_owned(), attributes.clone());
            let _ = is_json_logic(head);
            if let Ok((logic, _terms)) = JsonLogic::compile(head) {
                let ctx = EvalContext::new(&attributes, "user-1", false);
                let (first, usage) = logic.evaluate_counted(&ctx, &mut |_| Ok(Match::No));
                let second = logic.evaluate(&ctx, &mut |_| Ok(Match::No));
                assert_eq!(first, second, "unstable answer for {head:?}");
                assert!(usage.steps <= MAX_STEPS, "{head:?}: {usage:?}");
                assert!(usage.bytes <= MAX_PRODUCED_BYTES, "{head:?}: {usage:?}");
            }
        }
    }
}
