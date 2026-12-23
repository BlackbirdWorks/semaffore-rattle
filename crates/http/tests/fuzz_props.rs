//! Property rows of the decoders of outside input of the OFREP routes (`fuzz_props.rs` of semaffore, as fixed-seed
//! loops): the evaluation context JSON, whose Go corpus entry is a seed here, and the configuration parameters of a
//! query.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/rng.rs"]
mod rng;

use rng::Rng;
use sr_http::configsync::Target;
use sr_http::request::decode_context;
use sr_json::{Map, Number, Value};
use sr_time::Timestamp;

const SEED: &str = include_str!("fuzz_seeds/FuzzCollectEvalData_Handle-d60fa5b208d0bb12");

fn value(rng: &mut Rng, depth: usize) -> Value {
    match rng.below(if depth < 3 { 8 } else { 6 }) {
        0 => Value::Null,
        1 => Value::Bool(rng.below(2) == 0),
        2 => Value::Number(Number::from(
            i64::try_from(rng.below(usize::MAX >> 2)).unwrap() - (1 << 40),
        )),
        3 => Value::Number(Number::from(u64::try_from(rng.below(1 << 30)).unwrap())),
        4 | 5 => Value::String(rng.text(16)),
        6 => Value::Array((0..rng.below(4)).map(|_| value(rng, depth + 1)).collect()),
        _ => Value::Object(object(rng, depth + 1)),
    }
}

fn object(rng: &mut Rng, depth: usize) -> Map {
    let mut out = Map::new();
    for _ in 0..rng.below(5) {
        let name = rng.text(8);
        let member = value(rng, depth);
        out.insert(name, member);
    }
    out
}

/// `{"<name>":<context>}`.
fn request(name: &str, context: &Map) -> Vec<u8> {
    let mut outer = Map::new();
    outer.insert(name.to_owned(), Value::Object(context.clone()));
    sr_json::to_vec(&Value::Object(outer))
}

#[test]
fn any_bytes_are_a_context_or_the_one_error() {
    let mut rng = Rng::new(1);
    for _ in 0..3000 {
        let _ = decode_context(&rng.bytes(300));
        let _ = decode_context(rng.text(300).as_bytes());
    }
}

#[test]
fn a_damaged_request_is_a_context_or_the_one_error() {
    const PIECES: [&str; 12] = [
        "{", "}", "[", "]", "\"", "\\", ",", ":", "\\ud800", "\\udc00", "null", "\u{0}",
    ];
    let mut rng = Rng::new(2);
    for _ in 0..3000 {
        let mut body = request("context", &object(&mut rng, 0));
        let at = rng.below(body.len() + 1);
        if rng.below(2) == 0 && at < body.len() {
            body.remove(at);
        } else {
            body.splice(at..at, rng.pick(&PIECES).bytes());
        }
        let _ = decode_context(&body);
    }
}

#[test]
fn a_serialised_context_is_read_back_equal_under_any_spelling_of_its_name() {
    const NAMES: [&str; 6] = [
        "context",
        "Context",
        "CONTEXT",
        "con-text",
        "CON_TEXT",
        "c-o_n-t_e-x_t",
    ];
    let mut rng = Rng::new(3);
    for round in 0..600 {
        let context = object(&mut rng, 0);
        let body = request(rng.pick(&NAMES), &context);
        assert_eq!(decode_context(&body), Ok(Some(context)), "round {round}");
    }
}

#[test]
fn a_repeated_context_merges_member_by_member() {
    let mut rng = Rng::new(4);
    let tagged = |map: Map, tag: &str| {
        let mut out = Map::new();
        for (name, member) in map {
            out.insert(format!("{tag}{name}"), member);
        }
        out
    };
    for round in 0..300 {
        let mut one = tagged(object(&mut rng, 0), "1");
        let mut two = tagged(object(&mut rng, 0), "2");
        let inner_one = tagged(object(&mut rng, 1), "1");
        let inner_two = tagged(object(&mut rng, 1), "2");
        one.insert("o".to_owned(), Value::Object(inner_one.clone()));
        two.insert("o".to_owned(), Value::Object(inner_two.clone()));
        let body = format!(
            "{{\"context\":{},\"context\":{}}}",
            sr_json::to_string(&Value::Object(one.clone())),
            sr_json::to_string(&Value::Object(two.clone()))
        );
        let merged = decode_context(body.as_bytes()).unwrap().unwrap();
        for (name, member) in one.iter().chain(two.iter()) {
            if name != "o" {
                assert_eq!(merged.get(name), Some(member), "round {round}");
            }
        }
        let inner = merged.get("o").and_then(Value::as_object).unwrap();
        for (name, _) in inner_one.iter().chain(inner_two.iter()) {
            assert!(inner.get(name).is_some(), "round {round}: {name:?} lost");
        }
    }
}

#[test]
fn a_repeated_member_of_another_kind_is_refused() {
    for name in ["a", "zz", "targetingKey", "o"] {
        let body = format!("{{\"context\":{{\"{name}\":true}},\"context\":{{\"{name}\":1}}}}");
        assert!(decode_context(body.as_bytes()).is_err(), "{name}");
    }
}

#[test]
fn a_query_is_a_target_or_nothing() {
    let mut rng = Rng::new(5);
    for _ in 0..3000 {
        let mut raw = rng.text(100);
        if rng.below(2) == 0 {
            raw = format!(
                "flagConfigEtag={raw}&flagConfigLastModified={}",
                rng.text(40)
            );
        }
        if let Some(target) = Target::from_query(&raw) {
            let _ = target.behind("v1", None);
            let _ = target.behind("", Some(Timestamp::UNIX_EPOCH));
        }
    }
}

#[test]
fn the_configuration_parameters_are_found() {
    let mut rng = Rng::new(6);
    for round in 0..600 {
        let tag: String = (0..1 + rng.below(20))
            .map(|_| format!("%{:02X}", 0x20 + rng.below(95)))
            .collect();
        let stamp = if rng.below(2) == 0 {
            rng.below(1 << 31).to_string()
        } else {
            rng.text(12)
        };
        let raw = format!("x=&flagConfigEtag={tag}&flagConfigLastModified={stamp}");
        assert!(Target::from_query(&raw).is_some(), "round {round}: {raw:?}");
    }
}

/// The one value of a Go corpus entry `[]byte("...")`, whose escapes are of quotes and backslashes alone.
fn go_bytes(entry: &str) -> Vec<u8> {
    let line = entry.lines().nth(1).unwrap();
    let text = line
        .strip_prefix("[]byte(\"")
        .and_then(|rest| rest.strip_suffix("\")"))
        .unwrap();
    text.replace("\\\"", "\"")
        .replace("\\\\", "\\")
        .into_bytes()
}

#[test]
fn the_go_seed_is_a_context_or_the_one_error_at_every_cut() {
    let body = go_bytes(SEED);
    for cut in 0..=body.len() {
        let _ = decode_context(&body[..cut]);
    }
    // the seed has no `context` member: a request without one has no context
    assert_eq!(decode_context(br#"{"events":[{"key":"pub"}]}"#), Ok(None));
}
