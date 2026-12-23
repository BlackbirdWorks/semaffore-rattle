//! Which flag set a request may read, by its credential headers. Keys are made from parts, so no line holds one.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use sr_config::ApiKey;
use sr_core::state::{FlagSetState, Snapshot};
use sr_eval::Queries;
use sr_http::auth::{authenticate, Refusal};
use sr_http1::HeaderMap;

fn set(name: &str, keys: &[&str]) -> FlagSetState {
    FlagSetState::new(
        name.to_owned(),
        keys.iter().map(|&k| ApiKey::from(k.to_owned())).collect(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
}

fn decide(snapshot: &Snapshot, lines: &[(&str, &[u8])]) -> Result<bool, Refusal> {
    let mut headers = HeaderMap::new();
    for (name, value) in lines {
        headers.append(name, value).unwrap();
    }
    authenticate(snapshot, &headers).map(|set| set.is_some())
}

#[test]
fn a_request_reads_the_set_of_its_key() {
    let good: &str = &["good", "set"].join("-");
    let wrong: &str = &["wrong", "one"].join("-");
    let keyed = Snapshot::new(vec![set("a", &[good])]);
    let open = Snapshot::new(vec![set("a", &[good]), set("open", &[])]);
    let bearer = |scheme: &str, key: &str| format!("{scheme} {key}").into_bytes();
    let (lower, held, refused) = (
        bearer("bearer", good),
        bearer("Bearer", good),
        bearer("Bearer", wrong),
    );
    let blanks = bearer("Bearer", "  ");
    type Case<'a> = (
        &'a str,
        &'a Snapshot,
        Vec<(&'a str, &'a [u8])>,
        Result<bool, Refusal>,
    );
    let cases: Vec<Case<'_>> = vec![
        (
            "no key, no public set",
            &keyed,
            vec![],
            Err(Refusal::Missing),
        ),
        ("no key, public set", &open, vec![], Ok(true)),
        (
            "the key",
            &keyed,
            vec![("x-api-key", good.as_bytes())],
            Ok(true),
        ),
        (
            "a wrong key",
            &open,
            vec![("x-api-key", wrong.as_bytes())],
            Err(Refusal::Key),
        ),
        (
            "a wrong key is not tried as a bearer",
            &keyed,
            vec![("x-api-key", wrong.as_bytes()), ("authorization", &held)],
            Err(Refusal::Key),
        ),
        (
            "a blank key is no key",
            &keyed,
            vec![("x-api-key", b"  \t"), ("authorization", &held)],
            Ok(true),
        ),
        (
            "bytes past ascii are a wrong key",
            &open,
            vec![("x-api-key", b"\xff")],
            Err(Refusal::Key),
        ),
        (
            "bearer in any case",
            &keyed,
            vec![("authorization", &lower)],
            Ok(true),
        ),
        (
            "the first bearer value",
            &keyed,
            vec![("authorization", b"Basic x"), ("authorization", &held)],
            Ok(true),
        ),
        (
            "a wrong bearer",
            &open,
            vec![("authorization", &refused)],
            Err(Refusal::Bearer),
        ),
        (
            "a bare value",
            &open,
            vec![("authorization", good.as_bytes())],
            Err(Refusal::Invalid),
        ),
        (
            "an empty token",
            &open,
            vec![("authorization", &blanks)],
            Err(Refusal::Invalid),
        ),
        (
            "nothing served",
            &keyed,
            vec![("authorization", b"Basic x")],
            Err(Refusal::Invalid),
        ),
    ];
    for (name, snapshot, lines, want) in cases {
        assert_eq!(decide(snapshot, &lines), want, "{name}");
    }
}

#[test]
fn the_refusal_bodies() {
    let cases = [
        (
            Refusal::Missing,
            "{\"message\":\"missing value in request header\"}\n",
        ),
        (
            Refusal::Invalid,
            "{\"message\":\"invalid value in request header\"}\n",
        ),
        (Refusal::Key, "{\"message\":\"Unauthorized\"}\n"),
        (
            Refusal::Bearer,
            "{\"message\":\"authenticating the API key: code=401, message=invalid key\"}\n",
        ),
    ];
    for (refusal, body) in cases {
        assert_eq!(refusal.body(), body, "{refusal:?}");
    }
}
