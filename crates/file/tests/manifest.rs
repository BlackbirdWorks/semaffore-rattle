//! What the manifest of a saved state may be: what semaffore's reader (`yaml_serde` into its `Document`) takes and
//! refuses. Aliases are followed where a value is read, and what no field names is skipped however deep it is.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod support;

use std::sync::Arc;

use sr_core::cache::SnapshotCache;
use sr_crypto::base64::Encoding;
use sr_crypto::sha256::sha256;
use sr_log::{Capture, Format, Level, Logger};
use support::{run, state_dir, TempDir};

const HEAD: &str = "apiVersion: semaphore/v1\nkind: Manifest\nchannel: computed\n";
const CORRUPT: &str =
    "cache directory: the cached copy of the flag data is corrupt, starting empty";

/// An envelope of `manifest` that names no object.
fn envelope(manifest: &str) -> String {
    let mut hashed = Vec::new();
    for part in ["e", manifest, "stale"] {
        hashed.extend_from_slice(format!("{}:{part}", part.len()).as_bytes());
    }
    format!(
        r#"{{"etag":"e","digest":"{}","objects":[],"snapshot":"{}","version":1}}"#,
        sr_core::text::hex(&sha256(&hashed)),
        Encoding::Standard.encode(manifest.as_bytes())
    )
}

/// `depth` sequences in each other.
fn nested(depth: usize) -> String {
    format!("{}{}", "[".repeat(depth), "]".repeat(depth))
}

#[test]
fn a_manifest_is_taken_or_refused_as_semaffore_does() {
    struct Case {
        name: &'static str,
        /// What follows the three fixed lines.
        rest: String,
        taken: bool,
    }
    let case = |name, rest: &str, taken| Case {
        name,
        rest: rest.to_owned(),
        taken,
    };
    let object = "name: n, kind: k, connection: c, key: y, format: yaml, size: 1, \
                  checksum: {algorithm: sha256, value: v}";
    // an object that is read is looked for, and none is there: the sets cannot be built, which is past the reading
    let cases = [
        case("plain", "generation: 1\n", true),
        case("an alias of a number", "x: &g 1\ngeneration: *g\n", true),
        case("an alias of a key", "x: &k generation\n*k : 1\n", true),
        case(
            "an alias in a field that is not read",
            "generation: 1\nx: &a [1]\ny: [*a, *a]\n",
            true,
        ),
        case(
            "a list that holds itself, not read",
            "generation: 1\nx: &a [*a]\n",
            true,
        ),
        case("an alias of nothing", "generation: 1\nx: *none\n", false),
        case(
            "an alias before its anchor",
            "generation: *g\nx: &g 1\n",
            false,
        ),
        case(
            "a list that is its own element",
            "generation: 1\nobjects: &a [*a]\n",
            false,
        ),
        case(
            "no objects, written empty",
            "generation: 1\nobjects:\n",
            true,
        ),
        case(
            "no objects, written null",
            "generation: 1\nobjects: ~\n",
            false,
        ),
        case(
            "128 levels not read",
            &format!("generation: 1\nx: {}\n", nested(128)),
            true,
        ),
        case(
            "100000 levels not read",
            &format!("generation: 1\nx: {}\n", nested(100_000)),
            true,
        ),
        case("a list where a number is read", "generation: [1]\n", false),
        case(
            "a list where text is read",
            "generation: 1\ncreatedAt: [1]\n",
            false,
        ),
        case("a hexadecimal number", "generation: 0x10\n", true),
        case("an octal number with a sign", "generation: +0o7\n", true),
        case("a leading zero", "generation: 007\n", false),
        case("a quoted number", "generation: '1'\n", false),
        case(
            "a tagged literal number",
            "generation: !!int |-\n  1\n",
            true,
        ),
        case("a time that is null", "generation: 1\ncreatedAt: ~\n", true),
        case(
            "a time that is the text null",
            "generation: 1\ncreatedAt: !!str null\n",
            false,
        ),
        case("a second document", "generation: 1\n---\n{}\n", false),
    ];
    let with_objects = [
        case(
            "an object",
            &format!("generation: 1\nobjects: [{{{object}}}]\n"),
            false,
        ),
        case(
            "an object by alias",
            &format!("generation: 1\nx: &o {{{object}}}\nobjects: [*o, *o]\n"),
            false,
        ),
    ];
    run(|handle| async move {
        for case in cases.into_iter().chain(with_objects) {
            let base = TempDir::new();
            let cache = base.path().join("cache");
            assert!(state_dir(&handle, &cache).save(&[]).await, "{}", case.name);
            let manifest = format!("{HEAD}{}", case.rest);
            std::fs::write(cache.join("snapshot.json"), envelope(&manifest)).unwrap();
            let capture = Capture::default();
            let log = Logger::new(Format::Text, Level::Debug, Arc::new(capture.clone()));
            let mut state = state_dir(&handle, &cache).with_logger(log);
            assert!(state.restore().await.is_empty(), "{}", case.name);
            let refused = capture.lines_with(CORRUPT) == 1;
            let want = !case.taken && !case.name.contains("an object");
            assert_eq!(refused, want, "{}: {}", case.name, capture.text());
            if case.name.starts_with("an object") {
                let built = "cache directory: the saved flag sets cannot be built";
                assert_eq!(capture.lines_with(built), 1, "{}", case.name);
            }
        }
    });
}

/// The envelope around the manifest, as `serde_json` reads semaffore's `Envelope`.
#[test]
fn an_envelope_is_taken_or_refused_by_the_shape_of_its_fields() {
    let manifest = format!("{HEAD}generation: 1\n");
    let sum = "a".repeat(64);
    let digest = |objects: &[String], stale: &[&str]| {
        let mut parts = vec!["e", manifest.as_str()];
        parts.extend(objects.iter().map(String::as_str));
        parts.push("stale");
        parts.extend_from_slice(stale);
        let mut hashed = Vec::new();
        for part in parts {
            hashed.extend_from_slice(format!("{}:{part}", part.len()).as_bytes());
        }
        sr_core::text::hex(&sha256(&hashed))
    };
    let snapshot = Encoding::Standard.encode(manifest.as_bytes());
    let whole = |digest: &str, objects: &str| {
        format!(
            r#"{{"etag":"e","digest":"{digest}",{objects},"snapshot":"{snapshot}","version":1}}"#
        )
    };
    let empty = whole(&digest(&[], &[]), r#""objects":[]"#);
    let stale =
        |entry: &str, digest: &str| whole(digest, &format!(r#""objects":[],"stale":[{entry}]"#));
    let entry = r#""name":"n","kind":"k","format":"f","algorithm":"a","sum":"s""#;
    let held = digest(&[], &["n\0k\0f\0a\0s"]);
    let object = format!(r#""objects":[{{"sum":"{sum}","size":1,"more":[{{}}]}}]"#);
    let cases: [(&str, String, bool); 13] = [
        ("as saved", empty.clone(), true),
        (
            "an object with a member that is not read",
            whole(&digest(&[format!("{sum}:1")], &[]), &object),
            true,
        ),
        (
            "a stale entry with a member that is not read",
            stale(&format!(r#"{{{entry},"more":{{"a":[]}}}}"#), &held),
            true,
        ),
        (
            "a stale entry that lacks a member",
            stale(r#"{"name":"n"}"#, &held),
            false,
        ),
        (
            "a stale member twice",
            stale(&format!(r#"{{{entry},"sum":"s"}}"#), &held),
            false,
        ),
        (
            "an object member twice",
            whole("", r#""objects":[{"sum":"a","sum":"a","size":1}]"#),
            false,
        ),
        (
            "a size that is text",
            whole("", r#""objects":[{"sum":"a","size":"1"}]"#),
            false,
        ),
        (
            "objects that are no list",
            whole("", r#""objects":{}"#),
            false,
        ),
        (
            "an object that is no object",
            whole("", r#""objects":[1]"#),
            false,
        ),
        (
            "an etag that is a number",
            empty.replace(r#""e""#, "1"),
            false,
        ),
        ("no object at the top", "1".to_owned(), false),
        ("something after it", format!("{empty}{{}}"), false),
        (
            "a version over 32 bits",
            empty.replace(r#""version":1"#, r#""version":4294967296"#),
            false,
        ),
    ];
    run(|handle| async move {
        for (name, envelope, taken) in cases {
            let base = TempDir::new();
            let cache = base.path().join("cache");
            assert!(state_dir(&handle, &cache).save(&[]).await, "{name}");
            std::fs::write(cache.join("snapshot.json"), envelope).unwrap();
            let capture = Capture::default();
            let log = Logger::new(Format::Text, Level::Debug, Arc::new(capture.clone()));
            let mut state = state_dir(&handle, &cache).with_logger(log);
            assert!(state.restore().await.is_empty(), "{name}");
            let refused = capture.lines_with(CORRUPT) == 1;
            assert_eq!(refused, !taken, "{name}: {}", capture.text());
        }
    });
}
