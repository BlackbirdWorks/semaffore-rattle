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
