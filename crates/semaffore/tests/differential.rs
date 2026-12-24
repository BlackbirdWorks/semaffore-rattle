//! Differential test: the Go relay (semaphore, pinned image) and this relay run over the SAME stores (one S3 emulator
//! bucket, one Valkey) with the SAME bootstrap file, get the SAME requests, and their answers are compared: status,
//! headers, body as JSON, body byte for byte. A difference fails the row unless `KNOWN_DIFFERENCES` lists it with a
//! note; a listed row that starts to match fails too, so the table cannot rot. The table is semaffore's, so this relay
//! must also reproduce semaffore's differences from Go.
//!
//! Needs `SEMAFFORE_S3_EMULATOR` and `SR_VALKEY_ADDR` (whose data the row empties). The Go image is never pulled: the
//! row says so and does nothing when it is absent.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing,
    clippy::too_many_lines
)]

#[path = "common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/s3_admin.rs"]
mod s3_admin;
#[path = "common/valkey.rs"]
mod valkey;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;

use sr_json::Value;

use common::{free_port, run, until, Relay, TempDir, BOUND};
use rig::decode;

/// semaphore's image, by digest.
const GO_RELAY_IMAGE: &str = "ghcr.io/blackbirdworks/semaphore@sha256:fed623ef20b7f6035ac4ed5622d87407623bbc1bb510fb45d03605a9acbdc69d";

/// Base64 of the API keys and of the emulator word, so that no key-shaped literal is in the file.
const TENANT_B64: &str = "dGVuYW50LWtleS1kaWZm";
const WRONG_B64: &str = "d3Jvbmcta2V5LWRpZmY=";
const WORD_B64: &str = "dGVzdA==";

/// Headers that are not compared, one reason each. Everything else a client sees is compared.
const IGNORED_HEADERS: &[(&str, &str)] = &[
    ("date", "wall clock"),
    (
        "content-length",
        "the body is compared byte for byte; the framing may differ (chunked)",
    ),
    ("transfer-encoding", "framing"),
    ("connection", "hop by hop"),
    ("keep-alive", "hop by hop"),
    ("server", "names the server software"),
    ("x-request-id", "random per request"),
    ("traceparent", "trace id, random per request"),
];

/// Known differences: (case name prefixes, the categories that differ, note). The first entry that has a prefix of the
/// case name applies. Categories: `status`, `headers`, `body` (JSON deep equality, or bytes when not JSON), `bytes`
/// (JSON equal but the bytes differ: key order, number text). Every listed case must differ in exactly these categories.
const KNOWN_DIFFERENCES: &[(&[&str], &[&str], &str)] = &[
    (
        &["scope/goff-allflags"],
        &["status", "body"],
        "intended: GO Feature Flag native routes (/v1/allflags and the like) are out of scope, semaffore answers 404",
    ),
    (
        &["protocol/control-byte"],
        &["headers", "body"],
        "a control byte in a header: Go answers 400 with `Content-Type: text/plain; charset=utf-8` and the body `400 Bad Request`; hyper answers 400 with no type and no body before any handler runs and has no hook to change it",
    ),
    (
        &["limit/context-depth"],
        &["status", "body"],
        "a context nested deeper than about 125 levels: Go's JSON reader takes 10000 and answers 200; semaffore keeps the limit of its JSON library, which protects the stack, and answers 400 INVALID_CONTEXT",
    ),
];

const FLAGS: &str = r#"bool-flag:
  variations: {enabled: true, disabled: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: enabled}
  defaultRule: {name: default, variation: disabled}
  metadata: {team: core, description: a boolean, nested: {depth: 1, list: [1, two]}, ratio: 0.5}
string-flag:
  variations: {a: alpha, b: beta}
  targeting:
    - {name: eu, query: 'region eq "eu"', variation: b}
  defaultRule: {name: default, variation: a}
number-flag:
  variations: {low: 1, high: 42}
  targeting:
    - {name: big, query: 'size gt 10', variation: high}
  defaultRule: {name: default, variation: low}
float-flag:
  variations: {low: 1.5, high: 2.25}
  targeting:
    - {name: big, query: 'size gt 10', variation: high}
  defaultRule: {name: default, variation: low}
json-flag:
  variations:
    on: {name: on, items: [1, 2], nested: {deep: true}}
    off: {name: off}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: off}
  defaultRule: {name: default, variation: on}
disabled-flag:
  disable: true
  variations: {a: 1, b: 2}
  defaultRule: {name: default, variation: a}
bucket-flag:
  variations: {a: a, b: b}
  defaultRule:
    name: default
    percentage: {a: 50, b: 50}
nested-flag:
  variations: {pro: pro, other: other}
  targeting:
    - {name: pro, query: 'user.plan eq "pro" and user.address.country eq "NL"', variation: pro}
  defaultRule: {name: default, variation: other}
float-list-flag:
  variations: {on: [3, 1.0, 2.5, 1e21, 1e-7, -0.0], off: []}
  defaultRule: {name: default, variation: on}
float-object-flag:
  variations: {on: {whole: 1.0, half: 1.5, big: 1e21, nested: {list: [2.0, "z"]}}, off: {}}
  defaultRule: {name: default, variation: on}
escape-flag:
  variations: {on: "al\"pha<>&\u2028x\u2029y", off: ""}
  defaultRule: {name: default, variation: on}
multiline-flag:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: quoted, query: "n eq \"a\nb\"", variation: hit}
  defaultRule: {name: default, variation: miss}
multiline-block-flag:
  variations: {hit: hit, miss: miss}
  targeting:
    - name: quoted
      query: |
        n co "a
        b"
      variation: hit
  defaultRule: {name: default, variation: miss}
multiline-join-flag:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: joined, query: "x eq 1 and\ny eq 1", variation: hit}
  defaultRule: {name: default, variation: miss}
snap-flag:
  variations: {in: true, out: false}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: in}
  defaultRule: {name: default, variation: out}
look-flag:
  variations: {in: true, out: false}
  targeting:
    - {name: staff, query: 'targetingKey in segment("staff")', variation: in}
  defaultRule: {name: default, variation: out}
"#;

const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: audiences, key: \"semaphore:segment:{beta}\", version: {value: \"1\"}}\n  - {name: staff, connection: audiences, mode: lookup, layout: set, key: \"semaphore:segment:{staff}\"}\n";

/// Flag files with one invalid flag each: semaphore refuses the whole file, so the flag set that names only it is
/// absent and its key answers 401 (`flagcheck.Error`). The last row is not a finding (`onError` is no key of a flag)
/// and is served.
const SINGLE_FILE_SETS: &[(&str, &str)] = &[
    (
        "default-variation-unknown",
        "bad:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: zzz}\n",
    ),
    (
        "variations-of-mixed-types",
        "bad:\n  variations: {a: 1, b: x}\n  defaultRule: {variation: a}\n",
    ),
    (
        "query-does-not-parse",
        "bad:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'size gt 10 and', variation: b}\n  defaultRule: {variation: a}\n",
    ),
    (
        "null-variation",
        "bad:\n  variations: {a: 1, b: ~}\n  defaultRule: {variation: a}\n",
    ),
    (
        "flag-level-on-error-is-no-finding",
        "bad:\n  onError: bogus\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n",
    ),
];

fn single_file_key(index: usize) -> String {
    format!("{}-single-{index}", decode(TENANT_B64))
}

// The version headers name the build, which differs by design: both relays are told not to send them, so one that sends
// them anyway is a difference.
fn bootstrap(emulator: &str, bucket: &str, valkey_port: u16, api_port: u16) -> String {
    format!(
        "version: 2\nstartTimeout: 60s\nconnections:\n  s3: {{type: s3, region: us-east-1, endpoint: \"http://{emulator}\", pathStyle: true, bucket: {bucket}, credentials: {{type: static, accessKeyId: {{fromEnvB64: DIFF_AK}}, secretAccessKey: {{fromEnvB64: DIFF_SK}}}}}}\n  audiences: {{type: valkey, addresses: [\"127.0.0.1:{valkey_port}\"]}}\nflagSets:\n  jitter: 0\n  sources: [{{connection: s3, prefix: sets/}}]\nserver:\n  versionHeader: false\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n"
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Inm {
    No,
    /// The tag the same relay gave for the same request.
    Fresh,
    Star,
    Wrong,
    /// The fresh tag between two texts.
    Around(&'static str, &'static str),
    /// A value that names no tag, sent as written.
    Text(&'static str),
    /// The fresh tag without its quotes.
    Unquoted,
    /// The tag the same relay gave for this body in place of the body of the case.
    OfBody(&'static str),
}

struct Case {
    name: String,
    method: &'static str,
    path: String,
    headers: Vec<(String, String)>,
    body: Option<Vec<u8>>,
    inm: Inm,
    /// A header line written to the socket as it is: the client refuses to build a header with a control byte.
    raw_header: Option<&'static [u8]>,
}

fn case(name: &str, method: &'static str, path: &str) -> Case {
    Case {
        name: name.to_owned(),
        method,
        path: path.to_owned(),
        headers: vec![],
        body: None,
        inm: Inm::No,
        raw_header: None,
    }
}

impl Case {
    fn key(mut self, key: &str) -> Self {
        self.headers.push(("X-API-Key".into(), key.to_owned()));
        self
    }
    fn header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.to_owned(), v.to_owned()));
        self
    }
    fn json(mut self, body: &str) -> Self {
        self.headers
            .push(("Content-Type".into(), "application/json".into()));
        self.body = Some(body.as_bytes().to_vec());
        self
    }
    fn raw(mut self, content_type: Option<&str>, body: &str) -> Self {
        if let Some(ct) = content_type {
            self.headers.push(("Content-Type".into(), ct.to_owned()));
        }
        self.body = Some(body.as_bytes().to_vec());
        self
    }
    fn bytes(mut self, body: &[u8]) -> Self {
        self.headers
            .push(("Content-Type".into(), "application/json".into()));
        self.body = Some(body.to_vec());
        self
    }
    fn raw_header(mut self, line: &'static [u8]) -> Self {
        self.raw_header = Some(line);
        self
    }
    fn inm(mut self, inm: Inm) -> Self {
        self.inm = inm;
        self
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "the request corpus is one data table"
)]
fn corpus() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let wrong = decode(WRONG_B64);
    let one = "/ofrep/v1/evaluate/flags/";
    let bulk = "/ofrep/v1/evaluate/flags";
    let ev = |name: &str, flag: &str, ctx: &str| {
        case(name, "POST", &format!("{one}{flag}"))
            .key(&k)
            .json(&format!("{{\"context\": {ctx}}}"))
    };
    let mut v =
        vec![
        ev(
            "bool/match",
            "bool-flag",
            r#"{"targetingKey":"u1","tier":"vip"}"#,
        ),
        ev(
            "bool/no-match",
            "bool-flag",
            r#"{"targetingKey":"u1","tier":"basic"}"#,
        ),
        ev(
            "bool/attribute-absent",
            "bool-flag",
            r#"{"targetingKey":"u1"}"#,
        ),
        ev(
            "bool/attribute-wrong-type",
            "bool-flag",
            r#"{"targetingKey":"u1","tier":7}"#,
        ),
        ev("string/default", "string-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "string/match",
            "string-flag",
            r#"{"targetingKey":"u1","region":"eu"}"#,
        ),
        ev(
            "int/default",
            "number-flag",
            r#"{"targetingKey":"u1","size":3}"#,
        ),
        ev(
            "int/match",
            "number-flag",
            r#"{"targetingKey":"u1","size":20}"#,
        ),
        ev(
            "int/match-float-context",
            "number-flag",
            r#"{"targetingKey":"u1","size":10.5}"#,
        ),
        ev(
            "int/string-context",
            "number-flag",
            r#"{"targetingKey":"u1","size":"20"}"#,
        ),
        ev(
            "float/default",
            "float-flag",
            r#"{"targetingKey":"u1","size":3}"#,
        ),
        ev(
            "float/match",
            "float-flag",
            r#"{"targetingKey":"u1","size":20}"#,
        ),
        ev("object/default", "json-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "object/match",
            "json-flag",
            r#"{"targetingKey":"u1","tier":"vip"}"#,
        ),
        ev(
            "metadata/flag-with-metadata",
            "bool-flag",
            r#"{"targetingKey":"u2","tier":"vip"}"#,
        ),
        ev("disabled/flag", "disabled-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "nested/match",
            "nested-flag",
            r#"{"targetingKey":"u1","user":{"plan":"pro","address":{"country":"NL"}}}"#,
        ),
        ev(
            "nested/partial",
            "nested-flag",
            r#"{"targetingKey":"u1","user":{"plan":"pro"}}"#,
        ),
        ev(
            "nested/arrays-and-nulls",
            "nested-flag",
            r#"{"targetingKey":"u1","user":{"plan":null,"tags":["a",1,true]},"x":[]}"#,
        ),
        ev(
            "context/empty-targeting-key",
            "bool-flag",
            r#"{"targetingKey":""}"#,
        ),
        ev(
            "context/numeric-targeting-key",
            "bool-flag",
            r#"{"targetingKey":12}"#,
        ),
        ev(
            "context/missing-targeting-key",
            "bool-flag",
            r#"{"tier":"vip"}"#,
        ),
        ev("context/empty-object", "bool-flag", "{}"),
        ev("context/null", "bool-flag", "null"),
        ev(
            "context/unicode-key",
            "string-flag",
            r#"{"targetingKey":"ключ-😀","region":"eu"}"#,
        ),
        case(
            "context/no-context-member",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json("{}"),
        ev(
            "segment/snapshot-member",
            "snap-flag",
            r#"{"targetingKey":"alice"}"#,
        ),
        ev(
            "segment/snapshot-non-member",
            "snap-flag",
            r#"{"targetingKey":"zed"}"#,
        ),
        ev(
            "segment/lookup-member",
            "look-flag",
            r#"{"targetingKey":"bob"}"#,
        ),
        ev(
            "segment/lookup-non-member",
            "look-flag",
            r#"{"targetingKey":"zed"}"#,
        ),
        ev("missing/flag", "no-such-flag", r#"{"targetingKey":"u1"}"#),
        case("body/malformed-json", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json("{\"context\": "),
        case("body/empty", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(""),
        case("body/array", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json("[]"),
        case("body/content-type-text", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .raw(Some("text/plain"), r#"{"context":{"targetingKey":"u1"}}"#),
        case("body/no-content-type", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .raw(None, r#"{"context":{"targetingKey":"u1"}}"#),
        case(
            "body/content-type-charset",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .raw(
            Some("application/json; charset=utf-8"),
            r#"{"context":{"targetingKey":"u1"}}"#,
        ),
        case("body/too-large", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(&format!(
                "{{\"context\":{{\"targetingKey\":\"{}\"}}}}",
                "x".repeat(70_000)
            )),
        ev("float/list", "float-list-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "float/in-object",
            "float-object-flag",
            r#"{"targetingKey":"u1"}"#,
        ),
        ev(
            "string/html-and-line-separator-escapes",
            "escape-flag",
            r#"{"targetingKey":"u1"}"#,
        ),
        ev(
            "string/newline-in-rule-string-with-newline",
            "multiline-flag",
            r#"{"targetingKey":"u1","n":"a\nb"}"#,
        ),
        ev(
            "string/newline-in-rule-string-with-space",
            "multiline-flag",
            r#"{"targetingKey":"u1","n":"a b"}"#,
        ),
        ev(
            "string/newline-in-block-rule-with-newline",
            "multiline-block-flag",
            r#"{"targetingKey":"u1","n":"xa\nby"}"#,
        ),
        ev(
            "string/newline-in-block-rule-with-space",
            "multiline-block-flag",
            r#"{"targetingKey":"u1","n":"xa by"}"#,
        ),
        ev(
            "string/newline-between-rule-terms",
            "multiline-join-flag",
            r#"{"targetingKey":"u1","x":1,"y":1}"#,
        ),
        case("body/null", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json("null"),
        case(
            "body/content-type-vnd-api-json",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .raw(
            Some("application/vnd.api+json"),
            r#"{"context":{"targetingKey":"u1"}}"#,
        ),
        case(
            "body/content-type-capitalised",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .raw(
            Some("Application/JSON"),
            r#"{"context":{"targetingKey":"u1"}}"#,
        ),
        case("body/array-of-context", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"[{"targetingKey":"u1","tier":"vip"}]"#),
        case(
            "body/array-wrapped-context",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json(r#"[{"context":{"targetingKey":"u1","tier":"vip"}}]"#),
        case("body/member-name-case", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"{"CONTEXT":{"targetingKey":"u1","tier":"vip"}}"#),
        case("body/member-name-dash", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"{"con-text":{"targetingKey":"u1","tier":"vip"}}"#),
        case("body/repeated-context", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(
                r#"{"context":{"targetingKey":"u1","tier":"vip"},"context":{"targetingKey":"u2"}}"#,
            ),
        case(
            "body/repeated-context-kind",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"u1","a":{"x":1}},"context":{"a":5}}"#),
        case(
            "body/repeated-context-null",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"u1","tier":"vip"},"context":null}"#),
        case("body/invalid-utf8", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .bytes(b"{\"context\":{\"targetingKey\":\"u\xff\",\"tier\":\"vip\"}}"),
        case("body/lone-surrogate", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u\ud800","tier":"vip"}}"#),
        case("bulk/body-null", "POST", bulk).key(&k).json("null"),
        case("bulk/array-wrapped-context", "POST", bulk)
            .key(&k)
            .json(r#"[{"context":{"targetingKey":"u1","tier":"vip"}}]"#),
        case("bulk/member-name-case", "POST", bulk)
            .key(&k)
            .json(r#"{"Context":{"targetingKey":"u1","tier":"vip"}}"#),
        case("bulk/repeated-context", "POST", bulk).key(&k).json(
            r#"{"context":{"targetingKey":"u1","tier":"vip"},"context":{"targetingKey":"u2"}}"#,
        ),
        case("bulk/invalid-utf8", "POST", bulk)
            .key(&k)
            .bytes(b"{\"context\":{\"targetingKey\":\"u\xff\",\"tier\":\"vip\"}}"),
        case("bulk/lone-surrogate", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u\ud800","tier":"vip"}}"#),
        case("auth/no-key", "POST", &format!("{one}bool-flag"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/wrong-key", "POST", &format!("{one}bool-flag"))
            .key(&wrong)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/empty-key", "POST", &format!("{one}bool-flag"))
            .key("")
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bearer", "POST", &format!("{one}bool-flag"))
            .header("Authorization", &format!("Bearer {k}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bearer-wrong", "POST", &format!("{one}bool-flag"))
            .header("Authorization", &format!("Bearer {wrong}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case(
            "auth/wrong-x-api-key-right-bearer",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&wrong)
        .header("Authorization", &format!("Bearer {k}"))
        .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/no-key-on-bulk", "POST", bulk).json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/wrong-key-on-bulk", "POST", bulk)
            .key(&wrong)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bearer-wrong-on-bulk", "POST", bulk)
            .header("Authorization", &format!("Bearer {wrong}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/key-without-scheme-on-bulk", "POST", bulk)
            .header("Authorization", &wrong)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/wrong-key-and-no-body", "POST", &format!("{one}bool-flag")).key(&wrong),
        case("auth/wrong-key-on-no-route", "POST", &format!("{one}bool-flag/more")).key(&wrong),
        case("protocol/control-byte-in-a-header", "GET", "/healthz").raw_header(b"X-A: a\x01b"),
        case("bulk/basic", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice","tier":"vip","size":20}}"#),
        case("bulk/no-context", "POST", bulk).key(&k).json("{}"),
        case("bulk/malformed", "POST", bulk).key(&k).json("{"),
        case("bulk/missing-targeting-key", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"tier":"vip"}}"#),
        case("bulk/if-none-match-fresh", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Fresh),
        case("bulk/if-none-match-star", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Star),
        case("bulk/if-none-match-wrong", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Wrong),
        case("bulk/if-none-match-tag-inside-quotes", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("\"x,", ",y\"")),
        case("bulk/if-none-match-star-inside-quotes", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Text("\"a,*,b\"")),
        case("bulk/if-none-match-tag-after-open-quote", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("\"open, ", "")),
        case("bulk/if-none-match-star-after-open-quote", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Text("\"open, *")),
        case("bulk/if-none-match-after-non-ascii", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("\"é\", ", "")),
        case("bulk/if-none-match-before-non-ascii", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("", ", \"é\"")),
        case("bulk/etag-differs-by-context", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"zed","tier":"basic"}}"#),
        case(
            "bulk/sync-etag-behind",
            "POST",
            &format!("{bulk}?flagConfigEtag=stale"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-date-behind",
            "POST",
            &format!("{bulk}?flagConfigLastModified=4102444800"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-date-up-to-date",
            "POST",
            &format!("{bulk}?flagConfigLastModified=1"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-date-malformed",
            "POST",
            &format!("{bulk}?flagConfigLastModified=not-a-date"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-unknown-parameter",
            "POST",
            &format!("{bulk}?other=1"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-both-parameters",
            "POST",
            &format!("{bulk}?flagConfigEtag=stale&flagConfigLastModified=4102444800"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-escaped-name",
            "POST",
            &format!("{bulk}?%66lagConfigEtag=stale"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-single-digit-hour",
            "POST",
            &format!("{bulk}?flagConfigLastModified=2100-01-01T1:20:01Z"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-etag-empty",
            "POST",
            &format!("{bulk}?flagConfigEtag="),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case("route/unknown", "GET", "/nope").key(&k),
        case("route/unknown-no-key", "GET", "/nope"),
        case(
            "route/trailing-slash-single",
            "POST",
            &format!("{one}bool-flag/"),
        )
        .key(&k)
        .json("{}"),
        case("route/encoded-flag-key", "POST", &format!("{one}a%20b"))
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("method/get-single", "GET", &format!("{one}bool-flag")).key(&k),
        case("method/get-bulk", "GET", bulk).key(&k),
        case("method/put-bulk", "PUT", bulk).key(&k).json("{}"),
        case("method/delete-health", "DELETE", "/health"),
        case("method/post-readyz", "POST", "/readyz"),
        case("method/options-preflight", "OPTIONS", bulk)
            .header("Origin", "https://app.example")
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "content-type,x-api-key"),
        case("cors/origin-on-post", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .header("Origin", "https://app.example")
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("probe/health", "GET", "/health"),
        case("probe/livez", "GET", "/livez"),
        case("probe/readyz", "GET", "/readyz"),
        case("probe/startupz", "GET", "/startupz"),
        case("probe/head-readyz", "HEAD", "/readyz"),
        case("scope/info-not-on-main", "GET", "/info"),
        case("scope/metrics-not-on-main", "GET", "/metrics"),
        case("scope/goff-allflags", "POST", "/v1/allflags")
            .key(&k)
            .json(r#"{"evaluationContext":{"key":"u1"}}"#),
    ];
    for (index, (name, _)) in SINGLE_FILE_SETS.iter().enumerate() {
        v.push(
            case(&format!("refused-file/{name}"), "POST", bulk)
                .key(&single_file_key(index))
                .json(r#"{"context":{"targetingKey":"alice"}}"#),
        );
        v.push(
            case(
                &format!("refused-file/{name}-single"),
                "POST",
                &format!("{one}bad"),
            )
            .key(&single_file_key(index))
            .json(r#"{"context":{"targetingKey":"alice"}}"#),
        );
    }
    v.extend(wire_cases(&k, one, bulk));
    // a flag key that is not UTF-8: authentication first, then one U+FFFD per bad byte
    let bad = format!("{one}a%ff%e2%82");
    let context = r#"{"context":{"targetingKey":"u1"}}"#;
    v.extend([
        case("route/flag-key-not-utf8-no-key", "POST", &bad).json(context),
        case("route/flag-key-not-utf8-wrong-key", "POST", &bad)
            .key(&wrong)
            .json(context),
        case("route/flag-key-not-utf8", "POST", &bad)
            .key(&k)
            .json(context),
        case("route/flag-key-not-utf8-bad-body", "POST", &bad)
            .key(&k)
            .json("{"),
        case("route/flag-key-not-utf8-no-context", "POST", &bad)
            .key(&k)
            .json("{}"),
    ]);
    v.push(ev(
        "limit/context-depth",
        "bool-flag",
        &format!(
            r#"{{"targetingKey":"u1","deep":{}{}}}"#,
            "[".repeat(200),
            "]".repeat(200)
        ),
    ));
    for i in 0..50 {
        v.push(ev(
            &format!("rollout/key-{i:02}"),
            "bucket-flag",
            &format!("{{\"targetingKey\":\"user-{i:02}\"}}"),
        ));
    }
    v
}

/// The rows of the wire and bulk `ETag` tables of semaphore's OFREP conformance suite that the corpus above did not
/// have.
fn wire_cases(k: &str, one: &str, bulk: &str) -> Vec<Case> {
    const CTX: &str = r#"{"context":{"targetingKey":"alice"}}"#;
    let single = format!("{one}bool-flag");
    let body = r#"{"context":{"targetingKey":"u1"}}"#;
    let mut v = vec![];
    for (route, path) in [("single", single.as_str()), ("bulk", bulk)] {
        for (name, text) in [
            (
                "unknown-top-level-member",
                r#"{"context":{"targetingKey":"u"},"extra":{"a":1}}"#,
            ),
            ("context-string", r#"{"context":"x"}"#),
            ("context-array", r#"{"context":[]}"#),
        ] {
            v.push(
                case(&format!("wire/{route}-{name}"), "POST", path)
                    .key(k)
                    .json(text),
            );
        }
    }
    v.extend([
        case("wire/bulk-content-type-charset", "POST", bulk)
            .key(k)
            .raw(Some("application/json; charset=utf-8"), body),
        case("wire/bulk-content-type-text", "POST", bulk)
            .key(k)
            .raw(Some("text/plain"), body),
        case("wire/bulk-empty-body", "POST", bulk).key(k).json(""),
        case("wire/bulk-null-context", "POST", bulk)
            .key(k)
            .json(r#"{"context":null}"#),
        case("wire/bulk-too-large", "POST", bulk)
            .key(k)
            .json(&format!(
                "{{\"context\":{{\"targetingKey\":\"{}\"}}}}",
                "x".repeat(70_000)
            )),
        case(
            "wire/key-with-escapes",
            "POST",
            &format!("{one}no%20such%2Fflag%3F"),
        )
        .key(k)
        .json(body),
        case("wire/put-single", "PUT", &single).key(k).json(body),
        case("wire/delete-single", "DELETE", &single).key(k),
        case("wire/bearer-lower-case", "POST", &single)
            .header("Authorization", &format!("bearer {k}"))
            .json(body),
        case("wire/authorization-without-bearer", "POST", &single)
            .header("Authorization", k)
            .json(body),
        case("wire/flag-list-with-an-unknown-flag", "POST", bulk)
            .key(k)
            .json(r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["no_such_flag","bool-flag"]}}}"#),
        case("wire/flag-list-of-no-flag", "POST", bulk)
            .key(k)
            .json(r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["no_such_flag"]}}}"#),
        case("wire/sync-iso-date", "POST", &format!("{bulk}?flagConfigLastModified=2026-02-20T21%3A28%3A18Z"))
            .key(k)
            .json(CTX),
    ]);
    for (name, inm) in [
        ("weak", Inm::Around("W/", "")),
        ("list-tag-last", Inm::Around("\"a\", ", "")),
        ("list-tag-in-the-middle", Inm::Around("\"a\",", ",\"b\"")),
        ("list-weak-tag", Inm::Around("\"a\" , W/", "")),
        ("list-without-the-tag", Inm::Text("\"a\", \"b\"")),
        (
            "tag-of-another-context",
            Inm::OfBody(
                r#"{"context":{"targetingKey":"alice","gofeatureflag":{"flagList":["string-flag"]}}}"#,
            ),
        ),
        ("tag-without-quotes", Inm::Unquoted),
    ] {
        v.push(
            case(&format!("wire/if-none-match-{name}"), "POST", bulk)
                .key(k)
                .json(CTX)
                .inm(inm),
        );
    }
    v.push(
        case("wire/if-none-match-on-the-second-line", "POST", bulk)
            .key(k)
            .header("If-None-Match", "\"a\"")
            .json(CTX)
            .inm(Inm::Fresh),
    );
    v
}

#[derive(Debug)]
struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn send(base: &str, c: &Case, inm: Option<&str>) -> Reply {
    let address = base.strip_prefix("http://").unwrap();
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: {address}\r\nAccept: */*\r\nConnection: close\r\n",
        c.method, c.path
    );
    for (name, value) in &c.headers {
        writeln!(head, "{name}: {value}\r").unwrap();
    }
    if let Some(tag) = inm {
        writeln!(head, "If-None-Match: {tag}\r").unwrap();
    }
    let body = c.body.as_deref().unwrap_or_default();
    // as the client of the original: a POST says its length even when it has no body
    if c.body.is_some() || c.method == "POST" {
        writeln!(head, "Content-Length: {}\r", body.len()).unwrap();
    }
    head.push_str("\r\n");
    let mut request = head.into_bytes();
    request.extend_from_slice(body);
    exchange(c, address, &request)
}

/// One request written to the socket as it is, and the answer read until the relay closes it.
fn exchange(c: &Case, address: &str, request: &[u8]) -> Reply {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(BOUND)).unwrap();
    // a relay that refuses a body may close before all of it is written
    let _ = stream.write_all(request);
    let mut answer = vec![];
    let read = stream.read_to_end(&mut answer);
    let end = answer
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("{}: no answer from {address}: {read:?}", c.name));
    let (head, body) = answer.split_at(end);
    let head = String::from_utf8_lossy(head);
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .unwrap()
        .parse()
        .unwrap();
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    let mut chunked = false;
    for (name, value) in lines.filter_map(|l| l.split_once(':')) {
        let name = name.to_ascii_lowercase();
        chunked |= name == "transfer-encoding" && value.trim() == "chunked";
        if IGNORED_HEADERS.iter().any(|(h, _)| *h == name) {
            continue;
        }
        let value = value.trim();
        headers
            .entry(name)
            .and_modify(|old| {
                old.push_str(", ");
                old.push_str(value);
            })
            .or_insert_with(|| value.to_owned());
    }
    let body = &body[4..];
    Reply {
        status,
        headers,
        body: if chunked { joined(body) } else { body.to_vec() },
    }
}

/// The content of a chunked body.
fn joined(mut rest: &[u8]) -> Vec<u8> {
    let mut content = vec![];
    while let Some(line) = rest.windows(2).position(|w| w == b"\r\n") {
        let size = String::from_utf8_lossy(&rest[..line]);
        let size = usize::from_str_radix(size.split(';').next().unwrap().trim(), 16).unwrap();
        if size == 0 {
            break;
        }
        content.extend_from_slice(&rest[line + 2..line + 2 + size]);
        rest = &rest[line + 4 + size..];
    }
    content
}

fn fresh_tag(base: &str, c: &Case) -> String {
    let first = send(base, c, None);
    first.headers.get("etag").cloned().unwrap_or_default()
}

/// The answer to a bodiless request that carries `line`.
fn send_raw(base: &str, c: &Case, line: &[u8]) -> Reply {
    let address = base.strip_prefix("http://").unwrap();
    let mut request =
        format!("{} {} HTTP/1.1\r\nHost: {address}\r\n", c.method, c.path).into_bytes();
    request.extend_from_slice(line);
    request.extend_from_slice(b"\r\nConnection: close\r\n\r\n");
    exchange(c, address, &request)
}

/// One relay's answer to a case, with the tag it gave for the same request when the case sends `If-None-Match`.
fn ask(base: &str, c: &Case) -> Reply {
    if let Some(line) = c.raw_header {
        return send_raw(base, c, line);
    }
    let tag = match c.inm {
        Inm::No => None,
        Inm::Star => Some("*".to_owned()),
        Inm::Wrong => Some("\"not-the-tag\"".to_owned()),
        Inm::Fresh => Some(fresh_tag(base, c)),
        Inm::Around(before, after) => Some(format!("{before}{}{after}", fresh_tag(base, c))),
        Inm::Text(text) => Some(text.to_owned()),
        Inm::Unquoted => Some(fresh_tag(base, c).trim_matches('"').to_owned()),
        Inm::OfBody(body) => {
            let other = case(&c.name, c.method, &c.path);
            let other = Case {
                headers: c.headers.clone(),
                body: Some(body.as_bytes().to_vec()),
                ..other
            };
            Some(fresh_tag(base, &other))
        }
    };
    send(base, c, tag.as_deref())
}

fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64().to_bits() == y.as_f64().to_bits(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| y.get(k).is_some_and(|q| json_eq(p, q)))
        }
        _ => a == b,
    }
}

fn categories(go: &Reply, rs: &Reply) -> Vec<&'static str> {
    let mut out = vec![];
    if go.status != rs.status {
        out.push("status");
    }
    if go.headers != rs.headers {
        out.push("headers");
    }
    match (sr_json::parse(&go.body), sr_json::parse(&rs.body)) {
        (Ok(a), Ok(b)) => {
            if !json_eq(&a, &b) {
                out.push("body");
            } else if go.body != rs.body {
                out.push("bytes");
            }
        }
        _ => {
            if go.body != rs.body {
                out.push("body");
            }
        }
    }
    out
}

fn show(r: &Reply) -> String {
    let text = String::from_utf8_lossy(&r.body);
    let cut: String = text
        .chars()
        .take(400)
        .collect::<String>()
        .escape_debug()
        .to_string();
    format!("{} headers={:?} body={cut}", r.status, r.headers)
}

/// The Go relay, a container of this row, removed by its id on drop.
struct GoRelay(String);

impl GoRelay {
    fn start(dir: &std::path::Path, listen: &str) -> Self {
        let mount = format!("{}:/cfg:ro", dir.display());
        let out = Command::new("docker")
            .args([
                "run",
                "--label",
                "sr-bin-suite=1",
                "-d",
                "--network",
                "host",
                "-e",
                "DIFF_AK",
                "-e",
                "DIFF_SK",
                "-v",
                &mount,
                GO_RELAY_IMAGE,
                "--config",
                "/cfg/bootstrap.yaml",
                "--listen",
                listen,
            ])
            .env("DIFF_AK", WORD_B64)
            .env("DIFF_SK", WORD_B64)
            .output()
            .unwrap();
        let id = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        assert!(!id.is_empty(), "the Go relay container did not start");
        Self(id)
    }

    fn logs(&self) -> String {
        let out = Command::new("docker")
            .args(["logs", "--tail", "30", &self.0])
            .output()
            .unwrap();
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    }
}

impl Drop for GoRelay {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
    }
}

fn image_present() -> bool {
    let present = Command::new("docker")
        .args(["image", "inspect", GO_RELAY_IMAGE])
        .output()
        .is_ok_and(|o| o.status.success());
    if !present {
        eprintln!("skipped: the Go relay image is not in the local docker: {GO_RELAY_IMAGE}");
    }
    present
}

fn ready(base: &str) -> bool {
    let address = base.strip_prefix("http://").unwrap();
    TcpStream::connect(address).is_ok()
        && send(base, &case("ready", "GET", "/readyz"), None).status == 200
}

#[test]
fn the_go_relay_and_semaffore_answer_alike() {
    let (Some(emulator), Some(valkey_port)) = (s3_admin::emulator(), valkey::port(valkey::ADDRESS))
    else {
        return;
    };
    if !image_present() {
        return;
    }
    run(|handle| async move {
        let dir = TempDir::new();
        // the Go image runs as a non-root user: it must be able to read the bootstrap file
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        let store = valkey::Server::fresh(&handle, valkey_port).await;
        for (key, members) in [
            ("semaphore:segment:{beta}", ["alice", "carol"]),
            ("semaphore:segment:{staff}", ["bob", "dave"]),
        ] {
            store.cli(&["SADD", key, members[0], members[1]]).await;
        }
        let admin = s3_admin::Admin::new(&emulator, "diff");
        let tenant = decode(TENANT_B64);
        let set = format!(
            "name: diff\napiKeys: [{tenant}]\nflags:\n  - key: flags/main.yaml\nsegments:\n  - key: segs/segments.yaml\n"
        );
        admin.put("sets/diff.yaml", set.as_bytes());
        admin.put("flags/main.yaml", FLAGS.as_bytes());
        admin.put("segs/segments.yaml", SEGMENTS.as_bytes());
        for (index, (name, body)) in SINGLE_FILE_SETS.iter().enumerate() {
            let set = format!(
                "name: single-{index}\napiKeys: [{}]\nflags:\n  - key: single/{name}.yaml\n",
                single_file_key(index)
            );
            admin.put(&format!("sets/single-{index}.yaml"), set.as_bytes());
            admin.put(&format!("single/{name}.yaml"), body.as_bytes());
        }

        // one bootstrap file for both relays; only the listen address differs (`--listen` on the Go relay)
        let (rs_port, go_port) = (free_port(), free_port());
        let file = dir.path().join("bootstrap.yaml");
        let text = bootstrap(&emulator, &admin.bucket, valkey_port, rs_port);
        std::fs::write(&file, text).unwrap();
        std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o644))
            .unwrap();

        let go = GoRelay::start(dir.path(), &format!("127.0.0.1:{go_port}"));
        let rs = Relay::start(
            dir.path(),
            &[],
            &[
                ("SEMAPHORE_CONFIG", file.to_str().unwrap()),
                ("DIFF_AK", WORD_B64),
                ("DIFF_SK", WORD_B64),
            ],
        );
        let go_base = format!("http://127.0.0.1:{go_port}");
        let rs_base = format!("http://127.0.0.1:{rs_port}");
        assert!(until(|| ready(&go_base)), "go not ready: {}", go.logs());
        assert!(
            until(|| ready(&rs_base)),
            "relay not ready: {}",
            rs.output()
        );
        // warm-up: the snapshot segment loads off the request path
        let warm = case("warm", "POST", "/ofrep/v1/evaluate/flags/snap-flag")
            .key(&tenant)
            .json(r#"{"context":{"targetingKey":"alice"}}"#);
        for (who, base) in [("go", &go_base), ("relay", &rs_base)] {
            let loaded = until(|| {
                String::from_utf8_lossy(&send(base, &warm, None).body).contains("\"value\":true")
            });
            assert!(loaded, "{who} snapshot segment: {}", rs.output());
        }

        let cases = corpus();
        let (mut equal, mut known) = (0_usize, 0_usize);
        let mut unexpected = String::new();
        let mut table = String::new();
        let mut seen = vec![false; KNOWN_DIFFERENCES.len()];
        for c in &cases {
            let theirs = ask(&go_base, c);
            let ours = ask(&rs_base, c);
            let cats = categories(&theirs, &ours);
            let entry = KNOWN_DIFFERENCES
                .iter()
                .position(|(prefixes, _, _)| prefixes.iter().any(|p| c.name.starts_with(p)));
            let detail = format!(
                "case {}\n  go:        {}\n  semaffore: {}\n",
                c.name,
                show(&theirs),
                show(&ours)
            );
            match (cats.is_empty(), entry) {
                (true, None) => equal += 1,
                (true, Some(i)) => {
                    let _ = writeln!(
                        unexpected,
                        "KNOWN DIFFERENCE NOW MATCHES ({}): remove it from the table\n{detail}",
                        KNOWN_DIFFERENCES[i].0[0]
                    );
                }
                (false, None) => {
                    let _ = writeln!(unexpected, "DIFFERS in {cats:?}\n{detail}");
                }
                (false, Some(i)) => {
                    seen[i] = true;
                    if cats == KNOWN_DIFFERENCES[i].1 {
                        known += 1;
                        let _ = writeln!(table, "KNOWN {cats:?}\n{detail}");
                    } else {
                        let _ = writeln!(
                            unexpected,
                            "KNOWN DIFFERENCE CHANGED: expected {:?}, got {cats:?}\n{detail}",
                            KNOWN_DIFFERENCES[i].1
                        );
                    }
                }
            }
        }
        for (i, (prefixes, _, _)) in KNOWN_DIFFERENCES.iter().enumerate() {
            if !seen[i] {
                let _ = writeln!(
                    unexpected,
                    "known difference {prefixes:?} matched no differing case"
                );
            }
        }
        println!("{table}");
        println!(
            "differential: {} cases, {equal} equal, {known} known differences",
            cases.len()
        );
        if !unexpected.is_empty() {
            let relay_log = rs.output();
            let tail: Vec<&str> = relay_log.lines().rev().take(10).collect();
            panic!("{unexpected}\nsemaffore log tail: {tail:?}");
        }
    });
}
