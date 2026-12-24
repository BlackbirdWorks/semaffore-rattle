//! The HTTP surface: CORS, the answers for a wrong method, the ops port and its keys.
//!
//! Expectations follow semaphore `internal/relay/api` (`browserPolicy`, `cors_test.go`, `testdata/fixtures/open`).

use std::sync::Arc;
use std::time::Duration;

use semaffore::wire::from_bootstrap;
use sr_config::Bootstrap;
use sr_http::server::ops_router;
use sr_json::Value;
use sr_rt::Handle;

use crate::common::{free_port, run, wiring};
use crate::rig::{decode, prepare, standard_files, start, Rig, Served, TENANT};

type Headers = &'static [(&'static str, &'static str)];

struct CorsRow {
    name: String,
    method: &'static str,
    path: &'static str,
    headers: Headers,
    want_status: u16,
    want: Headers,
    want_absent: &'static [&'static str],
}

const ORIGIN: (&str, &str) = ("origin", "https://example.com");

fn row(
    name: &str,
    (method, path, headers): (&'static str, &'static str, Headers),
    want_status: u16,
    (want, want_absent): (Headers, &'static [&'static str]),
) -> CorsRow {
    CorsRow {
        name: name.to_owned(),
        method,
        path,
        headers,
        want_status,
        want,
        want_absent,
    }
}

const BULK: &str = "/ofrep/v1/evaluate/flags";

fn preflight_rows() -> Vec<CorsRow> {
    vec![
        row(
            "preflight, allowed",
            (
                "OPTIONS",
                BULK,
                &[
                    ORIGIN,
                    ("access-control-request-method", "POST"),
                    ("access-control-request-headers", "content-type,authorization"),
                ],
            ),
            204,
            (
                &[
                    ("access-control-allow-origin", "*"),
                    ("access-control-allow-methods", "GET, HEAD, PUT, PATCH, POST, DELETE"),
                    ("access-control-allow-headers", "content-type,authorization"),
                    (
                        "vary",
                        "Authorization, X-API-Key, Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
                    ),
                    ("x-content-type-options", "nosniff"),
                ],
                &["access-control-max-age", "access-control-allow-credentials"],
            ),
        ),
        row(
            "preflight without request headers, unknown path",
            (
                "OPTIONS",
                "/nope",
                &[ORIGIN, ("access-control-request-method", "GET")],
            ),
            204,
            (
                &[("access-control-allow-origin", "*")],
                &["access-control-allow-headers"],
            ),
        ),
        row(
            "preflight, method not in the list",
            (
                "OPTIONS",
                BULK,
                &[ORIGIN, ("access-control-request-method", "TRACE")],
            ),
            403,
            (
                &[],
                &["access-control-allow-origin", "access-control-allow-methods"],
            ),
        ),
        row(
            "preflight, header name is not a token",
            (
                "OPTIONS",
                BULK,
                &[
                    ORIGIN,
                    ("access-control-request-method", "POST"),
                    ("access-control-request-headers", "bad header"),
                ],
            ),
            403,
            (&[], &["access-control-allow-origin"]),
        ),
        row(
            "options without origin is no preflight",
            ("OPTIONS", BULK, &[]),
            404,
            (&[], &["access-control-allow-origin"]),
        ),
    ]
}

fn simple_rows() -> Vec<CorsRow> {
    vec![
        row(
            "simple request with origin",
            ("GET", "/nope", &[ORIGIN]),
            404,
            (
                &[
                    ("access-control-allow-origin", "*"),
                    ("access-control-expose-headers", "ETag, Retry-After"),
                    ("vary", "Authorization, X-API-Key, Origin"),
                ],
                &["access-control-allow-credentials"],
            ),
        ),
        row(
            "health with origin",
            ("GET", "/health", &[ORIGIN]),
            200,
            (
                &[("access-control-allow-origin", "*"), ("vary", "Origin")],
                &[],
            ),
        ),
        row(
            "no origin, no grant",
            ("GET", "/health", &[]),
            200,
            (
                &[],
                &[
                    "access-control-allow-origin",
                    "access-control-expose-headers",
                ],
            ),
        ),
    ]
}

const FULL_VARY: &str = "Authorization, X-API-Key, Origin";

/// `Vary: Origin` is on every answer the policy covers, with no `Origin`, an empty one or two of them (a cache must not
/// serve an answer made without the grant to a page that sent an origin): per route and per class of answer.
fn vary_rows() -> Vec<CorsRow> {
    const NO_GRANT: &[&str] = &["access-control-allow-origin"];
    let mut rows = Vec::new();
    for path in ["/health", "/livez", "/readyz", "/startupz"] {
        let origins: [(&str, Headers); 3] = [
            ("no origin", &[]),
            ("empty origin", &[("origin", "")]),
            (
                "two origins",
                &[ORIGIN, ("origin", "https://other.example")],
            ),
        ];
        for (name, headers) in origins {
            rows.push(row(
                &format!("{path}, {name}"),
                ("GET", path, headers),
                200,
                (&[("vary", "Origin")], NO_GRANT),
            ));
        }
        rows.push(row(
            &format!("{path}, wrong method"),
            ("DELETE", path, &[]),
            404,
            (&[("vary", "Origin")], NO_GRANT),
        ));
        rows.push(row(
            &format!("{path}, refused preflight"),
            (
                "OPTIONS",
                path,
                &[ORIGIN, ("access-control-request-method", "TRACE")],
            ),
            403,
            (
                &[(
                    "vary",
                    "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
                )],
                NO_GRANT,
            ),
        ));
    }
    rows.extend([
        row(
            "ofrep, 401 without an origin",
            ("POST", BULK, &[]),
            401,
            (&[("vary", FULL_VARY)], NO_GRANT),
        ),
        row(
            "404 without an origin",
            ("GET", "/nope", &[]),
            404,
            (&[("vary", FULL_VARY)], NO_GRANT),
        ),
        row(
            "empty origin is no origin",
            ("GET", "/nope", &[("origin", "")]),
            404,
            (
                &[("vary", FULL_VARY)],
                &[
                    "access-control-allow-origin",
                    "access-control-expose-headers",
                ],
            ),
        ),
        row(
            "empty request method is a plain OPTIONS with the grant",
            (
                "OPTIONS",
                BULK,
                &[ORIGIN, ("access-control-request-method", "")],
            ),
            404,
            (
                &[("access-control-allow-origin", "*"), ("vary", FULL_VARY)],
                &["access-control-allow-methods"],
            ),
        ),
    ]);
    rows
}

fn check(rig: &Rig, row: &CorsRow) {
    let headers: String = row
        .headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    let answer = rig.send(row.method, row.path, &headers, "");
    assert_eq!(answer.status, row.want_status, "{}", row.name);
    for (name, want) in row.want {
        assert_eq!(
            answer.header(name).as_deref(),
            Some(*want),
            "{}: {name}",
            row.name
        );
    }
    for name in row.want_absent {
        assert_eq!(answer.header(name), None, "{}: {name}", row.name);
    }
}

async fn standard(handle: &Handle) -> Rig {
    start(handle, &standard_files(), "").await
}

#[test]
fn vary_origin_is_on_every_answer_of_the_policy() {
    run(|handle| async move {
        let rig = standard(&handle).await;
        for row in vary_rows() {
            check(&rig, &row);
        }
        // 200 and 304 of a bulk evaluation, without an origin
        let headers = format!(
            "x-api-key: {}\r\ncontent-type: application/json\r\n",
            decode(TENANT)
        );
        let body = "{\"context\":{\"targetingKey\":\"u\"}}";
        let first = rig.send("POST", BULK, &headers, body);
        assert_eq!(first.status, 200);
        assert_eq!(first.header("vary").as_deref(), Some(FULL_VARY));
        let tag = first.header("etag").unwrap();
        let second = rig.send(
            "POST",
            BULK,
            &format!("{headers}if-none-match: {tag}\r\n"),
            body,
        );
        assert_eq!(second.status, 304);
        assert_eq!(second.header("vary").as_deref(), Some(FULL_VARY));
        rig.stop().await;
    });
}

#[test]
fn a_head_404_has_no_content_type_and_no_body_length() {
    run(|handle| async move {
        let rig = standard(&handle).await;
        for path in [BULK, "/nope"] {
            let answer = rig.send("HEAD", path, "", "");
            assert_eq!(answer.status, 404, "{path}");
            assert_eq!(answer.header("content-type"), None, "{path}");
            assert_ne!(
                answer.header("content-length").as_deref(),
                Some("24"),
                "{path}"
            );
            assert_eq!(answer.body, "", "{path}");
        }
        rig.stop().await;
    });
}

#[test]
fn cors_follows_the_go_policy() {
    run(|handle| async move {
        let rig = standard(&handle).await;
        for row in preflight_rows().into_iter().chain(simple_rows()) {
            check(&rig, &row);
        }
        rig.stop().await;
    });
}

#[test]
fn a_wrong_method_is_a_404_without_allow() {
    run(|handle| async move {
        let rows = [
            ("GET", BULK),
            ("GET", "/ofrep/v1/evaluate/flags/some-flag"),
            ("DELETE", "/health"),
            ("PUT", "/readyz"),
            ("POST", "/nope"),
        ];
        let rig = standard(&handle).await;
        for (method, path) in rows {
            let answer = rig.send(method, path, "", "");
            let name = format!("{method} {path}");
            assert_eq!(answer.status, 404, "{name}");
            assert_eq!(answer.header("allow"), None, "{name}");
            assert_eq!(
                answer.header("content-type").as_deref(),
                Some("application/json"),
                "{name}"
            );
            assert_eq!(answer.body, "{\"message\":\"Not Found\"}\n", "{name}");
        }
        rig.stop().await;
    });
}

#[test]
fn the_ops_port_serves_probes_and_info_and_the_main_port_no_info() {
    run(|handle| async move {
        let mut prepared = prepare(&handle, &standard_files(), "").await;
        let state = prepared.state();
        // semaphore reports the file system's time to the nanosecond, trailing zeros cut (`time.RFC3339Nano`)
        let written = std::time::UNIX_EPOCH + Duration::new(1_767_323_045, 123_456_700);
        for (name, _) in standard_files() {
            std::fs::File::options()
                .write(true)
                .open(prepared.dir.path().join(name))
                .unwrap()
                .set_modified(written)
                .unwrap();
        }
        prepared.loader.pass().await;
        let main = prepared.serve(&handle);
        let ops = Served::start(&handle, Arc::new(ops_router(state)));
        for (path, want_status, want_body) in [
            ("/health", 200, "{\"initialized\":true}\n"),
            ("/livez", 200, "{\"live\":true}"),
            ("/nope", 404, "{\"message\":\"Not Found\"}\n"),
            (BULK, 404, "{\"message\":\"Not Found\"}\n"),
        ] {
            let answer = ops.send("GET", path, "", "");
            assert_eq!(answer.status, want_status, "ops {path}");
            assert_eq!(answer.header("access-control-allow-origin"), None);
            assert_eq!(answer.body, want_body, "ops {path}");
        }
        // `/info`: the flag set names with the time they last changed, the lean shape of semaphore, no `Cache-Control`
        let answer = ops.send("GET", "/info", "", "");
        assert_eq!(answer.status, 200);
        assert_eq!(answer.header("cache-control"), None);
        let info = sr_json::parse(answer.body.as_bytes()).unwrap();
        assert_eq!(
            info.get("cacheRefresh").and_then(Value::as_str),
            Some("2026-01-02T03:04:05.1234567Z"),
            "{}",
            answer.body
        );
        assert!(
            info.get("flagsets")
                .and_then(Value::as_object)
                .is_some_and(|sets| !sets.is_empty() && sets.values().all(Value::is_string)),
            "{}",
            answer.body
        );
        // a page of another site is refused, also with a probe
        let refused = ops.send("GET", "/info", "sec-fetch-site: cross-site\r\n", "");
        assert_eq!(refused.status, 403);
        let same = ops.send("GET", "/info", "sec-fetch-site: same-origin\r\n", "");
        assert_eq!(same.status, 200);
        // the main port serves no /info
        assert_eq!(main.send("GET", "/info", "", "").status, 404);
        ops.stop().await;
        main.stop().await;
    });
}

const FLAG_CONNECTION: &str = "  fs: {type: file, path: .}\n";
/// A `flags:` section with one source on [`FLAG_CONNECTION`]: a file that serves no flags is refused.
const FLAG_SECTION: &str = "flags: {sources: [{connection: fs, key: a.json}]}\n";

#[test]
fn listeners_and_keys_are_refused_with_a_clear_message() {
    run(|handle| async move {
        let api_port = free_port();
        let ops_port = free_port();
        let base = format!(
            "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n"
        );
        let rows = [
            (
                "unix socket",
                "version: 2\nserver:\n  unixSocketPath: /run/s\n".to_owned(),
                "server.unixSocketPath",
            ),
            (
                "two api listeners",
                format!(
                    "{base}    - {{name: a, address: \"127.0.0.1:{api_port}\"}}\n    - {{name: b, role: api, address: \"127.0.0.2:{ops_port}\"}}\n"
                ),
                "the relay serves one api listener, server.listeners[0] is one",
            ),
            (
                "two ops listeners",
                format!(
                    "{base}    - {{name: a, role: ops, address: \"127.0.0.1:{api_port}\"}}\n    - {{name: b, role: ops, address: \"127.0.0.2:{ops_port}\"}}\n"
                ),
                "the relay serves one ops listener, server.listeners[0] is one",
            ),
            (
                "ops without address",
                format!("{base}    - {{name: a, role: ops}}\n"),
                "server.listeners[0].address: invalid value: expected host:port",
            ),
        ];
        let wiring = wiring(&handle);
        for (name, yaml, want) in rows {
            let outcome = match Bootstrap::from_yaml(&yaml) {
                Err(error) => error.to_string(),
                Ok(bootstrap) => from_bootstrap(&wiring, &bootstrap, &|_| None, None)
                    .await
                    .err()
                    .unwrap()
                    .to_string(),
            };
            assert!(outcome.contains(want), "{name}: {outcome}");
        }
        let ok = format!(
            "{base}    - {{name: a, address: \"127.0.0.1:{api_port}\"}}\n    - {{name: o, role: ops, address: \"127.0.0.1:{ops_port}\"}}\n"
        );
        let bootstrap = Bootstrap::from_yaml(&ok).unwrap();
        let parts = from_bootstrap(&wiring, &bootstrap, &|_| None, None)
            .await
            .unwrap();
        assert_eq!(
            parts.ops_address.as_deref(),
            Some(format!("127.0.0.1:{ops_port}").as_str())
        );
        let yaml = format!("version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}");
        let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
        let none = from_bootstrap(&wiring, &bootstrap, &|_| None, None)
            .await
            .unwrap();
        assert_eq!(none.ops_address, None);
    });
}
