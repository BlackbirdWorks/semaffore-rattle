//! The whole relay (bootstrap, wiring, loader, routes) over a Valkey connection whose address is a replica with no
//! primary, for example the local endpoint of a Global Datastore secondary. Needs `SR_VALKEY_ADDR` and, for the
//! replica rows, `SR_VALKEY_REPLICA` (see `common/valkey.rs`).

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

#[path = "common/mod.rs"]
mod common;
#[allow(dead_code)]
#[path = "relay/rig.rs"]
mod rig;
#[path = "common/valkey.rs"]
mod valkey;

use std::sync::Arc;

use sr_config::Layout;
use sr_core::segments::default_key;
use sr_core::trace::SharedTracer;
use sr_otel::{InMemorySpanExporter, OtelTracer, Settings, Variables};
use sr_otlp::trace::{SpanKind, Status};

use common::{run, tracer_env};
use valkey::{eventually, port, Relay, Server, Setup, ADDRESS, FIXTURE_AT, REPLICA};

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

/// A relay whose flag set holds a lookup segment on the Valkey at `port`, as a bootstrap for a primary writes it: one
/// address, no read-only setting.
fn lookup_setup(port: u16) -> Setup<'static> {
    Setup {
        files: vec![
            (
                "flagsets/s.yaml",
                "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n".to_owned(),
            ),
            ("flags.yaml", FLAGS.to_owned()),
            (
                "segs.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n".to_owned(),
            ),
        ],
        connections: format!(
            "v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 2s}}"
        ),
        more: String::new(),
        at: FIXTURE_AT,
    }
}

fn beta() -> String {
    default_key("", "beta", Layout::Set)
}

#[test]
fn the_whole_relay_serves_segments_from_a_replica_only_endpoint() {
    let (Some(primary), Some(replica)) = (port(ADDRESS), port(REPLICA)) else {
        return;
    };
    run(|handle| async move {
        let primary = Server::fresh(&handle, primary).await;
        let copy = Server::at(&handle, replica);
        primary.cli(&["SADD", &beta(), "alice"]).await;
        primary.cli(&["SET", "marker", "1"]).await;
        let synced = eventually(|| async { copy.cli(&["GET", "marker"]).await == "1" }).await;
        assert!(synced, "replica did not sync");
        let relay = Relay::start(&handle, lookup_setup(replica)).await;
        let store = Arc::clone(&relay.stores["v"]);
        assert_eq!(relay.main.send("GET", "/readyz", "", "").status, 200);
        for (user, want) in [("alice", "A"), ("bob", "B")] {
            let body = format!(r#"{{"context":{{"userId":"{user}"}}}}"#);
            let answer = relay.post("/ofrep/v1/evaluate/flags/gated", "", &body);
            assert_eq!(answer.status, 200, "{user}");
            assert!(
                answer.body.contains(&format!(r#""value":"{want}""#)),
                "{user}: {}",
                answer.body
            );
        }
        // the look for a primary goes on beside the start, so the relay learns that the endpoint is read-only after
        // the wiring: the store says so once the look has ended
        let learned = eventually(|| async { store.read_only() }).await;
        assert!(
            learned,
            "the relay never learned that the endpoint is read-only"
        );
        drop(store);
        relay.stop().await;
    });
}

/// The tree of one single and one bulk evaluation over the real Valkey adapter: the client span of the call is a child
/// of `segmentLookups`, named after what was sent (`MULTI` ... `EXEC`).
#[test]
fn the_real_valkey_adapter_has_its_client_span_under_the_lookup_span() {
    let Some(port) = port(ADDRESS) else {
        return;
    };
    run(|handle| async move {
        let server = Server::fresh(&handle, port).await;
        server.cli(&["SADD", &beta(), "alice"]).await;
        let exporter = Arc::new(InMemorySpanExporter::default());
        let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
            &Settings::from_bootstrap(None, "test", Variables::default()),
            &tracer_env(&handle),
            Arc::<InMemorySpanExporter>::clone(&exporter),
        ));
        let relay = Relay::traced(&handle, lookup_setup(port), Some(tracer)).await;
        // a member the LRU has not seen asks the store again
        for (path, user, lookups_parent) in [
            ("/ofrep/v1/evaluate/flags/gated", "alice", "flagEvaluation"),
            ("/ofrep/v1/evaluate/flags", "carol", "AllFlagsState"),
        ] {
            let before = exporter.finished_spans().len();
            let body = format!(r#"{{"context":{{"userId":"{user}"}}}}"#);
            assert_eq!(relay.post(path, "", &body).status, 200, "{path}");
            let ended = eventually(|| async {
                exporter.finished_spans()[before..]
                    .iter()
                    .any(|span| matches!(span.kind, SpanKind::Server))
            })
            .await;
            assert!(ended, "{path}: no server span");
            let spans = exporter.finished_spans().split_off(before);
            let find = |name: &str| spans.iter().find(|span| span.name == name).unwrap();
            let lookups = find("segmentLookups");
            assert_eq!(
                Some(find(lookups_parent).context.span_id()),
                lookups.parent.map(|(id, _)| id),
                "{path}"
            );
            let client = spans
                .iter()
                .find(|span| matches!(span.kind, SpanKind::Client))
                .unwrap_or_else(|| panic!("{path}: no client span"));
            assert_eq!(
                client.parent.map(|(id, _)| id),
                Some(lookups.context.span_id()),
                "{path}"
            );
            assert_eq!(client.name, "MULTI SMISMEMBER EXEC", "{path}");
            let attribute = |key: &str| {
                client
                    .attributes
                    .iter()
                    .find(|pair| pair.key() == key)
                    .map(|pair| match pair.value() {
                        sr_otlp::common::Value::String(text) => text.clone(),
                        other => format!("{other:?}"),
                    })
            };
            assert_eq!(attribute("db.system").as_deref(), Some("valkey"));
            assert_eq!(
                attribute("db.operation").as_deref(),
                Some("MULTI SMISMEMBER EXEC")
            );
            assert!(attribute("db.stmt_size").is_some());
            assert_eq!(client.status, Status::Ok, "{path}");
            // the id of the row is in no name, attribute or event
            for span in &spans {
                let text = format!("{span:?}");
                assert!(!text.contains(user), "{path}: {} leaks {user}", span.name);
            }
        }
        relay.stop().await;
    });
}
