//! An `https` collector: refused without its authority, reached with the CA bundle of the settings.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::panic
)]

#[path = "support/run.rs"]
mod run;
#[path = "../../../lib/httpclient/tests/support/mod.rs"]
mod server;

use std::time::Duration;

use run::{run, settings};
use server::{always, answer, certs, Harness};
use sr_core::trace::{Component, Tracer};
use sr_otel::{OtelTracer, Variables};

#[test]
fn an_https_collector_is_refused_without_its_authority_and_reached_with_it() {
    let harness = Harness::new();
    let made = certs("127.0.0.1");
    let collector = harness.tls_server(&made, always(answer("")));
    let port = collector.port;
    for (name, endpoint, ca, want) in [
        ("untrusted", "/base", None, "error=\"tls\""),
        (
            "trusted",
            "/base",
            Some(made.ca.clone()),
            "delivered its first batch",
        ),
        (
            "a query is not sent",
            "/base/?k=v",
            Some(made.ca.clone()),
            "delivered its first batch",
        ),
    ] {
        let url = format!("https://127.0.0.1:{port}{endpoint}");
        run(|env, log| async move {
            let mut config = settings(Some(url), Variables::default());
            config.ca_pem = ca;
            let tracer = OtelTracer::otlp(&config, &env).unwrap();
            drop(tracer.background(Component::FlagSource, "poll"));
            tracer.shutdown(Duration::from_secs(30)).await.unwrap();
            let text = log.text();
            assert!(text.contains(want), "{name}: {text}");
            assert!(!text.contains("127.0.0.1"), "{name}: {text}");
            assert!(!text.contains(&port.to_string()), "{name}: {text}");
        });
    }
    let targets: Vec<String> = collector.seen().into_iter().map(|s| s.target).collect();
    assert_eq!(targets, ["/base/v1/traces", "/base/v1/traces"]);
}
