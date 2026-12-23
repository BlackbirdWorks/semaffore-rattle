//! A refused endpoint is never quoted in the error: it can carry a user name, a password or a token.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/run.rs"]
mod run;

use run::settings;
use sr_otel::{OtelTracer, Variables};

#[test]
fn an_unusable_endpoint_is_not_quoted() {
    let rows = [
        "http://probe-user:probe-pass@bad host/x?token=probe-token",
        "http://[bad/x?token=probe-token",
    ];
    for endpoint in rows {
        run::run(|env, _log| async move {
            let config = settings(Some(endpoint.to_owned()), Variables::default());
            let text = OtelTracer::otlp(&config, &env).unwrap_err().to_string();
            for word in ["probe-user", "probe-pass", "probe-token", "bad host"] {
                assert!(!text.contains(word), "{endpoint}: {text}");
            }
        });
    }
}

/// semaphore accepts `host:port` at load and its HTTP exporter falls back to the default endpoint.
#[test]
fn a_host_port_endpoint_builds_with_the_default_endpoint() {
    run::run(|env, log| async move {
        let config = settings(Some("collector:4317".to_owned()), Variables::default());
        let tracer = OtelTracer::otlp(&config, &env);
        assert!(tracer.is_ok(), "traces");
        assert_eq!(log.lines_with("is not a URL"), 1);
    });
}
