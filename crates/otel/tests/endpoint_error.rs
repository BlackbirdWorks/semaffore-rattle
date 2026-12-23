//! A refused endpoint is never quoted in the error: it can carry a user name, a password or a token.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/run.rs"]
mod run;

use run::settings;
use sr_otel::{OtelTracer, RuntimeMetrics, Variables};

#[test]
fn an_unusable_endpoint_is_not_quoted() {
    let rows = [
        "http://probe-user:probe-pass@bad host/x?token=probe-token",
        "http://[bad/x?token=probe-token",
    ];
    for endpoint in rows {
        run::run(|env, _log| async move {
            let config = settings(Some(endpoint.to_owned()), Variables::default());
            let metrics = RuntimeMetrics::otlp(&config, &env).unwrap_err();
            let traces = OtelTracer::otlp(&config, &env).unwrap_err();
            let text = format!("{traces} {metrics}");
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
        let metrics = RuntimeMetrics::otlp(&config, &env).expect("metrics");
        assert_eq!(log.lines_with("is not a URL"), 2);
        // nothing listens at the default endpoint of a test machine, or something does: only the task's end matters
        let _ended = metrics.shutdown(std::time::Duration::from_secs(30)).await;
    });
}

#[test]
fn a_ca_certificate_that_is_no_pem_fails_the_build_with_its_own_words() {
    run::run(|env, _log| async move {
        let mut config = settings(
            Some("https://collector:4318".to_owned()),
            Variables::default(),
        );
        config.ca_pem = Some(b"not pem".to_vec());
        let error = OtelTracer::otlp(&config, &env).unwrap_err();
        assert_eq!(
            error.to_string(),
            "building the OTLP exporter: the CA certificate is not valid PEM"
        );
    });
}
