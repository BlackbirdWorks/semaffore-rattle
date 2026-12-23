//! An attribute that costs work to build is built only while the span records.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::{run, tracer_env};
use sr_config::Sampler;
use sr_core::trace::{Attr, Component, SharedTracer, SpanKind};
use sr_otel::{InMemorySpanExporter, OtelTracer, Settings, Variables};

#[test]
fn a_lazy_attribute_is_built_only_while_the_span_records() {
    let cases = [
        ("sampled", Sampler::AlwaysOn, true),
        ("dropped by the sampler", Sampler::AlwaysOff, false),
    ];
    run(|handle| async move {
        for (name, sampler, want) in cases {
            let mut settings = Settings::from_bootstrap(None, "test", Variables::default());
            settings.sampler = Some(sampler);
            let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
                &settings,
                &tracer_env(&handle),
                Arc::new(InMemorySpanExporter::default()),
            ));
            let root = tracer.background(Component::FlagSource, "poll");
            let mut child = root.trace().child("work", SpanKind::Internal);
            let mut built = false;
            child.set_with("probe", || {
                built = true;
                Attr::Int(1)
            });
            assert_eq!(built, want, "{name}: built");
            assert_eq!(child.is_on(), want, "{name}: recording");
        }
    });
}
