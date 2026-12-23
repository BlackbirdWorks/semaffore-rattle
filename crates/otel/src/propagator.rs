//! Trace context propagators from `OTEL_PROPAGATORS`, matching Go `autoprop`. The formats live in `sr-otlp`.

use sr_log::{Logger, Value};
use sr_otlp::propagation::Propagators;

const TARGET: &str = "semaffore_otel::propagator";

/// Build the composite propagator named by `OTEL_PROPAGATORS`; unsupported names are logged and skipped.
#[must_use]
pub fn build_propagator(spec: Option<&str>, log: &Logger) -> Propagators {
    let propagators = Propagators::from_spec(spec);
    for name in propagators.unknown() {
        log.at(TARGET).warn(
            "unsupported OTEL_PROPAGATORS entry ignored",
            &[("propagator", Value::display(name))],
        );
    }
    propagators
}

/// The sorted, deduplicated header field names of [`build_propagator`].
#[must_use]
pub fn propagator_fields(spec: Option<&str>) -> Vec<String> {
    Propagators::from_spec(spec)
        .fields()
        .into_iter()
        .map(str::to_owned)
        .collect()
}
