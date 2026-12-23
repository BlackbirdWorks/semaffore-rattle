//! The sampler of the traces: one resolution that the tracer runs and `/info` reports.
//!
//! The decision rules live in `sr-otlp`; this maps the setting of the file onto them.

use sr_config::Sampler;
use sr_otlp::sampler::SamplerChoice;

/// The sampler of the file, else of the variable; `None` when neither is set (the default one runs).
#[must_use]
pub fn resolve(
    file: Option<Sampler>,
    variable: Option<&str>,
    argument: Option<&str>,
) -> Option<SamplerChoice> {
    SamplerChoice::resolve(file.map(file_name), variable, argument)
}

const fn file_name(kind: Sampler) -> &'static str {
    match kind {
        Sampler::AlwaysOn => "always_on",
        Sampler::AlwaysOff => "always_off",
        Sampler::Traceidratio => "traceidratio",
        Sampler::ParentbasedAlwaysOn => "parentbased_always_on",
        Sampler::ParentbasedAlwaysOff => "parentbased_always_off",
        Sampler::ParentbasedTraceidratio => "parentbased_traceidratio",
    }
}
