//! semaffore's `sampler.rs`, with the decision rules of `opentelemetry_sdk` 0.33.1 (`trace/sampler.rs`).

use crate::span::TraceId;

const DEFAULT: &str = "parentbased_always_on";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    AlwaysOn,
    AlwaysOff,
    Ratio(f64),
}

/// The sampler that runs, and what `/info` says of it.
#[derive(Debug, Clone, PartialEq)]
pub struct SamplerChoice {
    root: Kind,
    parent_based: bool,
    name: String,
    source: &'static str,
    configured: Option<String>,
}

/// `parentbased_always_on`, which runs when nothing is set.
impl Default for SamplerChoice {
    fn default() -> Self {
        Self {
            root: Kind::AlwaysOn,
            parent_based: true,
            name: DEFAULT.to_owned(),
            source: "default",
            configured: None,
        }
    }
}

impl SamplerChoice {
    /// The sampler of the file, else of the variable; `None` when neither is set.
    #[must_use]
    pub fn resolve(
        file: Option<&str>,
        variable: Option<&str>,
        argument: Option<&str>,
    ) -> Option<Self> {
        let (written, source) = match file {
            Some(name) => (name, "bootstrap"),
            None => (variable.filter(|name| !name.is_empty())?, "environment"),
        };
        let argument = argument.unwrap_or("").trim();
        let name = written.trim().to_ascii_lowercase();
        let parent_based = name.starts_with("parentbased_");
        let (root, taken) = match name.strip_prefix("parentbased_").unwrap_or(&name) {
            "always_on" => (Kind::AlwaysOn, true),
            "always_off" => (Kind::AlwaysOff, true),
            "traceidratio" => {
                let (ratio, taken) = ratio_of(argument);
                (Kind::Ratio(ratio), taken)
            }
            _ => {
                return Some(Self {
                    source,
                    configured: Some(written.to_owned()),
                    ..Self::default()
                });
            }
        };
        let shown = match root {
            Kind::Ratio(ratio) => format!("{name}({})", shortest(ratio)),
            Kind::AlwaysOn | Kind::AlwaysOff => name,
        };
        Some(Self {
            root,
            parent_based,
            name: shown,
            source,
            configured: (!taken).then(|| format!("{written}({argument})")),
        })
    }

    /// The sampler as it runs, for example `parentbased_traceidratio(0.3)`.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `bootstrap`, `environment` or `default`.
    #[must_use]
    pub fn source(&self) -> &'static str {
        self.source
    }

    /// The setting as it was written, when the sampler did not take it as it is.
    #[must_use]
    pub fn configured(&self) -> Option<&str> {
        self.configured.as_deref()
    }

    /// Whether a new span is sampled; `parent` is the sampled flag of a valid parent.
    #[must_use]
    pub fn samples(&self, parent: Option<bool>, trace: TraceId) -> bool {
        match parent.filter(|_| self.parent_based) {
            Some(sampled) => sampled,
            None => match self.root {
                Kind::AlwaysOn => true,
                Kind::AlwaysOff => false,
                Kind::Ratio(ratio) => by_ratio(ratio, trace),
            },
        }
    }
}

/// The SDK's rule: the low eight bytes, halved, are under `ratio * 2^63`.
fn by_ratio(ratio: f64, trace: TraceId) -> bool {
    if ratio >= 1.0 {
        return true;
    }
    // the SDK truncates with `as`; the value is from 0 to below 2^63
    let bound = (ratio.max(0.0) * 9_223_372_036_854_775_808.0) as u64;
    let low = u128::from_be_bytes(trace.bytes()) & u128::from(u64::MAX);
    u64::try_from(low >> 1).is_ok_and(|random| random < bound)
}

fn ratio_of(argument: &str) -> (f64, bool) {
    if argument.is_empty() {
        return (1.0, true);
    }
    match argument.parse::<f64>() {
        Ok(ratio) if (0.0..=1.0).contains(&ratio) => (ratio, true),
        Ok(_) | Err(_) => (1.0, false),
    }
}

/// The shortest text of a ratio, as Go `FormatFloat(v, 'g', -1, 64)` writes it.
fn shortest(ratio: f64) -> String {
    if ratio != 0.0 && ratio < 1e-4 {
        let text = format!("{ratio:e}");
        if let Some((mantissa, digits)) = text.split_once("e-") {
            return format!("{mantissa}e-{digits:0>2}");
        }
        return text;
    }
    ratio.to_string()
}
