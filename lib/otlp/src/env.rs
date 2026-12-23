//! The `OTEL_*` values: semaffore's `variables.rs` and the helpers of its `lib.rs`. Nothing here reads the process
//! environment; the caller hands the values in.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use crate::percent;

/// The variables [`Variables::read`] asks for.
pub const NAMES: [&str; 18] = [
    "OTEL_SDK_DISABLED",
    "OTEL_SERVICE_NAME",
    "OTEL_RESOURCE_ATTRIBUTES",
    "OTEL_PROPAGATORS",
    "OTEL_TRACES_EXPORTER",
    "OTEL_METRICS_EXPORTER",
    "OTEL_TRACES_SAMPLER",
    "OTEL_TRACES_SAMPLER_ARG",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TIMEOUT",
    "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
    "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT",
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
];

/// How long an export may take when no variable says.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// The values of the variables of [`NAMES`].
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Variables(BTreeMap<&'static str, String>);

/// A collector URL can carry a password or a token, so only the names are shown.
impl fmt::Debug for Variables {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Variables {
    /// Read the variables through `lookup`.
    #[must_use]
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Self {
        Self(
            NAMES
                .iter()
                .filter_map(|name| lookup(name).map(|value| (*name, value)))
                .collect(),
        )
    }

    /// The value of a variable; one that is set and empty counts as not set.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .filter(|value| !value.is_empty())
    }
}

/// One of the two signals that are exported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// Spans.
    Traces,
    /// Metrics.
    Metrics,
}

impl Signal {
    /// The path of the signal under a base endpoint.
    #[must_use]
    pub fn path(self) -> &'static str {
        match self {
            Self::Traces => "v1/traces",
            Self::Metrics => "v1/metrics",
        }
    }

    fn endpoint(self) -> &'static str {
        match self {
            Self::Traces => "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            Self::Metrics => "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
        }
    }

    fn exporter(self) -> &'static str {
        match self {
            Self::Traces => "OTEL_TRACES_EXPORTER",
            Self::Metrics => "OTEL_METRICS_EXPORTER",
        }
    }

    fn timeout(self) -> &'static str {
        match self {
            Self::Traces => "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
            Self::Metrics => "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT",
        }
    }

    fn headers(self) -> &'static str {
        match self {
            Self::Traces => "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
            Self::Metrics => "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
        }
    }
}

/// Whether a signal is exported; `file` is the endpoint of the bootstrap file.
#[must_use]
pub fn signal_enabled(file: Option<&str>, signal: Signal, variables: &Variables) -> bool {
    if variables
        .get("OTEL_SDK_DISABLED")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        return false;
    }
    let exporter = variables.get(signal.exporter());
    exporter != Some("none")
        && (file.is_some_and(|e| !e.is_empty())
            || variables.get("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
            || variables.get(signal.endpoint()).is_some()
            || exporter.is_some())
}

/// The export timeout: whole milliseconds, the signal's variable before the general one.
#[must_use]
pub fn timeout(signal: Signal, variables: &Variables) -> Duration {
    [
        variables.get(signal.timeout()),
        variables.get("OTEL_EXPORTER_OTLP_TIMEOUT"),
    ]
    .into_iter()
    .flatten()
    .filter_map(|text| text.trim().parse::<u64>().ok())
    .find(|millis| *millis > 0)
    .map_or(DEFAULT_TIMEOUT, Duration::from_millis)
}

fn pairs(raw: &str) -> impl Iterator<Item = (&str, &str)> {
    raw.split(',').filter_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        Some((key.trim(), value.trim())).filter(|(key, _)| !key.is_empty())
    })
}

/// `key=value,key2=value2` as written; later entries of a key win.
#[must_use]
pub fn parse_headers(raw: &str) -> BTreeMap<String, String> {
    pairs(raw)
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

/// The headers of an export request. `Debug` shows the names only.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Headers(BTreeMap<String, String>);

impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Headers {
    /// The names, sorted.
    #[must_use]
    pub fn names(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }

    /// Name and value, sorted by name.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }
}

/// The SDK's `url_decode`: an escape takes the next two characters, and any failure keeps the text as it was.
fn sdk_decode(value: &str) -> Option<String> {
    let mut out = String::with_capacity(value.len());
    let mut pending = Vec::new();
    let mut chars = value.chars();
    loop {
        let next = chars.next();
        if next == Some('%') {
            let digits: String = [chars.next()?, chars.next()?].into_iter().collect();
            pending.push(u8::from_str_radix(&digits, 16).ok()?);
            continue;
        }
        out.push_str(std::str::from_utf8(&pending).ok()?);
        pending.clear();
        match next {
            Some(c) => out.push(c),
            None => return Some(out),
        }
    }
}

/// The headers that go on the wire for a signal. The signal's variable replaces the general one. semaffore hands the
/// SDK the pairs as written and the SDK reads the variable once more, percent-decoded, over them.
#[must_use]
pub fn export_headers(signal: Signal, variables: &Variables) -> Headers {
    let Some(raw) = variables
        .get(signal.headers())
        .or_else(|| variables.get("OTEL_EXPORTER_OTLP_HEADERS"))
    else {
        return Headers::default();
    };
    let mut headers = parse_headers(raw);
    for (key, value) in pairs(raw) {
        let value = sdk_decode(value).unwrap_or_else(|| value.to_owned());
        if !value.is_empty() {
            headers.insert(key.to_owned(), value);
        }
    }
    Headers(headers)
}

fn without_query(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or_default()
}

/// A base endpoint with the signal path; the query and the fragment are not sent.
#[must_use]
pub fn signal_url(base: &str, path: &str) -> String {
    format!("{}/{path}", without_query(base).trim_end_matches('/'))
}

/// The file's endpoint when the HTTP exporter can use it; the binary warns when a set one is not.
#[must_use]
pub fn usable_endpoint(endpoint: Option<&str>) -> Option<&str> {
    endpoint.filter(|url| url.contains("://"))
}

/// The URL that a signal is posted to; `None` leaves the default of the exporter.
#[must_use]
pub fn signal_endpoint(
    file: Option<&str>,
    signal: Signal,
    variables: &Variables,
) -> Option<String> {
    if let Some(base) = usable_endpoint(file) {
        return Some(signal_url(base, signal.path()));
    }
    if let Some(own) = usable_endpoint(variables.get(signal.endpoint())) {
        let url = without_query(own);
        // a URL with no path part posts to the root
        let has_path = url
            .split_once("://")
            .is_some_and(|(_, rest)| rest.contains('/'));
        return Some(if has_path {
            url.to_owned()
        } else {
            format!("{url}/")
        });
    }
    usable_endpoint(variables.get("OTEL_EXPORTER_OTLP_ENDPOINT"))
        .map(|base| signal_url(base, signal.path()))
}

/// Percent-decode, replacing what is not UTF-8.
pub(crate) fn decode_lossy(text: &str) -> String {
    String::from_utf8_lossy(&percent::decode(text)).into_owned()
}

pub(crate) fn attribute_pairs(raw: &str) -> Vec<(String, String)> {
    pairs(raw)
        .map(|(k, v)| (k.to_owned(), decode_lossy(v)))
        .collect()
}
