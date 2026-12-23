//! semaffore's `resource.rs` with `opentelemetry-resource-detectors` 0.13.1: what needs the system is passed in.
//! Command line arguments are never taken.

use crate::common::{Resource, Value};
use crate::env::{attribute_pairs, Variables};

const DEFAULT_SERVICE: &str = "semaffore";
const SERVICE_NAME: &str = "service.name";

/// What the caller found out about the process and its host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detected {
    sdk: Option<[String; 3]>,
    os: String,
    arch: String,
    host_id: Option<String>,
    host_name: Option<String>,
    container: Option<String>,
    process: Option<(i64, String)>,
    executable: Option<String>,
}

impl Detected {
    /// The operating system and architecture, which are always known.
    #[must_use]
    pub fn new(os: &str, arch: &str) -> Self {
        Self {
            sdk: None,
            os: os.to_owned(),
            arch: arch.to_owned(),
            host_id: None,
            host_name: None,
            container: None,
            process: None,
            executable: None,
        }
    }

    /// The `telemetry.sdk.*` identity: name, language and version.
    #[must_use]
    pub fn with_sdk(mut self, name: &str, language: &str, version: &str) -> Self {
        self.sdk = Some([name.to_owned(), language.to_owned(), version.to_owned()]);
        self
    }

    /// The machine id and the host name.
    #[must_use]
    pub fn with_host(mut self, id: Option<String>, name: Option<String>) -> Self {
        self.host_id = id;
        self.host_name = name;
        self
    }

    /// The container id.
    #[must_use]
    pub fn with_container(mut self, id: Option<String>) -> Self {
        self.container = id;
        self
    }

    /// The process id and the name of the language runtime.
    #[must_use]
    pub fn with_process(mut self, pid: u32, runtime: &str) -> Self {
        self.process = Some((i64::from(pid), runtime.to_owned()));
        self
    }

    /// The path of the executable.
    #[must_use]
    pub fn with_executable(mut self, path: &str) -> Self {
        self.executable = Some(path.to_owned());
        self
    }

    fn attributes(&self) -> Vec<(&'static str, Value)> {
        let text = |value: &str| Value::String(value.to_owned());
        let mut out = Vec::new();
        if let Some([name, language, version]) = &self.sdk {
            out.push(("telemetry.sdk.name", text(name)));
            out.push(("telemetry.sdk.language", text(language)));
            out.push(("telemetry.sdk.version", text(version)));
        }
        out.push(("os.type", text(&self.os)));
        out.extend(self.host_id.as_deref().map(|id| ("host.id", text(id))));
        out.push(("host.arch", text(&self.arch)));
        out.extend(
            self.host_name
                .as_deref()
                .map(|name| ("host.name", text(name))),
        );
        out.extend(
            self.container
                .as_deref()
                .map(|id| ("container.id", text(id))),
        );
        if let Some((pid, runtime)) = &self.process {
            out.push(("process.pid", Value::Int(*pid)));
            out.push(("process.runtime.name", text(runtime)));
        }
        if let Some(path) = &self.executable {
            let name = path.rsplit('/').next().filter(|name| !name.is_empty());
            out.extend(name.map(|name| ("process.executable.name", text(name))));
            out.push(("process.executable.path", text(path)));
        }
        out
    }
}

/// `OTEL_RESOURCE_ATTRIBUTES` pairs with percent-decoded values.
#[must_use]
pub fn parse_attributes(raw: &str) -> Vec<(String, String)> {
    attribute_pairs(raw)
}

/// The resource of the relay. Later wins: what was detected, the defaults, `OTEL_RESOURCE_ATTRIBUTES`,
/// `OTEL_SERVICE_NAME`, then the service name of the file.
#[must_use]
pub fn build(
    service: Option<&str>,
    version: &str,
    variables: &Variables,
    detected: &Detected,
) -> Resource {
    let mut resource = Resource::default();
    for (key, value) in detected.attributes() {
        resource.set(key, value);
    }
    resource.set(SERVICE_NAME, Value::String(DEFAULT_SERVICE.to_owned()));
    resource.set("service.version", Value::String(version.to_owned()));
    let attributes = variables
        .get("OTEL_RESOURCE_ATTRIBUTES")
        .map(parse_attributes)
        .unwrap_or_default();
    for (key, value) in attributes {
        if key != SERVICE_NAME || !value.is_empty() {
            resource.set(&key, Value::String(value));
        }
    }
    let named = [
        variables.get("OTEL_SERVICE_NAME"),
        service.filter(|name| !name.is_empty()),
    ];
    for name in named.into_iter().flatten() {
        resource.set(SERVICE_NAME, Value::String(name.to_owned()));
    }
    resource
}

fn is_container_id(candidate: &str) -> bool {
    (32..=64).contains(&candidate.len()) && candidate.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The container id of the first line of `/proc/self/cgroup` that has one.
#[must_use]
pub fn container_id_from_cgroup(content: &str) -> Option<&str> {
    content.lines().find_map(|line| {
        let segment = line.rsplit_once('/')?.1.trim();
        let candidate = segment.rsplit([':', '-']).next()?;
        let candidate = candidate.split('.').next()?;
        Some(candidate).filter(|id| is_container_id(id))
    })
}

/// The container id of the `/etc/hostname` mount in `/proc/self/mountinfo`.
#[must_use]
pub fn container_id_from_mountinfo(content: &str) -> Option<&str> {
    content.lines().find_map(|line| {
        let mut fields = line.split_once(" - ")?.0.split_whitespace();
        let root = fields.nth(3)?;
        if fields.next()? != "/etc/hostname" {
            return None;
        }
        let mut previous = "";
        root.split('/').find(|segment| {
            let found =
                matches!(previous, "containers" | "overlay-containers") && is_container_id(segment);
            previous = segment;
            found
        })
    })
}
