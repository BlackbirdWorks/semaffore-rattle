//! The resource of the relay: what the detectors of `opentelemetry-resource-detectors` 0.13.1 find, without command
//! line arguments, then the precedence of Go `initResource`. The merging lives in `sr-otlp`.

use std::path::Path;

use sr_otlp::common::Resource;
use sr_otlp::resource::{build, container_id_from_cgroup, container_id_from_mountinfo, Detected};

use crate::Variables;

/// The `telemetry.sdk.version` a collector sees from semaffore: its `opentelemetry_sdk` release.
const SDK_VERSION: &str = "0.33.1";

/// Parse `OTEL_RESOURCE_ATTRIBUTES` pairs, percent-decoding values.
#[must_use]
pub fn parse_resource_attributes(raw: &str) -> Vec<(String, String)> {
    sr_otlp::resource::parse_attributes(raw)
}

/// Build the relay's resource. Later wins: what was detected, the defaults, `OTEL_RESOURCE_ATTRIBUTES`,
/// `OTEL_SERVICE_NAME`, then `service_name` of the bootstrap file.
#[must_use]
pub fn build_resource(
    service_name: Option<&str>,
    version: &str,
    variables: &Variables,
) -> Resource {
    build(service_name, version, variables, &detect(Path::new("/")))
}

fn read(root: &Path, path: &str) -> Option<String> {
    std::fs::read_to_string(root.join(path)).ok()
}

fn detect(root: &Path) -> Detected {
    let machine_id = read(root, "etc/machine-id")
        .or_else(|| read(root, "var/lib/dbus/machine-id"))
        .map(|id| id.trim().to_owned());
    let host_name = read(root, "proc/sys/kernel/hostname")
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty());
    let cgroup = read(root, "proc/self/cgroup");
    let mountinfo = read(root, "proc/self/mountinfo");
    let container = cgroup
        .as_deref()
        .and_then(container_id_from_cgroup)
        .or_else(|| mountinfo.as_deref().and_then(container_id_from_mountinfo))
        .map(str::to_owned);
    let detected = Detected::new(std::env::consts::OS, std::env::consts::ARCH)
        .with_sdk("opentelemetry", "rust", SDK_VERSION)
        .with_host(machine_id, host_name)
        .with_container(container)
        .with_process(std::process::id(), "rustc");
    match std::fs::read_link(root.join("proc/self/exe")) {
        Ok(path) => detected.with_executable(&path.to_string_lossy()),
        Err(_) => detected,
    }
}
