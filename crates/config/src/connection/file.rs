//! The `file` connection: its settings and every rule of the bootstrap file about them.

use super::Serves;
use crate::bootstrap::Startup;
use crate::de::{optional, read_struct, De, ReadError};
use crate::error::ConfigError;
use crate::rules::{filled, require, skip_only};

/// A `file` connection: a directory that holds the flag set objects (semaphore `FileConnection`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FileConnection {
    /// Requests per second limit.
    pub max_requests_per_second: Option<i64>,
    /// Root directory; object keys are resolved below it and cannot leave it.
    pub path: Option<String>,
    /// Startup mode; only `skip` is taken (nothing to wait for).
    pub startup: Option<Startup>,
}

impl FileConnection {
    /// Flag and segments files are read from a directory.
    pub(super) const SERVES: Serves = Serves { flags: true };

    pub(super) fn check(&self, name: &str, errs: &mut Vec<ConfigError>) {
        let conn = self;
        require(
            format!("connections.{name}.path"),
            filled(conn.path.as_deref()),
            errs,
        );
    }
}

/// Read a [`FileConnection`].
pub(crate) fn file_connection<D: De>(node: D) -> Result<FileConnection, ReadError> {
    let mut got_max_requests_per_second = None;
    let mut got_path = None;
    let mut got_startup = None;
    read_struct(
        node,
        "FileConnection",
        &[
            ("maxRequestsPerSecond", false),
            ("path", false),
            ("startup", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_max_requests_per_second = Some(optional(value, D::int)?),
                1 => got_path = Some(optional(value, D::string)?),
                _ => got_startup = Some(skip_only(value)?),
            }
            Ok(())
        },
    )?;
    Ok(FileConnection {
        max_requests_per_second: got_max_requests_per_second.unwrap_or_default(),
        path: got_path.unwrap_or_default(),
        startup: got_startup.unwrap_or_default(),
    })
}
