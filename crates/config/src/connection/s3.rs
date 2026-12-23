//! The `s3` connection: its settings and every rule of the bootstrap file about them.

use std::collections::BTreeMap;

use super::Serves;
use crate::bootstrap::{
    checksum_mode, credentials as read_credentials, retry, timeouts, ChecksumMode, Credentials,
    Retry, Startup, Timeouts,
};
use crate::de::{self, missing, named, optional, read_struct, De, ReadError, Values};
use crate::error::ConfigError;
use crate::rules::{
    credentials, http_url, invalid, require, skip_only, SourceEntry, MAX_ATTEMPTS, MIN_ATTEMPTS,
};
use crate::value::Value;

/// An `s3` connection.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct S3Connection {
    /// Credentials.
    pub credentials: Option<Credentials>,
    /// Timeouts.
    pub timeouts: Option<Timeouts>,
    /// Retry.
    pub retry: Option<Retry>,
    /// More options of the AWS client, as semaphore documents them.
    pub client: BTreeMap<String, Value>,
    /// Endpoint override.
    pub endpoint: Option<String>,
    /// AWS region (required).
    pub region: String,
    /// CA bundle file.
    pub ca_bundle_file: Option<String>,
    /// Requests per second limit.
    pub max_requests_per_second: Option<i64>,
    /// Bucket.
    pub bucket: Option<String>,
    /// Request checksum calculation.
    pub request_checksum_calculation: Option<ChecksumMode>,
    /// Response checksum validation.
    pub response_checksum_validation: Option<ChecksumMode>,
    /// Path-style addressing.
    pub path_style: bool,
    /// Startup mode; only `skip` is taken (nothing to wait for).
    pub startup: Option<Startup>,
}

impl S3Connection {
    /// Flag and segments files are read from a bucket.
    pub(super) const SERVES: Serves = Serves { flags: true };

    /// The keys of the `client` block that are applied.
    const APPLIED_CLIENT: &'static [&'static str] = &["retryMode"];

    pub(super) fn check(&self, name: &str, errs: &mut Vec<ConfigError>) {
        let conn = self;
        let base = format!("connections.{name}");
        if let Some(cred) = &conn.credentials {
            credentials(&format!("{base}.credentials"), cred, errs);
        }
        http_url(
            &format!("{base}.endpoint"),
            conn.endpoint.as_deref().unwrap_or(""),
            errs,
        );
        require(
            format!("{base}.region"),
            !conn.region.trim().is_empty(),
            errs,
        );
        let attempts = conn.retry.and_then(|r| r.max_attempts);
        if attempts.is_some_and(|attempts| !(MIN_ATTEMPTS..=MAX_ATTEMPTS).contains(&attempts)) {
            errs.push(invalid(
                format!("{base}.retry.maxAttempts"),
                "invalid value: expected an integer from 1 to 20",
            ));
        }
    }

    pub(super) fn check_source(&self, entry: &SourceEntry<'_>, errs: &mut Vec<ConfigError>) {
        // independent checks: a missing bucket and a forbidden key are both reported (semaphore `validate_refs.go`)
        if self.bucket.as_deref().is_none_or(str::is_empty) {
            let SourceEntry {
                base, connection, ..
            } = *entry;
            errs.push(ConfigError::invalid(
                format!("{base}.connection"),
                format!("connection {connection:?} sets no bucket"),
            ));
        }
        entry.refuse_key(errs);
    }

    pub(super) const fn client_block(&self) -> (&BTreeMap<String, Value>, &'static [&'static str]) {
        (&self.client, Self::APPLIED_CLIENT)
    }
}

/// Read a [`S3Connection`].
pub(crate) fn s3_connection<D: De>(node: D) -> Result<S3Connection, ReadError> {
    let mut got_credentials = None;
    let mut got_timeouts = None;
    let mut got_retry = None;
    let mut got_client = None;
    let mut got_endpoint = None;
    let mut got_region = None;
    let mut got_ca_bundle_file = None;
    let mut got_max_requests_per_second = None;
    let mut got_bucket = None;
    let mut got_request_checksum_calculation = None;
    let mut got_response_checksum_validation = None;
    let mut got_path_style = None;
    let mut got_startup = None;
    read_struct(
        node,
        "S3Connection",
        &[
            ("credentials", false),
            ("timeouts", false),
            ("retry", false),
            ("client", true),
            ("endpoint", false),
            ("region", false),
            ("caBundleFile", false),
            ("maxRequestsPerSecond", false),
            ("bucket", false),
            ("requestChecksumCalculation", false),
            ("responseChecksumValidation", false),
            ("pathStyle", true),
            ("startup", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_credentials = Some(optional(value, read_credentials)?),
                1 => got_timeouts = Some(optional(value, timeouts)?),
                2 => got_retry = Some(optional(value, retry)?),
                3 => {
                    got_client = Some(
                        optional(value, |node| named(node, Values::Plain, de::value))?
                            .unwrap_or_default(),
                    )
                }
                4 => got_endpoint = Some(optional(value, D::string)?),
                5 => got_region = Some(value.string()?),
                6 => got_ca_bundle_file = Some(optional(value, D::string)?),
                7 => got_max_requests_per_second = Some(optional(value, D::int)?),
                8 => got_bucket = Some(optional(value, D::string)?),
                9 => got_request_checksum_calculation = Some(optional(value, checksum_mode)?),
                10 => got_response_checksum_validation = Some(optional(value, checksum_mode)?),
                11 => got_path_style = Some(optional(value, D::boolean)?.unwrap_or_default()),
                _ => got_startup = Some(skip_only(value)?),
            }
            Ok(())
        },
    )?;
    Ok(S3Connection {
        credentials: got_credentials.unwrap_or_default(),
        timeouts: got_timeouts.unwrap_or_default(),
        retry: got_retry.unwrap_or_default(),
        client: got_client.unwrap_or_default(),
        endpoint: got_endpoint.unwrap_or_default(),
        region: got_region.ok_or_else(|| missing("region"))?,
        ca_bundle_file: got_ca_bundle_file.unwrap_or_default(),
        max_requests_per_second: got_max_requests_per_second.unwrap_or_default(),
        bucket: got_bucket.unwrap_or_default(),
        request_checksum_calculation: got_request_checksum_calculation.unwrap_or_default(),
        response_checksum_validation: got_response_checksum_validation.unwrap_or_default(),
        path_style: got_path_style.unwrap_or_default(),
        startup: got_startup.unwrap_or_default(),
    })
}
