//! The readers of the types of the bootstrap file, with the accepted keys, defaults and error texts of semaffore.

use std::collections::BTreeMap;

use super::{
    AdminKey, Auth, Bootstrap, ChecksumMode, ConfigSync, Credentials, CredentialsKind,
    DefaultFlagSet, Evaluation, EvaluationEndpoints, Exporter, ExporterKind, ExporterRetry,
    FlagEntry, FlagSetSource, FlagSets, Listener, LogFormat, LogLevel, Logging, LruSettings,
    Metrics, Normalize, Observability, OnExhausted, Ops, OverflowPolicy, Pipelining, Pprof,
    Protocol, RedisFlagFile, Retry, Role, Sampler, Secret, SegmentResolver, SegmentTuning,
    Segments, SelfSigned, Server, Shutdown, SpanAttributes, Startup, StoreRetry, StoreSentinel,
    StoreTls, Timeouts, Tls, Tracing, ValkeyTimeouts,
};
use crate::apikey::api_key;
use crate::connection::connection;
use crate::de::{
    self, content, entries, list, missing, named, optional, read_enum, read_struct, strict_string,
    Content, De, ReadError, Values,
};
use crate::ignored::{IgnoredKey, Unread};
use crate::rules::{
    strict_opt_string, strict_size, strict_string_list, strict_string_map, truncating_opt_i32,
};
use crate::scalar::{delay_or_zero, duration};
use crate::value::Value;

/// Exporters of a kind with no adapter are left out whole: their keys are not modelled here.
fn served_exporters<D: De>(node: D) -> Result<BTreeMap<String, Exporter>, ReadError> {
    let all = match node.option()? {
        None => BTreeMap::new(),
        Some(node) => {
            let map = node.map(Values::Plain)?;
            // a key of any type is its text, as `yaml.v3` gives it to a map with string keys
            entries(node, map, Values::Plain, |_, value| {
                value.any_keyed(de::value)
            })?
        }
    };
    all.into_iter()
        .filter(|(_, entry)| !IgnoredKey::unserved_exporter(entry))
        .map(|(name, entry)| match exporter(&entry) {
            Ok(exporter) => Ok((name, exporter)),
            Err(error) => Err(ReadError::text(format!("exporters.{name}: {error}"))),
        })
        .collect()
}

/// `evaluation.contextEnrichment`: a top-level key is any scalar, and an entry with a null key is checked and left out,
/// as `yaml.v3` leaves it out of a map with string keys.
fn enrichment<D: De>(node: D) -> Result<BTreeMap<String, Value>, ReadError> {
    named(node, Values::Enrichment, de::value)
}

fn admin_key<D: De>(node: D) -> Result<AdminKey, ReadError> {
    let buffered = content(node)?;
    let plain = match &buffered {
        Content::Str(text) => Some(AdminKey::Plain(text.clone())),
        _ => None,
    };
    plain
        .or_else(|| secret(&buffered).ok().map(AdminKey::Secret))
        .ok_or_else(|| ReadError::text("data did not match any variant of untagged enum AdminKey"))
}

/// Read a [`Secret`].
pub(crate) fn secret<D: De>(node: D) -> Result<Secret, ReadError> {
    let mut got_from_env = None;
    let mut got_from_env_b64 = None;
    let mut got_from_file = None;
    read_struct(
        node,
        "Secret",
        &[
            ("fromEnv", false),
            ("fromEnvB64", false),
            ("fromFile", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_from_env = Some(optional(value, D::string)?),
                1 => got_from_env_b64 = Some(optional(value, D::string)?),
                _ => got_from_file = Some(optional(value, D::string)?),
            }
            Ok(())
        },
    )?;
    Ok(Secret {
        from_env: got_from_env.unwrap_or_default(),
        from_env_b64: got_from_env_b64.unwrap_or_default(),
        from_file: got_from_file.unwrap_or_default(),
    })
}

/// Read a [`Auth`].
pub(crate) fn auth<D: De>(node: D) -> Result<Auth, ReadError> {
    let mut got_admin_keys = None;
    read_struct(node, "Auth", &[("adminKeys", true)], true, |_, value| {
        got_admin_keys = Some(optional(value, |node| list(node, admin_key))?.unwrap_or_default());
        Ok(())
    })?;
    Ok(Auth {
        admin_keys: got_admin_keys.unwrap_or_default(),
    })
}

/// Read a [`Evaluation`].
pub(crate) fn evaluation<D: De>(node: D) -> Result<Evaluation, ReadError> {
    let mut got_context_enrichment = None;
    let mut got_environment = None;
    let mut got_disable_semaphore_metadata = None;
    read_struct(
        node,
        "Evaluation",
        &[
            ("contextEnrichment", true),
            ("environment", true),
            ("disableSemaphoreMetadata", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_context_enrichment = Some(enrichment(value)?),
                1 => got_environment = Some(strict_opt_string(value)?),
                _ => {
                    got_disable_semaphore_metadata =
                        Some(optional(value, D::boolean)?.unwrap_or_default())
                }
            }
            Ok(())
        },
    )?;
    Ok(Evaluation {
        context_enrichment: got_context_enrichment.unwrap_or_default(),
        environment: got_environment.unwrap_or_default(),
        disable_semaphore_metadata: got_disable_semaphore_metadata.unwrap_or_default(),
    })
}

/// Read a [`Credentials`].
pub(crate) fn credentials<D: De>(node: D) -> Result<Credentials, ReadError> {
    let mut got_kind = None;
    let mut got_role_arn = None;
    let mut got_session_name = None;
    let mut got_external_id = None;
    let mut got_token_file = None;
    let mut got_sts_endpoint = None;
    let mut got_access_key_id = None;
    let mut got_secret_access_key = None;
    let mut got_session_token = None;
    read_struct(
        node,
        "Credentials",
        &[
            ("type", false),
            ("roleArn", false),
            ("sessionName", false),
            ("externalId", false),
            ("tokenFile", false),
            ("stsEndpoint", false),
            ("accessKeyId", false),
            ("secretAccessKey", false),
            ("sessionToken", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_kind = Some(optional(value, credentials_kind)?),
                1 => got_role_arn = Some(optional(value, D::string)?),
                2 => got_session_name = Some(optional(value, D::string)?),
                3 => got_external_id = Some(optional(value, secret)?),
                4 => got_token_file = Some(optional(value, D::string)?),
                5 => got_sts_endpoint = Some(optional(value, D::string)?),
                6 => got_access_key_id = Some(optional(value, secret)?),
                7 => got_secret_access_key = Some(optional(value, secret)?),
                _ => got_session_token = Some(optional(value, secret)?),
            }
            Ok(())
        },
    )?;
    Ok(Credentials {
        kind: got_kind.unwrap_or_default(),
        role_arn: got_role_arn.unwrap_or_default(),
        session_name: got_session_name.unwrap_or_default(),
        external_id: got_external_id.unwrap_or_default(),
        token_file: got_token_file.unwrap_or_default(),
        sts_endpoint: got_sts_endpoint.unwrap_or_default(),
        access_key_id: got_access_key_id.unwrap_or_default(),
        secret_access_key: got_secret_access_key.unwrap_or_default(),
        session_token: got_session_token.unwrap_or_default(),
    })
}

/// Read a [`Timeouts`].
pub(crate) fn timeouts<D: De>(node: D) -> Result<Timeouts, ReadError> {
    let mut got_connect = None;
    let mut got_request = None;
    read_struct(
        node,
        "Timeouts",
        &[("connect", false), ("request", false)],
        true,
        |at, value| {
            match at {
                0 => got_connect = Some(optional(value, duration)?),
                _ => got_request = Some(optional(value, duration)?),
            }
            Ok(())
        },
    )?;
    Ok(Timeouts {
        connect: got_connect.unwrap_or_default(),
        request: got_request.unwrap_or_default(),
    })
}

/// Read a [`Retry`].
pub(crate) fn retry<D: De>(node: D) -> Result<Retry, ReadError> {
    let mut got_max_attempts = None;
    let mut got_max_backoff = None;
    read_struct(
        node,
        "Retry",
        &[("maxAttempts", false), ("maxBackoff", false)],
        true,
        |at, value| {
            match at {
                0 => got_max_attempts = Some(optional(value, D::int)?),
                _ => got_max_backoff = Some(optional(value, duration)?),
            }
            Ok(())
        },
    )?;
    Ok(Retry {
        max_attempts: got_max_attempts.unwrap_or_default(),
        max_backoff: got_max_backoff.unwrap_or_default(),
    })
}

/// Read a [`StoreTls`].
pub(crate) fn store_tls<D: De>(node: D) -> Result<StoreTls, ReadError> {
    let mut got_server_name = None;
    let mut got_ca_bundle_file = None;
    let mut got_enable = None;
    read_struct(
        node,
        "StoreTls",
        &[
            ("serverName", false),
            ("caBundleFile", false),
            ("enable", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_server_name = Some(optional(value, D::string)?),
                1 => got_ca_bundle_file = Some(optional(value, D::string)?),
                _ => got_enable = Some(value.boolean()?),
            }
            Ok(())
        },
    )?;
    Ok(StoreTls {
        server_name: got_server_name.unwrap_or_default(),
        ca_bundle_file: got_ca_bundle_file.unwrap_or_default(),
        enable: got_enable.unwrap_or_default(),
    })
}

/// Read a [`ValkeyTimeouts`].
pub(crate) fn valkey_timeouts<D: De>(node: D) -> Result<ValkeyTimeouts, ReadError> {
    let mut got_connect = None;
    let mut got_io = None;
    read_struct(
        node,
        "ValkeyTimeouts",
        &[("connect", false), ("io", false)],
        true,
        |at, value| {
            match at {
                0 => got_connect = Some(optional(value, duration)?),
                _ => got_io = Some(optional(value, duration)?),
            }
            Ok(())
        },
    )?;
    Ok(ValkeyTimeouts {
        connect: got_connect.unwrap_or_default(),
        io: got_io.unwrap_or_default(),
    })
}

/// Read a [`StoreRetry`].
pub(crate) fn store_retry<D: De>(node: D) -> Result<StoreRetry, ReadError> {
    let mut got_attempts = None;
    let mut got_backoff = None;
    read_struct(
        node,
        "StoreRetry",
        &[("attempts", false), ("backoff", false)],
        true,
        |at, value| {
            match at {
                0 => got_attempts = Some(optional(value, D::int)?),
                _ => got_backoff = Some(optional(value, duration)?),
            }
            Ok(())
        },
    )?;
    Ok(StoreRetry {
        attempts: got_attempts.unwrap_or_default(),
        backoff: got_backoff.unwrap_or_default(),
    })
}

/// Read a [`StoreSentinel`].
pub(crate) fn store_sentinel<D: De>(node: D) -> Result<StoreSentinel, ReadError> {
    let mut got_addresses = None;
    let mut got_master_name = None;
    let mut got_username = None;
    let mut got_password = None;
    read_struct(
        node,
        "StoreSentinel",
        &[
            ("addresses", false),
            ("masterName", false),
            ("username", false),
            ("password", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_addresses = Some(list(value, D::string)?),
                1 => got_master_name = Some(value.string()?),
                2 => got_username = Some(optional(value, D::string)?),
                _ => got_password = Some(optional(value, secret)?),
            }
            Ok(())
        },
    )?;
    Ok(StoreSentinel {
        addresses: got_addresses.ok_or_else(|| missing("addresses"))?,
        master_name: got_master_name.ok_or_else(|| missing("masterName"))?,
        username: got_username.unwrap_or_default(),
        password: got_password.unwrap_or_default(),
    })
}

/// Read a [`RedisFlagFile`].
pub(crate) fn redis_flag_file<D: De>(node: D) -> Result<RedisFlagFile, ReadError> {
    let mut got_key = None;
    let mut got_prefix = None;
    read_struct(
        node,
        "RedisFlagFile",
        &[("key", false), ("prefix", false)],
        true,
        |at, value| {
            match at {
                0 => got_key = Some(value.string()?),
                _ => got_prefix = Some(optional(value, D::string)?),
            }
            Ok(())
        },
    )?;
    Ok(RedisFlagFile {
        key: got_key.ok_or_else(|| missing("key"))?,
        prefix: got_prefix.unwrap_or_default(),
    })
}

/// Read a [`FlagEntry`].
pub(crate) fn flag_entry<D: De>(node: D) -> Result<FlagEntry, ReadError> {
    let mut got_connection = None;
    let mut got_key = None;
    let mut got_prefix = None;
    read_struct(
        node,
        "FlagEntry",
        &[("connection", false), ("key", false), ("prefix", true)],
        true,
        |at, value| {
            match at {
                0 => got_connection = Some(value.string()?),
                1 => got_key = Some(optional(value, D::string)?),
                _ => got_prefix = Some(strict_opt_string(value)?),
            }
            Ok(())
        },
    )?;
    Ok(FlagEntry {
        connection: got_connection.ok_or_else(|| missing("connection"))?,
        key: got_key.unwrap_or_default(),
        prefix: got_prefix.unwrap_or_default(),
    })
}

/// Read a [`DefaultFlagSet`].
pub(crate) fn default_flag_set<D: De>(node: D) -> Result<DefaultFlagSet, ReadError> {
    let mut got_sources = None;
    let mut got_segments = None;
    let mut got_api_keys = None;
    read_struct(
        node,
        "DefaultFlagSet",
        &[("sources", false), ("segments", true), ("apiKeys", true)],
        true,
        |at, value| {
            match at {
                0 => got_sources = Some(list(value, flag_entry)?),
                1 => {
                    got_segments =
                        Some(optional(value, |node| list(node, flag_entry))?.unwrap_or_default())
                }
                _ => {
                    got_api_keys =
                        Some(optional(value, |node| list(node, api_key))?.unwrap_or_default())
                }
            }
            Ok(())
        },
    )?;
    Ok(DefaultFlagSet {
        sources: got_sources.ok_or_else(|| missing("sources"))?,
        segments: got_segments.unwrap_or_default(),
        api_keys: got_api_keys.unwrap_or_default(),
    })
}

/// Read a [`FlagSetSource`].
pub(crate) fn flag_set_source<D: De>(node: D) -> Result<FlagSetSource, ReadError> {
    let mut got_connection = None;
    let mut got_prefix = None;
    let mut got_key = None;
    read_struct(
        node,
        "FlagSetSource",
        &[("connection", false), ("prefix", true), ("key", false)],
        true,
        |at, value| {
            match at {
                0 => got_connection = Some(value.string()?),
                1 => got_prefix = Some(strict_opt_string(value)?),
                _ => got_key = Some(optional(value, D::string)?),
            }
            Ok(())
        },
    )?;
    Ok(FlagSetSource {
        connection: got_connection.ok_or_else(|| missing("connection"))?,
        prefix: got_prefix.unwrap_or_default(),
        key: got_key.unwrap_or_default(),
    })
}

/// Read a [`FlagSets`].
pub(crate) fn flag_sets<D: De>(node: D) -> Result<FlagSets, ReadError> {
    let mut got_poll_interval = None;
    let mut got_jitter = None;
    let mut got_max_objects = None;
    let mut got_event_accelerator = None;
    let mut got_sources = None;
    read_struct(
        node,
        "FlagSets",
        &[
            ("pollInterval", false),
            ("jitter", false),
            ("maxObjects", false),
            ("eventAccelerator", true),
            ("sources", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_poll_interval = Some(optional(value, duration)?),
                1 => got_jitter = Some(optional(value, D::float)?),
                2 => got_max_objects = Some(optional(value, D::int)?),
                3 => {
                    got_event_accelerator = Some({
                        value.ignored();
                        Unread
                    })
                }
                _ => {
                    got_sources = Some(
                        optional(value, |node| list(node, flag_set_source))?.unwrap_or_default(),
                    )
                }
            }
            Ok(())
        },
    )?;
    Ok(FlagSets {
        poll_interval: got_poll_interval.unwrap_or_default(),
        jitter: got_jitter.unwrap_or_default(),
        max_objects: got_max_objects.unwrap_or_default(),
        event_accelerator: got_event_accelerator.unwrap_or_default(),
        sources: got_sources.unwrap_or_default(),
    })
}

/// Read a [`LruSettings`].
pub(crate) fn lru_settings<D: De>(node: D) -> Result<LruSettings, ReadError> {
    let mut got_max_entries = None;
    let mut got_shards = None;
    let mut got_ttl = None;
    let mut got_negative_ttl = None;
    read_struct(
        node,
        "LruSettings",
        &[
            ("maxEntries", false),
            ("shards", false),
            ("ttl", false),
            ("negativeTtl", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_max_entries = Some(optional(value, D::int)?),
                1 => got_shards = Some(optional(value, D::int)?),
                2 => got_ttl = Some(optional(value, duration)?),
                _ => got_negative_ttl = Some(optional(value, duration)?),
            }
            Ok(())
        },
    )?;
    Ok(LruSettings {
        max_entries: got_max_entries.unwrap_or_default(),
        shards: got_shards.unwrap_or_default(),
        ttl: got_ttl.unwrap_or_default(),
        negative_ttl: got_negative_ttl.unwrap_or_default(),
    })
}

/// Read a [`SegmentTuning`].
pub(crate) fn segment_tuning<D: De>(node: D) -> Result<SegmentTuning, ReadError> {
    let mut got_breaker_cooldown = None;
    let mut got_breaker_failures = None;
    let mut got_no_breaker = None;
    let mut got_normalize = None;
    read_struct(
        node,
        "SegmentTuning",
        &[
            ("breakerCooldown", false),
            ("breakerFailures", false),
            ("noBreaker", true),
            ("normalize", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_breaker_cooldown = Some(optional(value, duration)?),
                1 => got_breaker_failures = Some(optional(value, D::int)?),
                2 => got_no_breaker = Some(optional(value, D::boolean)?.unwrap_or_default()),
                _ => got_normalize = Some(optional(value, normalize)?),
            }
            Ok(())
        },
    )?;
    Ok(SegmentTuning {
        breaker_cooldown: got_breaker_cooldown.unwrap_or_default(),
        breaker_failures: got_breaker_failures.unwrap_or_default(),
        no_breaker: got_no_breaker.unwrap_or_default(),
        normalize: got_normalize.unwrap_or_default(),
    })
}

/// Read a [`SegmentResolver`].
pub(crate) fn segment_resolver<D: De>(node: D) -> Result<SegmentResolver, ReadError> {
    let mut got_call_timeout = None;
    let mut got_shutdown_grace = None;
    let mut got_max_overdue = None;
    let mut got_max_id_bytes = None;
    let mut got_default = None;
    read_struct(
        node,
        "SegmentResolver",
        &[
            ("callTimeout", false),
            ("shutdownGrace", false),
            ("maxOverdue", false),
            ("maxIdBytes", false),
            ("default", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_call_timeout = Some(optional(value, duration)?),
                1 => got_shutdown_grace = Some(optional(value, duration)?),
                2 => got_max_overdue = Some(optional(value, D::int)?),
                3 => got_max_id_bytes = Some(optional(value, D::int)?),
                _ => got_default = Some(optional(value, segment_tuning)?),
            }
            Ok(())
        },
    )?;
    Ok(SegmentResolver {
        call_timeout: got_call_timeout.unwrap_or_default(),
        shutdown_grace: got_shutdown_grace.unwrap_or_default(),
        max_overdue: got_max_overdue.unwrap_or_default(),
        max_id_bytes: got_max_id_bytes.unwrap_or_default(),
        default: got_default.unwrap_or_default(),
    })
}

/// Read a [`Segments`].
pub(crate) fn segments<D: De>(node: D) -> Result<Segments, ReadError> {
    let mut got_wait_for_stores = None;
    let mut got_lru = None;
    let mut got_resolver = None;
    read_struct(
        node,
        "Segments",
        &[
            ("waitForStores", false),
            ("lru", false),
            ("resolver", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_wait_for_stores = Some(optional(value, D::boolean)?),
                1 => got_lru = Some(optional(value, lru_settings)?),
                _ => got_resolver = Some(optional(value, segment_resolver)?),
            }
            Ok(())
        },
    )?;
    Ok(Segments {
        wait_for_stores: got_wait_for_stores.unwrap_or_default(),
        lru: got_lru.unwrap_or_default(),
        resolver: got_resolver.unwrap_or_default(),
    })
}

/// Read a [`SelfSigned`].
pub(crate) fn self_signed<D: De>(node: D) -> Result<SelfSigned, ReadError> {
    let mut got_hosts = None;
    read_struct(node, "SelfSigned", &[("hosts", true)], true, |_, value| {
        got_hosts = Some(strict_string_list(value)?);
        Ok(())
    })?;
    Ok(SelfSigned {
        hosts: got_hosts.unwrap_or_default(),
    })
}

/// Read a [`Tls`].
pub(crate) fn tls<D: De>(node: D) -> Result<Tls, ReadError> {
    let mut got_self_signed = None;
    let mut got_cert_file = None;
    let mut got_key_file = None;
    let mut got_min_version = None;
    let mut got_cert = None;
    let mut got_key = None;
    read_struct(
        node,
        "Tls",
        &[
            ("selfSigned", false),
            ("certFile", true),
            ("keyFile", true),
            ("minVersion", false),
            ("cert", false),
            ("key", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_self_signed = Some(optional(value, self_signed)?),
                1 => got_cert_file = Some(strict_opt_string(value)?),
                2 => got_key_file = Some(strict_opt_string(value)?),
                3 => got_min_version = Some(optional(value, D::string)?),
                4 => got_cert = Some(optional(value, secret)?),
                _ => got_key = Some(optional(value, secret)?),
            }
            Ok(())
        },
    )?;
    Ok(Tls {
        self_signed: got_self_signed.unwrap_or_default(),
        cert_file: got_cert_file.unwrap_or_default(),
        key_file: got_key_file.unwrap_or_default(),
        min_version: got_min_version.unwrap_or_default(),
        cert: got_cert.unwrap_or_default(),
        key: got_key.unwrap_or_default(),
    })
}

/// Read a [`Listener`].
pub(crate) fn listener<D: De>(node: D) -> Result<Listener, ReadError> {
    let mut got_tls = None;
    let mut got_name = None;
    let mut got_address = None;
    let mut got_role = None;
    let mut got_protocols = None;
    read_struct(
        node,
        "Listener",
        &[
            ("tls", false),
            ("name", true),
            ("address", false),
            ("role", false),
            ("protocols", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_tls = Some(optional(value, tls)?),
                1 => got_name = Some(strict_string(value)?),
                2 => got_address = Some(optional(value, D::string)?),
                3 => got_role = Some(optional(value, role)?),
                _ => {
                    got_protocols =
                        Some(optional(value, |node| list(node, protocol))?.unwrap_or_default())
                }
            }
            Ok(())
        },
    )?;
    Ok(Listener {
        tls: got_tls.unwrap_or_default(),
        name: got_name.unwrap_or_default(),
        address: got_address.unwrap_or_default(),
        role: got_role.unwrap_or_default(),
        protocols: got_protocols.unwrap_or_default(),
    })
}

/// Read a [`Shutdown`].
pub(crate) fn shutdown<D: De>(node: D) -> Result<Shutdown, ReadError> {
    let mut got_drain_delay = None;
    let mut got_timeout = None;
    read_struct(
        node,
        "Shutdown",
        &[("drainDelay", false), ("timeout", false)],
        true,
        |at, value| {
            match at {
                0 => got_drain_delay = Some(optional(value, delay_or_zero)?),
                _ => got_timeout = Some(optional(value, duration)?),
            }
            Ok(())
        },
    )?;
    Ok(Shutdown {
        drain_delay: got_drain_delay.unwrap_or_default(),
        timeout: got_timeout.unwrap_or_default(),
    })
}

/// Read a [`Pprof`].
pub(crate) fn pprof<D: De>(node: D) -> Result<Pprof, ReadError> {
    let mut got_enabled = None;
    read_struct(node, "Pprof", &[("enabled", true)], true, |_, value| {
        got_enabled = Some(value.boolean()?);
        Ok(())
    })?;
    Ok(Pprof {
        enabled: got_enabled.unwrap_or_default(),
    })
}

/// Read a [`Ops`].
pub(crate) fn ops<D: De>(node: D) -> Result<Ops, ReadError> {
    let mut got_pprof = None;
    read_struct(node, "Ops", &[("pprof", false)], true, |_, value| {
        got_pprof = Some(optional(value, pprof)?);
        Ok(())
    })?;
    Ok(Ops {
        pprof: got_pprof.unwrap_or_default(),
    })
}

/// Read a [`EvaluationEndpoints`].
pub(crate) fn evaluation_endpoints<D: De>(node: D) -> Result<EvaluationEndpoints, ReadError> {
    let mut got_max_body_size = None;
    read_struct(
        node,
        "EvaluationEndpoints",
        &[("maxBodySize", true)],
        true,
        |_, value| {
            got_max_body_size = Some(strict_size(value)?);
            Ok(())
        },
    )?;
    Ok(EvaluationEndpoints {
        max_body_size: got_max_body_size.unwrap_or_default(),
    })
}

/// Read a [`ConfigSync`].
pub(crate) fn config_sync<D: De>(node: D) -> Result<ConfigSync, ReadError> {
    let mut got_min_interval = None;
    read_struct(
        node,
        "ConfigSync",
        &[("minInterval", false)],
        true,
        |_, value| {
            got_min_interval = Some(optional(value, duration)?);
            Ok(())
        },
    )?;
    Ok(ConfigSync {
        min_interval: got_min_interval.unwrap_or_default(),
    })
}

/// Read a [`Server`].
pub(crate) fn server<D: De>(node: D) -> Result<Server, ReadError> {
    let mut got_in_process_evaluation = None;
    let mut got_streams = None;
    let mut got_ofrep_event_stream = None;
    let mut got_validate_flags = None;
    let mut got_collector = None;
    let mut got_unix_socket_path = None;
    let mut got_unix_socket_mode = None;
    let mut got_listeners = None;
    let mut got_shutdown = None;
    let mut got_ops = None;
    let mut got_evaluation = None;
    let mut got_config_sync = None;
    let mut got_allow_context_date_time = None;
    let mut got_version_header = None;
    let mut got_hide_banner = None;
    read_struct(
        node,
        "Server",
        &[
            ("inProcessEvaluation", true),
            ("streams", true),
            ("ofrepEventStream", true),
            ("validateFlags", true),
            ("collector", true),
            ("unixSocketPath", false),
            ("unixSocketMode", false),
            ("listeners", true),
            ("shutdown", false),
            ("ops", false),
            ("evaluation", false),
            ("configSync", false),
            ("allowContextDateTime", false),
            ("versionHeader", false),
            ("hideBanner", true),
        ],
        true,
        |at, value| {
            match at {
                0 => {
                    got_in_process_evaluation = Some({
                        value.ignored();
                        Unread
                    })
                }
                1 => {
                    got_streams = Some({
                        value.ignored();
                        Unread
                    })
                }
                2 => {
                    got_ofrep_event_stream = Some({
                        value.ignored();
                        Unread
                    })
                }
                3 => {
                    got_validate_flags = Some({
                        value.ignored();
                        Unread
                    })
                }
                4 => {
                    got_collector = Some({
                        value.ignored();
                        Unread
                    })
                }
                5 => got_unix_socket_path = Some(optional(value, D::string)?),
                6 => got_unix_socket_mode = Some(optional(value, D::string)?),
                7 => {
                    got_listeners =
                        Some(optional(value, |node| list(node, listener))?.unwrap_or_default())
                }
                8 => got_shutdown = Some(optional(value, shutdown)?),
                9 => got_ops = Some(optional(value, ops)?),
                10 => got_evaluation = Some(optional(value, evaluation_endpoints)?),
                11 => got_config_sync = Some(optional(value, config_sync)?),
                12 => got_allow_context_date_time = Some(optional(value, D::boolean)?),
                13 => got_version_header = Some(optional(value, D::boolean)?),
                _ => got_hide_banner = Some(optional(value, D::boolean)?.unwrap_or_default()),
            }
            Ok(())
        },
    )?;
    Ok(Server {
        in_process_evaluation: got_in_process_evaluation.unwrap_or_default(),
        streams: got_streams.unwrap_or_default(),
        ofrep_event_stream: got_ofrep_event_stream.unwrap_or_default(),
        validate_flags: got_validate_flags.unwrap_or_default(),
        collector: got_collector.unwrap_or_default(),
        unix_socket_path: got_unix_socket_path.unwrap_or_default(),
        unix_socket_mode: got_unix_socket_mode.unwrap_or_default(),
        listeners: got_listeners.unwrap_or_default(),
        shutdown: got_shutdown.unwrap_or_default(),
        ops: got_ops.unwrap_or_default(),
        evaluation: got_evaluation.unwrap_or_default(),
        config_sync: got_config_sync.unwrap_or_default(),
        allow_context_date_time: got_allow_context_date_time.unwrap_or_default(),
        version_header: got_version_header.unwrap_or_default(),
        hide_banner: got_hide_banner.unwrap_or_default(),
    })
}

/// Read a [`Logging`].
pub(crate) fn logging<D: De>(node: D) -> Result<Logging, ReadError> {
    let mut got_level = None;
    let mut got_format = None;
    read_struct(
        node,
        "Logging",
        &[("level", false), ("format", false)],
        true,
        |at, value| {
            match at {
                0 => got_level = Some(optional(value, log_level)?),
                _ => got_format = Some(optional(value, log_format)?),
            }
            Ok(())
        },
    )?;
    Ok(Logging {
        level: got_level.unwrap_or_default(),
        format: got_format.unwrap_or_default(),
    })
}

/// Read a [`Metrics`].
pub(crate) fn metrics<D: De>(node: D) -> Result<Metrics, ReadError> {
    let mut got_enabled = None;
    let mut got_legacy_names = None;
    let mut got_per_flag_labels = None;
    let mut got_per_segment_labels = None;
    let mut got_max_segment_labels = None;
    read_struct(
        node,
        "Metrics",
        &[
            ("enabled", false),
            ("legacyNames", true),
            ("perFlagLabels", true),
            ("perSegmentLabels", true),
            ("maxSegmentLabels", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_enabled = Some(optional(value, D::boolean)?),
                1 => got_legacy_names = Some(optional(value, D::boolean)?.unwrap_or_default()),
                2 => got_per_flag_labels = Some(optional(value, D::boolean)?.unwrap_or_default()),
                3 => {
                    got_per_segment_labels = Some(optional(value, D::boolean)?.unwrap_or_default())
                }
                _ => got_max_segment_labels = Some(truncating_opt_i32(value)?),
            }
            Ok(())
        },
    )?;
    Ok(Metrics {
        enabled: got_enabled.unwrap_or_default(),
        legacy_names: got_legacy_names.unwrap_or_default(),
        per_flag_labels: got_per_flag_labels.unwrap_or_default(),
        per_segment_labels: got_per_segment_labels.unwrap_or_default(),
        max_segment_labels: got_max_segment_labels.unwrap_or_default(),
    })
}

/// Read a [`SpanAttributes`].
pub(crate) fn span_attributes<D: De>(node: D) -> Result<SpanAttributes, ReadError> {
    let mut got_request_headers = None;
    let mut got_flag_metadata = None;
    let mut got_refused_headers = None;
    read_struct(
        node,
        "SpanAttributes",
        &[
            ("requestHeaders", true),
            ("flagMetadata", true),
            ("refusedHeaders", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_request_headers = Some(list(value, D::string)?),
                1 => got_flag_metadata = Some(list(value, D::string)?),
                _ => got_refused_headers = Some(list(value, D::string)?),
            }
            Ok(())
        },
    )?;
    Ok(SpanAttributes {
        request_headers: got_request_headers.unwrap_or_default(),
        flag_metadata: got_flag_metadata.unwrap_or_default(),
        refused_headers: got_refused_headers.unwrap_or_default(),
    })
}

/// Read a [`Tracing`].
pub(crate) fn tracing<D: De>(node: D) -> Result<Tracing, ReadError> {
    let mut got_otlp_endpoint = None;
    let mut got_service_name = None;
    let mut got_sampler = None;
    let mut got_skip_paths = None;
    let mut got_span_attributes = None;
    let mut got_trusted_caller = None;
    read_struct(
        node,
        "Tracing",
        &[
            ("otlpEndpoint", false),
            ("serviceName", true),
            ("sampler", false),
            ("skipPaths", true),
            ("spanAttributes", false),
            ("trustedCaller", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_otlp_endpoint = Some(optional(value, D::string)?),
                1 => got_service_name = Some(strict_opt_string(value)?),
                2 => got_sampler = Some(optional(value, sampler)?),
                3 => {
                    got_skip_paths =
                        Some(optional(value, |node| list(node, D::string))?.unwrap_or_default())
                }
                4 => got_span_attributes = Some(optional(value, span_attributes)?),
                _ => got_trusted_caller = Some(optional(value, D::boolean)?.unwrap_or_default()),
            }
            Ok(())
        },
    )?;
    Ok(Tracing {
        otlp_endpoint: got_otlp_endpoint.unwrap_or_default(),
        service_name: got_service_name.unwrap_or_default(),
        sampler: got_sampler.unwrap_or_default(),
        skip_paths: got_skip_paths.unwrap_or_default(),
        span_attributes: got_span_attributes.unwrap_or_default(),
        trusted_caller: got_trusted_caller.unwrap_or_default(),
    })
}

/// Read a [`Observability`].
pub(crate) fn observability<D: De>(node: D) -> Result<Observability, ReadError> {
    let mut got_logging = None;
    let mut got_metrics = None;
    let mut got_tracing = None;
    read_struct(
        node,
        "Observability",
        &[("logging", false), ("metrics", false), ("tracing", false)],
        true,
        |at, value| {
            match at {
                0 => got_logging = Some(optional(value, logging)?),
                1 => got_metrics = Some(optional(value, metrics)?),
                _ => got_tracing = Some(optional(value, tracing)?),
            }
            Ok(())
        },
    )?;
    Ok(Observability {
        logging: got_logging.unwrap_or_default(),
        metrics: got_metrics.unwrap_or_default(),
        tracing: got_tracing.unwrap_or_default(),
    })
}

/// Read a [`ExporterRetry`].
pub(crate) fn exporter_retry<D: De>(node: D) -> Result<ExporterRetry, ReadError> {
    let mut got_max_attempts = None;
    let mut got_initial_backoff = None;
    let mut got_max_backoff = None;
    let mut got_max_elapsed = None;
    let mut got_on_exhausted = None;
    read_struct(
        node,
        "ExporterRetry",
        &[
            ("maxAttempts", false),
            ("initialBackoff", false),
            ("maxBackoff", false),
            ("maxElapsed", false),
            ("onExhausted", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_max_attempts = Some(optional(value, D::int)?),
                1 => got_initial_backoff = Some(optional(value, duration)?),
                2 => got_max_backoff = Some(optional(value, duration)?),
                3 => got_max_elapsed = Some(optional(value, duration)?),
                _ => got_on_exhausted = Some(optional(value, on_exhausted)?),
            }
            Ok(())
        },
    )?;
    Ok(ExporterRetry {
        max_attempts: got_max_attempts.unwrap_or_default(),
        initial_backoff: got_initial_backoff.unwrap_or_default(),
        max_backoff: got_max_backoff.unwrap_or_default(),
        max_elapsed: got_max_elapsed.unwrap_or_default(),
        on_exhausted: got_on_exhausted.unwrap_or_default(),
    })
}

/// Read a [`Exporter`].
pub(crate) fn exporter<D: De>(node: D) -> Result<Exporter, ReadError> {
    let mut got_kind = None;
    let mut got_connection = None;
    let mut got_read_connection = None;
    let mut got_meta = None;
    let mut got_key_prefix = None;
    let mut got_event_type = None;
    let mut got_flush_interval = None;
    let mut got_max_event_in_memory = None;
    let mut got_retry = None;
    let mut got_max_bytes = None;
    let mut got_block_timeout = None;
    let mut got_drain_timeout = None;
    let mut got_overflow_policy = None;
    let mut got_hourly_retention = None;
    let mut got_daily_retention = None;
    let mut got_last_used_retention = None;
    let mut got_hourly_buckets = None;
    let mut got_daily_buckets = None;
    let mut got_roll_up = None;
    read_struct(
        node,
        "Exporter",
        &[
            ("kind", false),
            ("connection", false),
            ("readConnection", false),
            ("meta", true),
            ("keyPrefix", true),
            ("eventType", true),
            ("flushInterval", false),
            ("maxEventInMemory", false),
            ("retry", false),
            ("maxBytes", true),
            ("blockTimeout", false),
            ("drainTimeout", false),
            ("overflowPolicy", false),
            ("hourlyRetention", false),
            ("dailyRetention", false),
            ("lastUsedRetention", false),
            ("hourlyBuckets", false),
            ("dailyBuckets", false),
            ("rollUp", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_kind = Some(exporter_kind(value)?),
                1 => got_connection = Some(optional(value, D::string)?),
                2 => got_read_connection = Some(optional(value, D::string)?),
                3 => got_meta = Some(strict_string_map(value)?),
                4 => got_key_prefix = Some(strict_opt_string(value)?),
                5 => got_event_type = Some(strict_opt_string(value)?),
                6 => got_flush_interval = Some(optional(value, duration)?),
                7 => got_max_event_in_memory = Some(optional(value, D::int)?),
                8 => got_retry = Some(optional(value, exporter_retry)?),
                9 => got_max_bytes = Some(strict_size(value)?),
                10 => got_block_timeout = Some(optional(value, duration)?),
                11 => got_drain_timeout = Some(optional(value, duration)?),
                12 => got_overflow_policy = Some(optional(value, overflow_policy)?),
                13 => got_hourly_retention = Some(optional(value, duration)?),
                14 => got_daily_retention = Some(optional(value, duration)?),
                15 => got_last_used_retention = Some(optional(value, delay_or_zero)?),
                16 => got_hourly_buckets = Some(optional(value, D::boolean)?),
                17 => got_daily_buckets = Some(optional(value, D::boolean)?),
                _ => got_roll_up = Some(optional(value, D::boolean)?),
            }
            Ok(())
        },
    )?;
    Ok(Exporter {
        kind: got_kind.ok_or_else(|| missing("kind"))?,
        connection: got_connection.unwrap_or_default(),
        read_connection: got_read_connection.unwrap_or_default(),
        meta: got_meta.unwrap_or_default(),
        key_prefix: got_key_prefix.unwrap_or_default(),
        event_type: got_event_type.unwrap_or_default(),
        flush_interval: got_flush_interval.unwrap_or_default(),
        max_event_in_memory: got_max_event_in_memory.unwrap_or_default(),
        retry: got_retry.unwrap_or_default(),
        max_bytes: got_max_bytes.unwrap_or_default(),
        block_timeout: got_block_timeout.unwrap_or_default(),
        drain_timeout: got_drain_timeout.unwrap_or_default(),
        overflow_policy: got_overflow_policy.unwrap_or_default(),
        hourly_retention: got_hourly_retention.unwrap_or_default(),
        daily_retention: got_daily_retention.unwrap_or_default(),
        last_used_retention: got_last_used_retention.unwrap_or_default(),
        hourly_buckets: got_hourly_buckets.unwrap_or_default(),
        daily_buckets: got_daily_buckets.unwrap_or_default(),
        roll_up: got_roll_up.unwrap_or_default(),
    })
}

/// Read a [`Bootstrap`].
pub(crate) fn bootstrap<D: De>(node: D) -> Result<Bootstrap, ReadError> {
    let mut got_connections = None;
    let mut got_exporters = None;
    let mut got_cache_dir = None;
    let mut got_start_timeout = None;
    let mut got_flags = None;
    let mut got_flag_sets = None;
    let mut got_segments = None;
    let mut got_server = None;
    let mut got_observability = None;
    let mut got_evaluation = None;
    let mut got_auth = None;
    let mut got_notifiers = None;
    let mut got_version = None;
    read_struct(
        node,
        "Bootstrap",
        &[
            ("connections", true),
            ("exporters", true),
            ("cacheDir", true),
            ("startTimeout", false),
            ("flags", false),
            ("flagSets", false),
            ("segments", false),
            ("server", true),
            ("observability", true),
            ("evaluation", true),
            ("auth", true),
            ("notifiers", true),
            ("version", false),
        ],
        true,
        |at, value| {
            match at {
                0 => got_connections = Some(named(value, Values::Plain, connection)?),
                1 => got_exporters = Some(served_exporters(value)?),
                2 => got_cache_dir = Some(strict_opt_string(value)?),
                3 => got_start_timeout = Some(optional(value, duration)?),
                4 => got_flags = Some(optional(value, default_flag_set)?),
                5 => got_flag_sets = Some(optional(value, flag_sets)?),
                6 => got_segments = Some(optional(value, segments)?),
                7 => got_server = Some(optional(value, server)?.unwrap_or_default()),
                8 => got_observability = Some(optional(value, observability)?.unwrap_or_default()),
                9 => got_evaluation = Some(optional(value, evaluation)?.unwrap_or_default()),
                10 => got_auth = Some(optional(value, auth)?.unwrap_or_default()),
                11 => {
                    got_notifiers = Some({
                        value.ignored();
                        Unread
                    })
                }
                _ => got_version = Some(value.int()?),
            }
            Ok(())
        },
    )?;
    Ok(Bootstrap {
        connections: got_connections.unwrap_or_default(),
        exporters: got_exporters.unwrap_or_default(),
        cache_dir: got_cache_dir.unwrap_or_default(),
        start_timeout: got_start_timeout.unwrap_or_default(),
        flags: got_flags.unwrap_or_default(),
        flag_sets: got_flag_sets.unwrap_or_default(),
        segments: got_segments.unwrap_or_default(),
        server: got_server.unwrap_or_default(),
        observability: got_observability.unwrap_or_default(),
        evaluation: got_evaluation.unwrap_or_default(),
        auth: got_auth.unwrap_or_default(),
        notifiers: got_notifiers.unwrap_or_default(),
        version: got_version.ok_or_else(|| missing("version"))?,
        ignored: Default::default(),
        unusable_connections: Default::default(),
    })
}

/// Read a [`Startup`].
pub(crate) fn startup<D: De>(node: D) -> Result<Startup, ReadError> {
    read_enum(
        node,
        "Startup",
        &[
            ("wait", Startup::Wait),
            ("", Startup::Skip),
            ("skip", Startup::Skip),
        ],
    )
}

/// Read a [`CredentialsKind`].
pub(crate) fn credentials_kind<D: De>(node: D) -> Result<CredentialsKind, ReadError> {
    read_enum(
        node,
        "CredentialsKind",
        &[
            ("", CredentialsKind::Chain),
            ("chain", CredentialsKind::Chain),
            ("static", CredentialsKind::Static),
            ("assumeRole", CredentialsKind::AssumeRole),
            ("webIdentity", CredentialsKind::WebIdentity),
        ],
    )
}

/// Read a [`ChecksumMode`].
pub(crate) fn checksum_mode<D: De>(node: D) -> Result<ChecksumMode, ReadError> {
    read_enum(
        node,
        "ChecksumMode",
        &[
            ("", ChecksumMode::WhenSupported),
            ("whenSupported", ChecksumMode::WhenSupported),
            ("whenRequired", ChecksumMode::WhenRequired),
        ],
    )
}

/// Read a [`Pipelining`].
pub(crate) fn pipelining<D: De>(node: D) -> Result<Pipelining, ReadError> {
    read_enum(
        node,
        "Pipelining",
        &[
            ("always", Pipelining::Always),
            ("", Pipelining::Auto),
            ("auto", Pipelining::Auto),
        ],
    )
}

/// Read a [`Normalize`].
pub(crate) fn normalize<D: De>(node: D) -> Result<Normalize, ReadError> {
    read_enum(
        node,
        "Normalize",
        &[
            ("", Normalize::None),
            ("none", Normalize::None),
            ("trimLower", Normalize::TrimLower),
        ],
    )
}

/// Read a [`Role`].
pub(crate) fn role<D: De>(node: D) -> Result<Role, ReadError> {
    read_enum(
        node,
        "Role",
        &[("", Role::Api), ("api", Role::Api), ("ops", Role::Ops)],
    )
}

/// Read a [`Protocol`].
pub(crate) fn protocol<D: De>(node: D) -> Result<Protocol, ReadError> {
    read_enum(
        node,
        "Protocol",
        &[
            ("http1", Protocol::Http1),
            ("h2c", Protocol::H2c),
            ("h2", Protocol::H2),
        ],
    )
}

/// Read a [`LogLevel`].
pub(crate) fn log_level<D: De>(node: D) -> Result<LogLevel, ReadError> {
    read_enum(
        node,
        "LogLevel",
        &[
            ("debug", LogLevel::Debug),
            ("", LogLevel::Info),
            ("info", LogLevel::Info),
            ("warn", LogLevel::Warn),
            ("error", LogLevel::Error),
        ],
    )
}

/// Read a [`LogFormat`].
pub(crate) fn log_format<D: De>(node: D) -> Result<LogFormat, ReadError> {
    read_enum(
        node,
        "LogFormat",
        &[
            ("", LogFormat::Json),
            ("json", LogFormat::Json),
            ("text", LogFormat::Text),
        ],
    )
}

/// Read a [`Sampler`].
pub(crate) fn sampler<D: De>(node: D) -> Result<Sampler, ReadError> {
    read_enum(
        node,
        "Sampler",
        &[
            ("", Sampler::AlwaysOn),
            ("always_on", Sampler::AlwaysOn),
            ("always_off", Sampler::AlwaysOff),
            ("traceidratio", Sampler::Traceidratio),
            ("parentbased_always_on", Sampler::ParentbasedAlwaysOn),
            ("parentbased_always_off", Sampler::ParentbasedAlwaysOff),
            ("parentbased_traceidratio", Sampler::ParentbasedTraceidratio),
        ],
    )
}

/// Read a [`ExporterKind`].
pub(crate) fn exporter_kind<D: De>(node: D) -> Result<ExporterKind, ReadError> {
    read_enum(node, "ExporterKind", &[("valkey", ExporterKind::Valkey)])
}

/// Read a [`OverflowPolicy`].
pub(crate) fn overflow_policy<D: De>(node: D) -> Result<OverflowPolicy, ReadError> {
    read_enum(
        node,
        "OverflowPolicy",
        &[
            ("", OverflowPolicy::DropNewest),
            ("dropNewest", OverflowPolicy::DropNewest),
            ("dropOldest", OverflowPolicy::DropOldest),
            ("block", OverflowPolicy::Block),
        ],
    )
}

/// Read a [`OnExhausted`].
pub(crate) fn on_exhausted<D: De>(node: D) -> Result<OnExhausted, ReadError> {
    read_enum(
        node,
        "OnExhausted",
        &[
            ("", OnExhausted::Keep),
            ("keep", OnExhausted::Keep),
            ("drop", OnExhausted::Drop),
        ],
    )
}
