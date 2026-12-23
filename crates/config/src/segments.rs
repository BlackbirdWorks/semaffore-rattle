//! The segments file (port of `flagspec.SegmentsDocument`).

use std::collections::BTreeSet;

use crate::de::{list, optional, read_struct, variant_of, De, ReadError};
use crate::error::{ConfigError, ReadFault};
use crate::scalar::{duration, Duration};
use crate::UnknownKeys;

/// `apiVersion` and `kind` of a segments file as written, before any decoding (`headerOf`).
pub(crate) type Header = [Option<String>; 2];

const API_VERSION: &str = "semaphore/v1";
const MAX_MEMBERS: usize = 100_000;
const MAX_MEMBER_LEN: usize = 4096;
const MAX_MEMBER_BYTES: usize = 4 << 20;
const MAX_NAME_LEN: usize = 64;
const MAX_KEY_LEN: usize = 512;

/// Mode of a dynamic segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Pull the whole set (default).
    Snapshot,
    /// Ask the store for each evaluation.
    Lookup,
}

/// Layout in the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// One set.
    Set,
    /// One key per member (lookup only).
    Keys,
}

/// What a segment that does not exist in the store means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingKey {
    /// No member (default).
    NotMember,
    /// Unknown.
    Unknown,
}

/// What a lookup that could not be answered becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentOnError {
    /// Not a member (default).
    NotMember,
    /// Unknown.
    Unknown,
    /// A member.
    Member,
}

/// How the version of a dynamic segment is learned.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentVersion {
    /// A version the document carries.
    pub value: Option<String>,
    /// A version key in the store.
    pub key: Option<String>,
    /// Poll period of the key.
    pub interval: Option<String>,
}

/// The cache of one lookup segment. Unlike the rest of the file this block is strict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentLru {
    /// Cached answers.
    pub max_entries: Option<i64>,
    /// Locks.
    pub shards: Option<i64>,
    /// Member time to live.
    pub ttl: Option<Duration>,
    /// Non-member time to live.
    pub negative_ttl: Option<Duration>,
    /// Cache on or off (default on).
    pub enabled: Option<bool>,
    /// Hold the whole set in memory (default on).
    pub hold: Option<bool>,
}

/// One segment, static (`members`) or dynamic (`connection`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentDefinition {
    /// Name used by `segment("name")`.
    pub name: String,
    /// Connection of the bootstrap file.
    pub connection: Option<String>,
    /// Members of a static segment.
    pub members: Option<Vec<String>>,
    /// Mode.
    pub mode: Option<Mode>,
    /// Key of the set or prefix of the member keys.
    pub key: Option<String>,
    /// Layout.
    pub layout: Option<Layout>,
    /// Missing key meaning.
    pub missing_key: Option<MissingKey>,
    /// Lookup failure meaning.
    pub on_error: Option<SegmentOnError>,
    /// Version.
    pub version: Option<SegmentVersion>,
    /// Cache.
    pub lru: Option<SegmentLru>,
}

/// A segments file.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentsDocument {
    /// `semaphore/v1` (empty means current).
    pub api_version: Option<String>,
    /// `Segments`.
    pub kind: Option<String>,
    /// Definitions.
    pub segments: Vec<SegmentDefinition>,
}

impl SegmentsDocument {
    /// Read and validate a YAML segments file.
    ///
    /// # Errors
    /// A decode error, or [`ConfigError::Invalid`] with the path of the broken field.
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        let (doc, _, _) = Self::read(text)?;
        doc.validate()?;
        Ok(doc)
    }

    /// As [`SegmentsDocument::from_yaml`] for a file as the relay reads it: `apiVersion` and `kind` must be there
    /// (`flagspec.UnmarshalSegments`), and the result tells the keys the document does not know ([`UnknownKeys`], as
    /// `segments[0].onEror`, never a value). Such a key is not an error.
    ///
    /// # Errors
    /// A decode error, or [`ConfigError::Invalid`] with the path of the broken field.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::SegmentsDocument;
    ///
    /// let text = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [u], extra: 1}\n";
    /// let (document, unknown) = SegmentsDocument::from_yaml_noting(text)?;
    /// assert_eq!(document.segments[0].name, "beta");
    /// assert_eq!(unknown.count(), 1);
    /// assert_eq!(unknown.paths(), ["segments[0].extra"]);
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    pub fn from_yaml_noting(text: &str) -> Result<(Self, UnknownKeys), ConfigError> {
        let (doc, unknown, header) = Self::read(text)?;
        require_header(&header)?;
        doc.validate()?;
        Ok((doc, unknown))
    }

    /// One reading of the text for the typed fields, the merge keys and the unknown keys, as the flag files are read:
    /// what no field asks for is never decoded, so it cannot refuse the file. A text without a document is one without
    /// a header.
    fn read(text: &str) -> Result<(Self, UnknownKeys, Header), ConfigError> {
        let (doc, unknown, header) = Self::read_document(text).map_err(|error| match error {
            // the reasons of the tree are worded for flag variations; semaphore tells a decode error
            ConfigError::Invalid { .. } => ConfigError::Read(ReadFault::Decode { line: None }),
            other @ (ConfigError::Yaml(_)
            | ConfigError::Read(_)
            | ConfigError::NotSupported { .. }
            | ConfigError::Many(_)) => other,
        })?;
        let empty = Self {
            api_version: None,
            kind: None,
            segments: Vec::new(),
        };
        Ok((doc.unwrap_or(empty), unknown, header))
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self
            .api_version
            .as_deref()
            .is_some_and(|v| v != API_VERSION)
        {
            return Err(ConfigError::invalid("apiVersion", "unsupported apiVersion"));
        }
        if self.kind.as_deref().is_some_and(|k| k != "Segments") {
            return Err(ConfigError::invalid("kind", "kind must be Segments"));
        }
        let mut seen = BTreeSet::new();
        for (index, seg) in self.segments.iter().enumerate() {
            let path = format!("segments[{index}]");
            if !valid_name(&seg.name) {
                return Err(ConfigError::invalid(
                    format!("{path}.name"),
                    "not 1 to 64 characters of a-z, 0-9, _ and -",
                ));
            }
            if !seen.insert(seg.name.as_str()) {
                return Err(ConfigError::invalid(
                    format!("{path}.name"),
                    "duplicate name",
                ));
            }
            match (&seg.connection, &seg.members) {
                (Some(_), Some(_)) => {
                    return Err(ConfigError::invalid(
                        path,
                        "has both a connection (dynamic) and members (static): give one",
                    ));
                }
                (None, None) => {
                    return Err(ConfigError::invalid(
                        path,
                        "needs a connection (dynamic segment) or members (static segment)",
                    ));
                }
                (None, Some(members)) => validate_static(&path, seg, members)?,
                (Some(_), None) => validate_dynamic(&path, seg)?,
            }
        }
        Ok(())
    }
}

/// A file names its kind and version (`flagspec.UnmarshalSegments`); only a document built in memory may leave them
/// empty (`ValidateSegments`). The text as written counts, so a `!!binary` header is refused.
fn require_header([api_version, kind]: &Header) -> Result<(), ConfigError> {
    if kind.as_deref() != Some("Segments") {
        return Err(ConfigError::invalid("kind", "kind must be Segments"));
    }
    if api_version.as_deref() != Some(API_VERSION) {
        return Err(ConfigError::invalid("apiVersion", "unsupported apiVersion"));
    }
    Ok(())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

fn validate_static(
    path: &str,
    seg: &SegmentDefinition,
    members: &[String],
) -> Result<(), ConfigError> {
    for (field, set) in [
        ("mode", seg.mode.is_some()),
        ("key", seg.key.is_some()),
        ("layout", seg.layout.is_some()),
        ("missingKey", seg.missing_key.is_some()),
        ("version", seg.version.is_some()),
        ("lru", seg.lru.is_some()),
    ] {
        if set {
            return Err(ConfigError::invalid(
                format!("{path}.{field}"),
                "is for a dynamic segment: a static segment has members",
            ));
        }
    }
    if members.len() > MAX_MEMBERS {
        return Err(ConfigError::invalid(
            format!("{path}.members"),
            "too many members",
        ));
    }
    if members
        .iter()
        .fold(0_usize, |total, member| total.saturating_add(member.len()))
        > MAX_MEMBER_BYTES
    {
        return Err(ConfigError::invalid(
            format!("{path}.members"),
            "more than 4 MiB of members",
        ));
    }
    let mut seen = BTreeSet::new();
    for (index, member) in members.iter().enumerate() {
        let here = format!("{path}.members[{index}]");
        if member.is_empty() || member.len() > MAX_MEMBER_LEN {
            return Err(ConfigError::invalid(
                here,
                "is empty or longer than 4096 bytes",
            ));
        }
        if !seen.insert(member.as_str()) {
            return Err(ConfigError::invalid(
                here,
                "is a duplicate of an earlier member",
            ));
        }
    }
    Ok(())
}

fn validate_dynamic(path: &str, seg: &SegmentDefinition) -> Result<(), ConfigError> {
    if !seg
        .connection
        .as_deref()
        .is_some_and(crate::bootstrap::valid_name)
    {
        return Err(ConfigError::invalid(
            format!("{path}.connection"),
            "does not match ^[a-z][a-z0-9-]{0,62}$",
        ));
    }
    let mode = seg.mode.unwrap_or(Mode::Snapshot);
    if seg.layout == Some(Layout::Keys) && mode == Mode::Snapshot {
        return Err(ConfigError::invalid(
            format!("{path}.layout"),
            "the keys layout is lookup-only",
        ));
    }
    if seg.key.as_deref().is_some_and(|k| k.len() > MAX_KEY_LEN) {
        return Err(ConfigError::invalid(
            format!("{path}.key"),
            "is longer than 512 bytes",
        ));
    }
    if let Some(version) = &seg.version {
        let here = format!("{path}.version");
        if [&version.value, &version.key]
            .into_iter()
            .flatten()
            .any(|text| text.len() > MAX_KEY_LEN)
        {
            return Err(ConfigError::invalid(
                here,
                "value or key is longer than 512 bytes",
            ));
        }
        if version.value.is_some() && version.key.is_some() {
            return Err(ConfigError::invalid(
                here,
                "value and key are mutually exclusive",
            ));
        }
        if version.interval.is_some() && version.key.is_none() {
            return Err(ConfigError::invalid(
                format!("{here}.interval"),
                "needs a key",
            ));
        }
        if let Some(interval) = &version.interval {
            let parsed: Duration = interval.parse().map_err(|_| {
                ConfigError::invalid(format!("{here}.interval"), "is not a duration such as 5s")
            })?;
            let span = parsed.get();
            if span < std::time::Duration::from_millis(100)
                || span > std::time::Duration::from_secs(86_400)
            {
                return Err(ConfigError::invalid(
                    format!("{here}.interval"),
                    "must be between 100ms and 24h",
                ));
            }
        }
    }
    if seg.lru.is_some() && mode != Mode::Lookup {
        return Err(ConfigError::invalid(
            format!("{path}.lru"),
            "applies to lookup mode only: a snapshot segment holds its set in memory",
        ));
    }
    let below_one = |lru: SegmentLru| {
        lru.max_entries.is_some_and(|n| n < 1) || lru.shards.is_some_and(|n| n < 1)
    };
    if seg.lru.is_some_and(below_one) {
        return Err(ConfigError::invalid(
            format!("{path}.lru"),
            "must be at least 1",
        ));
    }
    Ok(())
}

/// Empty strings are absent keys (semaphore keeps the fields as strings and tests them against `""`).
fn unless_empty_text<D: De>(node: D) -> Result<Option<String>, ReadError> {
    Ok(optional(node, D::string)?.filter(|text| !text.is_empty()))
}

fn unless_empty_word<D: De, T: Copy>(node: D, table: &[(&str, T)]) -> Result<Option<T>, ReadError> {
    unless_empty_text(node)?
        .map(|text| variant_of(&text, table))
        .transpose()
}

const MODES: [(&str, Mode); 2] = [("snapshot", Mode::Snapshot), ("lookup", Mode::Lookup)];
const LAYOUTS: [(&str, Layout); 2] = [("set", Layout::Set), ("keys", Layout::Keys)];
const MISSING_KEYS: [(&str, MissingKey); 2] = [
    ("notMember", MissingKey::NotMember),
    ("unknown", MissingKey::Unknown),
];
const ON_ERRORS: [(&str, SegmentOnError); 3] = [
    ("notMember", SegmentOnError::NotMember),
    ("unknown", SegmentOnError::Unknown),
    ("member", SegmentOnError::Member),
];

/// A null item of the list is no definition, as `yaml.v3` leaves it out.
fn definitions<D: De>(node: D) -> Result<Vec<SegmentDefinition>, ReadError> {
    let items = optional(node, |node| list(node, |item| optional(item, definition)))?;
    Ok(items.map_or_else(Vec::new, |items| items.into_iter().flatten().collect()))
}

/// A member is a string and nothing else (`flagspec.MemberList`): a null, a number or a date is refused, not turned
/// into text.
fn members<D: De>(node: D) -> Result<Option<Vec<String>>, ReadError> {
    optional(node, |node| list(node, D::member))
}

fn number<D: De>(node: D) -> Result<Option<i64>, ReadError> {
    optional(node, D::int)
}

/// Read a [`SegmentVersion`].
pub(crate) fn version<D: De>(node: D) -> Result<SegmentVersion, ReadError> {
    node.block()?;
    let mut out = SegmentVersion {
        value: Default::default(),
        key: Default::default(),
        interval: Default::default(),
    };
    read_struct(
        node,
        "SegmentVersion",
        &[("value", true), ("key", true), ("interval", true)],
        false,
        |at, value| {
            match at {
                0 => out.value = unless_empty_text(value)?,
                1 => out.key = unless_empty_text(value)?,
                _ => out.interval = unless_empty_text(value)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`SegmentLru`].
pub(crate) fn lru<D: De>(node: D) -> Result<SegmentLru, ReadError> {
    node.block()?;
    let mut out = SegmentLru {
        max_entries: Default::default(),
        shards: Default::default(),
        ttl: Default::default(),
        negative_ttl: Default::default(),
        enabled: Default::default(),
        hold: Default::default(),
    };
    read_struct(
        node,
        "SegmentLru",
        &[
            ("maxEntries", true),
            ("shards", true),
            ("ttl", true),
            ("negativeTtl", true),
            ("enabled", true),
            ("hold", true),
        ],
        true,
        |at, value| {
            match at {
                0 => out.max_entries = number(value)?,
                1 => out.shards = number(value)?,
                2 => out.ttl = optional(value, duration)?,
                3 => out.negative_ttl = optional(value, duration)?,
                4 => out.enabled = optional(value, D::boolean)?,
                _ => out.hold = optional(value, D::boolean)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`SegmentDefinition`].
pub(crate) fn definition<D: De>(node: D) -> Result<SegmentDefinition, ReadError> {
    let mut out = SegmentDefinition {
        name: Default::default(),
        connection: Default::default(),
        members: Default::default(),
        mode: Default::default(),
        key: Default::default(),
        layout: Default::default(),
        missing_key: Default::default(),
        on_error: Default::default(),
        version: Default::default(),
        lru: Default::default(),
    };
    read_struct(
        node,
        "SegmentDefinition",
        &[
            ("name", true),
            ("connection", true),
            ("members", true),
            ("mode", true),
            ("key", true),
            ("layout", true),
            ("missingKey", true),
            ("onError", true),
            ("version", true),
            ("lru", true),
        ],
        false,
        |at, value| {
            match at {
                0 => out.name = optional(value, D::string)?.unwrap_or_default(),
                1 => out.connection = unless_empty_text(value)?,
                2 => out.members = members(value)?,
                3 => out.mode = unless_empty_word(value, &MODES)?,
                4 => out.key = unless_empty_text(value)?,
                5 => out.layout = unless_empty_word(value, &LAYOUTS)?,
                6 => out.missing_key = unless_empty_word(value, &MISSING_KEYS)?,
                7 => out.on_error = unless_empty_word(value, &ON_ERRORS)?,
                8 => out.version = optional(value, version)?,
                _ => out.lru = optional(value, lru)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}

/// Read a [`SegmentsDocument`].
pub(crate) fn document<D: De>(node: D) -> Result<SegmentsDocument, ReadError> {
    let mut out = SegmentsDocument {
        api_version: Default::default(),
        kind: Default::default(),
        segments: Default::default(),
    };
    read_struct(
        node,
        "SegmentsDocument",
        &[("apiVersion", true), ("kind", true), ("segments", true)],
        false,
        |at, value| {
            match at {
                0 => out.api_version = optional(value, D::string)?,
                1 => out.kind = optional(value, D::string)?,
                _ => out.segments = definitions(value)?,
            }
            Ok(())
        },
    )?;
    Ok(out)
}
