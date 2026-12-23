//! Flag set files: the S3 form (`flagsource.SetFile`, strict) and the document form (`flagspec.FlagSetFile`).

use sr_json::{Style, Writer};

use crate::apikey::{api_key, ApiKey};
use crate::de::{list, missing, optional, read_struct, De, ReadError};
use crate::error::ConfigError;

/// One line of the flags or segments list of a flag set file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Connection of the bootstrap file; empty means the one of the flag set file.
    pub connection: Option<String>,
    /// One object.
    pub key: Option<String>,
    /// Every object below a directory.
    pub prefix: Option<String>,
}

// semaphore tells a key or prefix that is not set by the empty string
fn set_text<D: De>(node: D) -> Result<Option<String>, ReadError> {
    Ok(optional(node, D::string)?.filter(|text| !text.is_empty()))
}

/// A flag set file as the relay reads it from a source: strict, one document.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetFile {
    /// Name; defaults to the file name without its extension.
    pub name: Option<String>,
    /// Plain API keys; none means public. A null entry is an empty key.
    pub api_keys: Vec<ApiKey>,
    /// Flag files.
    pub flags: Vec<Entry>,
    /// Segments files.
    pub segments: Vec<Entry>,
}

/// The keys as `yaml.v3` decodes them into a list of strings: a number, a boolean or a date is its written text. An
/// empty entry becomes an empty key, which the loader refuses. semaphore drops it, so a list of empty entries only is
/// public there: a key that lost its value must not publish the set (as with GO Feature Flag, nobody reads it).
fn written_keys<D: De>(node: D) -> Result<Vec<ApiKey>, ReadError> {
    Ok(list(node, |item| optional(item, D::string))?
        .into_iter()
        .map(|key| ApiKey::from(key.unwrap_or_default()))
        .collect())
}

fn write_text(out: &mut Writer, key: &str, value: Option<&str>) {
    out.key(key);
    match value {
        Some(text) => out.string(text),
        None => out.null(),
    }
}

fn write_entries(out: &mut Writer, key: &str, entries: &[Entry]) {
    out.key(key);
    out.begin_array();
    for entry in entries {
        out.begin_object();
        write_text(out, "connection", entry.connection.as_deref());
        write_text(out, "key", entry.key.as_deref());
        write_text(out, "prefix", entry.prefix.as_deref());
        out.end_object();
    }
    out.end_array();
}

impl SetFile {
    /// The definition as JSON, without the API keys: what a served checksum or size may be computed over. A hash of
    /// the file itself would let a reader test guessed keys.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::SetFile;
    ///
    /// let set = SetFile::from_yaml("name: checkout\napiKeys: [example]\n")?;
    /// assert!(!set.without_keys().contains("example"));
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn without_keys(&self) -> String {
        // every field is named, so that a new one is placed on one side or the other
        let Self {
            name,
            api_keys: _,
            flags,
            segments,
        } = self;
        let mut out = Writer::new(Style::Compact);
        out.begin_object();
        write_text(&mut out, "name", name.as_deref());
        write_entries(&mut out, "flags", flags);
        write_entries(&mut out, "segments", segments);
        out.end_object();
        String::from_utf8(out.finish()).unwrap_or_default()
    }

    /// Read a YAML flag set file.
    ///
    /// # Errors
    /// A YAML error (unknown key, wrong type, more than one document), or [`ConfigError::Invalid`] for a text without
    /// a document.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::SetFile;
    ///
    /// let set = SetFile::from_yaml("name: checkout\nflags:\n  - key: flags/checkout.yaml\n")?;
    /// assert_eq!(set.flags[0].key.as_deref(), Some("flags/checkout.yaml"));
    /// assert!(set.segments.is_empty());
    /// # Ok::<(), sr_config::ConfigError>(())
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        // `flagsource.ParseSetFile`: no document at all is an empty file, a null document is a set file with nothing
        // in it (it then has no source to serve)
        ConfigError::read_set_file(text, |node| optional(node, set_file))?
            .map(Option::unwrap_or_default)
            .ok_or_else(|| ConfigError::invalid("flag set file", "the file is empty"))
    }
}

/// One flag set of a `kind: FlagSet` document.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlagSet {
    /// Unique name.
    pub name: String,
    /// Names of flag objects.
    pub sources: Vec<String>,
    /// Names of segments objects.
    pub segment_sources: Vec<String>,
    /// Plain API keys.
    pub api_keys: Vec<ApiKey>,
}

/// The `kind: FlagSet` document of `flagspec`; forward compatible.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlagSetDocument {
    /// `semaphore/v1`.
    pub api_version: Option<String>,
    /// `FlagSet`.
    pub kind: Option<String>,
    /// Flag sets.
    pub flag_sets: Vec<FlagSet>,
}

impl FlagSetDocument {
    /// Read a YAML flag set document.
    ///
    /// # Errors
    /// A YAML error, or [`ConfigError::Invalid`] for a wrong header or a duplicate name.
    ///
    /// # Examples
    ///
    /// ```
    /// use sr_config::{ConfigError, FlagSetDocument};
    ///
    /// let refused = FlagSetDocument::from_yaml("apiVersion: semaphore/v1\nkind: Segments\nflagSets: []\n");
    /// assert!(matches!(refused, Err(ConfigError::Invalid { .. })));
    /// ```
    pub fn from_yaml(text: &str) -> Result<Self, ConfigError> {
        let doc: Self = ConfigError::read_yaml(text, |node| flag_set_document(node))?
            .ok_or_else(|| ConfigError::invalid("flagSets", "the document is empty"))?;
        if doc
            .api_version
            .as_deref()
            .is_some_and(|v| v != "semaphore/v1")
        {
            return Err(ConfigError::invalid("apiVersion", "unsupported apiVersion"));
        }
        if doc.kind.as_deref().is_some_and(|k| k != "FlagSet") {
            return Err(ConfigError::invalid("kind", "kind must be FlagSet"));
        }
        let mut names = std::collections::BTreeSet::new();
        for set in &doc.flag_sets {
            if !names.insert(set.name.as_str()) {
                return Err(ConfigError::invalid("flagSets", "duplicate name"));
            }
        }
        Ok(doc)
    }
}

/// Read a [`Entry`].
fn entry<D: De>(node: D) -> Result<Entry, ReadError> {
    let mut got_connection = None;
    let mut got_key = None;
    let mut got_prefix = None;
    read_struct(
        node,
        "Entry",
        &[("connection", false), ("key", true), ("prefix", true)],
        true,
        |at, value| {
            match at {
                0 => got_connection = Some(optional(value, D::string)?),
                1 => got_key = Some(set_text(value)?),
                _ => got_prefix = Some(set_text(value)?),
            }
            Ok(())
        },
    )?;
    Ok(Entry {
        connection: got_connection.unwrap_or_default(),
        key: got_key.unwrap_or_default(),
        prefix: got_prefix.unwrap_or_default(),
    })
}

/// Read a [`SetFile`].
fn set_file<D: De>(node: D) -> Result<SetFile, ReadError> {
    let mut got_name = None;
    let mut got_api_keys = None;
    let mut got_flags = None;
    let mut got_segments = None;
    read_struct(
        node,
        "SetFile",
        &[
            ("name", false),
            ("apiKeys", true),
            ("flags", true),
            ("segments", true),
        ],
        true,
        |at, value| {
            match at {
                0 => got_name = Some(optional(value, D::string)?),
                1 => got_api_keys = Some(written_keys(value)?),
                2 => got_flags = Some(list(value, entry)?),
                _ => got_segments = Some(list(value, entry)?),
            }
            Ok(())
        },
    )?;
    Ok(SetFile {
        name: got_name.unwrap_or_default(),
        api_keys: got_api_keys.unwrap_or_default(),
        flags: got_flags.unwrap_or_default(),
        segments: got_segments.unwrap_or_default(),
    })
}

/// Read a [`FlagSet`].
fn flag_set<D: De>(node: D) -> Result<FlagSet, ReadError> {
    let mut got_name = None;
    let mut got_sources = None;
    let mut got_segment_sources = None;
    let mut got_api_keys = None;
    read_struct(
        node,
        "FlagSet",
        &[
            ("name", false),
            ("sources", true),
            ("segmentSources", true),
            ("apiKeys", true),
        ],
        false,
        |at, value| {
            match at {
                0 => got_name = Some(value.string()?),
                1 => got_sources = Some(list(value, D::string)?),
                2 => got_segment_sources = Some(list(value, D::string)?),
                _ => got_api_keys = Some(list(value, api_key)?),
            }
            Ok(())
        },
    )?;
    Ok(FlagSet {
        name: got_name.ok_or_else(|| missing("name"))?,
        sources: got_sources.unwrap_or_default(),
        segment_sources: got_segment_sources.unwrap_or_default(),
        api_keys: got_api_keys.unwrap_or_default(),
    })
}

/// Read a [`FlagSetDocument`].
fn flag_set_document<D: De>(node: D) -> Result<FlagSetDocument, ReadError> {
    let mut got_api_version = None;
    let mut got_kind = None;
    let mut got_flag_sets = None;
    read_struct(
        node,
        "FlagSetDocument",
        &[("apiVersion", false), ("kind", false), ("flagSets", false)],
        false,
        |at, value| {
            match at {
                0 => got_api_version = Some(optional(value, D::string)?),
                1 => got_kind = Some(optional(value, D::string)?),
                _ => got_flag_sets = Some(list(value, flag_set)?),
            }
            Ok(())
        },
    )?;
    Ok(FlagSetDocument {
        api_version: got_api_version.unwrap_or_default(),
        kind: got_kind.unwrap_or_default(),
        flag_sets: got_flag_sets.ok_or_else(|| missing("flagSets"))?,
    })
}
