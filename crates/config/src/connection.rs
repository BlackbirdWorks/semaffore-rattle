//! The connections of the bootstrap file: one module per kind and the one place that tells them apart.

use std::collections::BTreeMap;

use crate::de::{content, variant_of, Any, Content, De, ReadError, Values};
use crate::error::ConfigError;
use crate::rules::SourceEntry;
use crate::value::Value;

mod file;
mod s3;
mod unsupported;
mod valkey;

pub use file::FileConnection;
pub use s3::S3Connection;
pub use unsupported::semaphore_serves;
pub use valkey::ValkeyConnection;

/// What the adapter of a connection kind can be used for.
///
/// ```
/// use sr_config::Bootstrap;
///
/// let yaml = "
/// version: 2
/// connections:
///   control: {type: file, path: flags}
/// flagSets:
///   sources:
///     - {connection: control, prefix: flagsets/}
/// ";
/// let bootstrap = Bootstrap::from_yaml(yaml)?;
/// assert!(bootstrap.connections["control"].serves().is_some_and(|serves| serves.flags));
/// # Ok::<(), sr_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Serves {
    /// Flag files, flag set files and segments files are read from it.
    pub flags: bool,
}

/// A connection of the bootstrap file, by its `type`.
///
/// Every rule that depends on the kind is in the module of the kind and reached through a method below; nothing else in
/// this crate or in the core asks which kind a connection is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Connection {
    /// A local directory.
    File(FileConnection),
    /// An S3 bucket.
    S3(S3Connection),
    /// A Valkey server.
    Valkey(ValkeyConnection),
    /// A type of semaphore with no adapter here. It loads only when no flag source and no exporter uses it.
    Unsupported,
}

impl Connection {
    /// The connections of `root` whose type has no adapter here, name to type.
    pub(crate) fn unusable(root: &Value) -> BTreeMap<String, String> {
        unsupported::unusable_connections(root)
    }

    /// What its adapter can be used for; none for a type with no adapter.
    #[must_use]
    pub const fn serves(&self) -> Option<Serves> {
        match self {
            Self::File(_) => Some(FileConnection::SERVES),
            Self::S3(_) => Some(S3Connection::SERVES),
            Self::Valkey(_) => Some(ValkeyConnection::SERVES),
            Self::Unsupported => None,
        }
    }

    /// The checks of the connections block: an error return stops the validation.
    pub(crate) fn check_declared(
        &self,
        name: &str,
        errs: &mut Vec<ConfigError>,
    ) -> Result<(), ConfigError> {
        match self {
            Self::Valkey(valkey) => valkey.check_declared(name, errs),
            Self::File(_) | Self::S3(_) | Self::Unsupported => Ok(()),
        }
    }

    /// The rules of its own settings.
    pub(crate) fn check(&self, name: &str, errs: &mut Vec<ConfigError>) {
        match self {
            Self::File(file) => file.check(name, errs),
            Self::S3(s3) => s3.check(name, errs),
            Self::Valkey(valkey) => valkey.check(name, errs),
            Self::Unsupported => {}
        }
    }

    /// The rules of an entry of `flagSets.sources` that names it.
    pub(crate) fn check_source(&self, entry: &SourceEntry<'_>, errs: &mut Vec<ConfigError>) {
        match self {
            Self::File(_) => entry.refuse_key(errs),
            Self::S3(s3) => s3.check_source(entry, errs),
            Self::Valkey(_) => ValkeyConnection::check_source(entry, errs),
            Self::Unsupported => {}
        }
    }

    /// The keys of the connection that are read and not applied, without those of its `client` block.
    pub(crate) fn ignored_keys(&self) -> Vec<&'static str> {
        match self {
            Self::Valkey(valkey) => valkey.ignored_keys(),
            Self::Unsupported => vec!["type"],
            Self::File(_) | Self::S3(_) => Vec::new(),
        }
    }

    /// The `client` block, and the keys of it that are applied.
    pub(crate) const fn client_block(
        &self,
    ) -> Option<(&BTreeMap<String, Value>, &'static [&'static str])> {
        match self {
            Self::S3(s3) => Some(s3.client_block()),
            Self::Valkey(valkey) => Some(valkey.client_block()),
            Self::File(_) | Self::Unsupported => None,
        }
    }
}

/// The accepted values of `type`, in the order an unknown one lists them.
const KINDS: [(&str, Kind); 17] = [
    ("file", Kind::File),
    ("s3", Kind::S3),
    ("valkey", Kind::Valkey),
    ("azureBlobStorage", Kind::Unsupported),
    ("bitbucket", Kind::Unsupported),
    ("dynamodb", Kind::Unsupported),
    ("github", Kind::Unsupported),
    ("gitlab", Kind::Unsupported),
    ("googleStorage", Kind::Unsupported),
    ("http", Kind::Unsupported),
    ("kinesis", Kind::Unsupported),
    ("kubernetesConfigMap", Kind::Unsupported),
    ("mongodb", Kind::Unsupported),
    ("postgresql", Kind::Unsupported),
    ("redis", Kind::Unsupported),
    ("redshift", Kind::Unsupported),
    ("sqs", Kind::Unsupported),
];

#[derive(Clone, Copy)]
enum Kind {
    File,
    S3,
    Valkey,
    Unsupported,
}

/// Read a connection: its `type` chooses the reader of its other keys, which are buffered until then.
pub(crate) fn connection<D: De>(node: D) -> Result<Connection, ReadError> {
    let mut kind = None;
    let mut rest = Vec::new();
    match node.any()? {
        Any::Map(map) => node.each(
            map,
            Values::Plain,
            |key| Ok(key == "type"),
            |is_tag, key, value| {
                if is_tag {
                    kind = Some(tag(value)?);
                } else {
                    rest.push((key.to_owned(), content(value)?));
                }
                Ok(())
            },
        )?,
        Any::Seq => {
            let mut items = Vec::new();
            let mut first = true;
            node.items(&mut |item| {
                if first {
                    first = false;
                    kind = Some(tag(item)?);
                } else {
                    items.push(content(item)?);
                }
                Ok(())
            })?;
            return read_kind(kind, &Content::Seq(items));
        }
        _ => return Err(ReadError::expected("internally tagged enum Connection")),
    }
    read_kind(kind, &Content::Map(rest))
}

fn tag<D: De>(node: D) -> Result<Kind, ReadError> {
    if node.collection() {
        return Err(ReadError::expected("variant identifier"));
    }
    variant_of(&node.member()?, &KINDS)
}

fn read_kind(kind: Option<Kind>, rest: &Content) -> Result<Connection, ReadError> {
    Ok(match kind.ok_or_else(|| crate::de::missing("type"))? {
        Kind::File => Connection::File(file::file_connection(rest)?),
        Kind::S3 => Connection::S3(s3::s3_connection(rest)?),
        Kind::Valkey => Connection::Valkey(valkey::valkey_connection(rest)?),
        Kind::Unsupported => Connection::Unsupported,
    })
}
