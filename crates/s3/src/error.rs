use std::error::Error;
use std::fmt;

/// Why an S3 source could not be built.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum S3BuildError {
    /// The connection names no bucket.
    NoBucket(String),
    /// A secret of the connection cannot be read, or cannot be used as a credential.
    Secret(String),
    /// A secret reference of the credentials block is in the file and cannot be resolved (the key path, never a value).
    SecretUnresolved {
        /// Connection name.
        connection: String,
        /// Key of the credentials block.
        key: &'static str,
    },
    /// `client.retryMode` is neither `standard` nor `adaptive`.
    RetryMode(String),
    /// The credentials block lacks what its type needs.
    Credentials(String),
    /// A setting that this relay does not apply.
    CaBundle(String),
    /// The default chain would read credentials from the shared profile, which this relay does not do.
    Profile {
        /// Connection name.
        connection: String,
        /// The setting of the profile that gives them.
        setting: &'static str,
    },
    /// `retry.maxAttempts` is outside what the client takes.
    Attempts(String),
    /// A form of bucket or region whose endpoint rules of the SDK are not followed.
    Unsupported {
        /// Connection name.
        connection: String,
        /// The form.
        form: &'static str,
    },
    /// The endpoint, or the address made from the region and the bucket, is no URL.
    Endpoint(String),
}

impl fmt::Display for S3BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, what) = match self {
            Self::NoBucket(name) => return write!(f, "S3 connection `{name}` has no bucket"),
            Self::SecretUnresolved { connection, key } => {
                return write!(
                    f,
                    "S3 connection `{connection}`: credentials.{key}: the secret cannot be resolved"
                )
            }
            Self::Profile {
                connection,
                setting,
            } => {
                return write!(
                    f,
                    "S3 connection `{connection}`: the shared profile gives credentials by `{setting}`, which is not \
                     supported"
                )
            }
            Self::Unsupported { connection, form } => {
                return write!(f, "S3 connection `{connection}`: {form} is not supported")
            }
            Self::Secret(name) => (name, "a secret cannot be read"),
            Self::RetryMode(name) => (name, "client.retryMode: expected standard or adaptive"),
            Self::Credentials(name) => (name, "the credentials block is incomplete"),
            Self::CaBundle(name) => (name, "caBundleFile is not supported"),
            Self::Attempts(name) => (name, "retry.maxAttempts is out of range"),
            Self::Endpoint(name) => (name, "the endpoint is not a URL"),
        };
        write!(f, "S3 connection `{name}`: {what}")
    }
}

impl Error for S3BuildError {}
