use std::error::Error;
use std::fmt;

use sr_httpclient::Cause;

/// Why there are no credentials. No text holds a key, a token or an answer body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredsError {
    /// The source is not set up here: a chain goes on to the next one.
    NotConfigured,
    /// The shared profile gives credentials by this setting, which is not supported.
    Profile(&'static str),
    /// The token file cannot be read.
    TokenFile,
    /// The endpoint of the container credentials is not one that may be asked.
    Endpoint,
    /// The request could not be built or signed.
    Request,
    /// The service could not be reached.
    Transport(Cause),
    /// The service refused: its status and, if it gave one, its error code.
    Refused(u16, Option<String>),
    /// The answer holds no usable credentials.
    Answer,
    /// The source gave keys that cannot be used any more.
    Expired,
    /// Loading took too long.
    Timeout,
}

impl fmt::Display for CredsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotConfigured => f.write_str("no credentials are configured"),
            Self::Profile(setting) => write!(
                f,
                "the shared profile gives credentials by `{setting}`, which is not supported"
            ),
            Self::TokenFile => f.write_str("the token file cannot be read"),
            Self::Endpoint => f.write_str("the credentials endpoint is not allowed"),
            Self::Request => f.write_str("the credentials request cannot be built"),
            Self::Transport(_) => f.write_str("the credentials service cannot be reached"),
            Self::Refused(status, None) => {
                write!(f, "the credentials service answered status {status}")
            }
            Self::Refused(status, Some(code)) => {
                write!(
                    f,
                    "the credentials service answered status {status} ({code})"
                )
            }
            Self::Answer => f.write_str("the answer holds no credentials"),
            Self::Expired => f.write_str("the credentials have expired"),
            Self::Timeout => f.write_str("loading the credentials timed out"),
        }
    }
}

impl Error for CredsError {}
