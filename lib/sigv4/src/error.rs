/// A request that cannot be signed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignError {
    /// A method that is not upper case letters.
    Method,
    /// A path that does not start with `/`.
    Path,
    /// A header name that is not a token.
    HeaderName,
    /// A header value with a control character.
    HeaderValue,
    /// A header the signer writes itself.
    ReservedHeader,
    /// No `host` header.
    MissingHost,
    /// A region or service that cannot be in a credential scope.
    Scope,
    /// A year that is not of four digits.
    Time,
    /// Credentials that cannot go into a header.
    Credentials,
    /// Over [`crate::MAX_REQUEST_BYTES`] or [`crate::MAX_FIELDS`].
    TooLarge,
}

impl std::fmt::Display for SignError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Method => "bad request method",
            Self::Path => "the path does not start with a slash",
            Self::HeaderName => "bad header name",
            Self::HeaderValue => "bad header value",
            Self::ReservedHeader => "the header is written by the signer",
            Self::MissingHost => "no host header",
            Self::Scope => "bad region or service",
            Self::Time => "the time cannot be written",
            Self::Credentials => "bad credentials",
            Self::TooLarge => "the request is over the size cap",
        })
    }
}

impl std::error::Error for SignError {}
