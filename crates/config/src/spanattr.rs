//! Which names may go on a span (Go `pkgs/spanattr`): the lists of `observability.tracing.spanAttributes` and of the
//! `spanAttributes` block of a flag are checked against the same rules.

/// Headers whose value is a credential: they never go on a span.
const CREDENTIAL_HEADERS: [&str; 16] = [
    "authorization",
    "cookie",
    "proxy-authorization",
    "set-cookie",
    "x-access-token",
    "x-amz-security-token",
    "x-amzn-oidc-data",
    "x-api-key",
    "x-auth-token",
    "x-csrf-token",
    "x-forwarded-authorization",
    "x-goog-iam-authorization-token",
    "x-jwt-assertion",
    "x-original-authorization",
    "x-vault-token",
    "x-xsrf-token",
];

/// Why a header name can not go on a span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanHeaderError {
    /// Empty.
    Empty,
    /// It holds a `*`.
    Wildcard,
    /// It is not an HTTP token.
    NotToken,
    /// It carries a credential.
    Credential,
    /// The operator refuses it.
    Operator,
}

impl std::fmt::Display for SpanHeaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Empty => "not a header name: empty",
            Self::Wildcard => "not a header name: wildcards are not allowed",
            Self::NotToken => {
                "not a header name: it has characters that an HTTP header name can not have"
            }
            Self::Credential => "header is refused, it carries credentials",
            Self::Operator => "header is refused by the operator (spanAttributes.refusedHeaders)",
        })
    }
}

impl std::error::Error for SpanHeaderError {}

/// Whether a name is a header name (an HTTP token, no wildcard); the refused names are not looked at.
///
/// # Errors
/// [`SpanHeaderError::Empty`], [`SpanHeaderError::Wildcard`] or [`SpanHeaderError::NotToken`].
pub fn check_header_name(name: &str) -> Result<(), SpanHeaderError> {
    if name.is_empty() {
        return Err(SpanHeaderError::Empty);
    }
    if name.contains('*') {
        return Err(SpanHeaderError::Wildcard);
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    {
        return Err(SpanHeaderError::NotToken);
    }
    Ok(())
}

/// Whether a request header may go on a span, `refused` being the names that the operator refuses (any case).
///
/// # Errors
/// What [`check_header_name`] refuses, [`SpanHeaderError::Credential`] or [`SpanHeaderError::Operator`].
///
/// ```
/// use sr_config::{SpanHeaderError, check_span_header};
///
/// assert_eq!(check_span_header("X-Tenant", &[]), Ok(()));
/// assert_eq!(check_span_header("Cookie", &[]), Err(SpanHeaderError::Credential));
/// ```
pub fn check_span_header(name: &str, refused: &[String]) -> Result<(), SpanHeaderError> {
    check_header_name(name)?;
    if CREDENTIAL_HEADERS
        .iter()
        .any(|known| known.eq_ignore_ascii_case(name))
    {
        return Err(SpanHeaderError::Credential);
    }
    if refused.iter().any(|known| known.eq_ignore_ascii_case(name)) {
        return Err(SpanHeaderError::Operator);
    }
    Ok(())
}
