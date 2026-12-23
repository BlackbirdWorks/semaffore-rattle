//! AWS Signature Version 4, as pure functions of the credentials, the scope, the time and the request.
//!
//! Nothing here reads a clock or a socket, and no function panics on any input.

mod canonical;
mod credentials;
mod error;

use sr_crypto::{hex, hmac::hmac_sha256, sha256::sha256};
use sr_time::Timestamp;

pub use canonical::{canonical_query, encode_path};
pub use credentials::Credentials;
pub use error::SignError;

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const TERMINATOR: &str = "aws4_request";
/// Most bytes of path, query and headers together.
pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
/// Most headers and query parameters together.
pub const MAX_FIELDS: usize = 256;

/// The region and service a signature is good for.
#[derive(Debug, Clone, Copy)]
pub struct Scope<'a> {
    /// `eu-west-1`.
    pub region: &'a str,
    /// `s3`, `sts`; `s3` selects the path rules and the content hash header of S3.
    pub service: &'a str,
}

/// What is known of the body.
#[derive(Debug, Clone, Copy)]
pub enum Payload<'a> {
    /// The whole body; empty for a request with none.
    Bytes(&'a [u8]),
    /// The SHA-256 of the body.
    Sha256([u8; 32]),
    /// `UNSIGNED-PAYLOAD`.
    Unsigned,
}

/// The parts of a request, none of them percent-encoded.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    /// Upper case.
    pub method: &'a str,
    /// Empty, or starting with `/`.
    pub path: &'a str,
    /// Names and values.
    pub query: &'a [(&'a str, &'a str)],
    /// Every header to sign, `host` among them.
    pub headers: &'a [(&'a str, &'a str)],
    /// The body.
    pub payload: Payload<'a>,
}

/// A signed request.
///
/// `Debug` shows only the wire path: the rest carries the token and the signature.
#[derive(Clone)]
pub struct Signed {
    /// The value of the `authorization` header.
    pub authorization: String,
    /// The other headers to send with the request.
    pub headers: Vec<(&'static str, String)>,
    /// The path to put on the wire, encoded as it was signed.
    pub path: String,
    /// The query to put on the wire, without `?`.
    pub query: String,
    /// The canonical request.
    pub canonical_request: String,
    /// The string that was signed.
    pub string_to_sign: String,
    /// The signature in hex.
    pub signature: String,
}

impl std::fmt::Debug for Signed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signed")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// The key derived for one day (`yyyymmdd`) of a scope.
#[must_use]
pub fn signing_key(credentials: &Credentials, scope: &Scope<'_>, date: &str) -> [u8; 32] {
    let first = format!("AWS4{}", credentials.secret());
    let date = hmac_sha256(first.as_bytes(), date.as_bytes());
    let region = hmac_sha256(&date, scope.region.as_bytes());
    let service = hmac_sha256(&region, scope.service.as_bytes());
    hmac_sha256(&service, TERMINATOR.as_bytes())
}

/// Signs a request at a time.
///
/// # Errors
/// [`SignError`] for parts that cannot be signed or sent.
pub fn sign(
    credentials: &Credentials,
    scope: &Scope<'_>,
    at: Timestamp,
    request: &Request<'_>,
) -> Result<Signed, SignError> {
    check(scope, request)?;
    let stamp = stamp(at)?;
    let date = stamp.get(..8).ok_or(SignError::Time)?;
    let s3 = scope.service == "s3";
    let payload = match request.payload {
        Payload::Bytes(body) => hex::encode(&sha256(body)),
        Payload::Sha256(digest) => hex::encode(&digest),
        Payload::Unsigned => "UNSIGNED-PAYLOAD".to_owned(),
    };
    let mut added = vec![("x-amz-date", stamp.clone())];
    if s3 {
        added.push(("x-amz-content-sha256", payload.clone()));
    }
    if let Some(token) = credentials.token() {
        added.push(("x-amz-security-token", token.to_owned()));
    }
    let (headers, signed_headers) = canonical::headers(request.headers, &added)?;
    let (path, canonical_path) = canonical::paths(request.path, s3);
    let query = canonical_query(request.query);
    let canonical_request = format!(
        "{}\n{canonical_path}\n{query}\n{headers}\n{signed_headers}\n{payload}",
        request.method
    );
    let credential_scope = format!("{date}/{}/{}/{TERMINATOR}", scope.region, scope.service);
    let string_to_sign = format!(
        "{ALGORITHM}\n{stamp}\n{credential_scope}\n{}",
        hex::encode(&sha256(canonical_request.as_bytes()))
    );
    let key = signing_key(credentials, scope, date);
    let signature = hex::encode(&hmac_sha256(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "{ALGORITHM} Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key_id()
    );
    Ok(Signed {
        authorization,
        headers: added,
        path,
        query,
        canonical_request,
        string_to_sign,
        signature,
    })
}

fn check(scope: &Scope<'_>, request: &Request<'_>) -> Result<(), SignError> {
    if !credentials::is_name(scope.region) || !credentials::is_name(scope.service) {
        return Err(SignError::Scope);
    }
    if request.method.is_empty() || !request.method.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(SignError::Method);
    }
    if !request.path.is_empty() && !request.path.starts_with('/') {
        return Err(SignError::Path);
    }
    let fields = request.headers.len().saturating_add(request.query.len());
    let bytes = request
        .headers
        .iter()
        .chain(request.query)
        .fold(request.path.len(), |sum, (name, value)| {
            sum.saturating_add(name.len()).saturating_add(value.len())
        });
    if fields > MAX_FIELDS || bytes > MAX_REQUEST_BYTES {
        return Err(SignError::TooLarge);
    }
    Ok(())
}

/// `yyyymmddThhmmssZ`, for the years of four digits.
fn stamp(at: Timestamp) -> Result<String, SignError> {
    let civil = at.to_civil();
    if !(1..=9999).contains(&civil.year()) {
        return Err(SignError::Time);
    }
    Ok(format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        civil.year(),
        civil.month(),
        civil.day(),
        civil.hour(),
        civil.minute(),
        civil.second()
    ))
}
