//! Secret references of the bootstrap file, read at the start by the adapters.

use std::fmt;
use std::path::Path;

use sr_config::Secret;
use sr_crypto::base64::Encoding;
use sr_rt::Handle;

/// The padding `=` of a value removed, as semaphore `stripPadding`: none is accepted; with padding the value is whole
/// groups of 4 with exactly the padding its last group needs, and `=` appears nowhere else.
fn strip_padding(text: &str) -> Option<&str> {
    let body = text.trim_end_matches('=');
    let pad = text.len().saturating_sub(body.len());
    if pad == 0 {
        return Some(body);
    }
    let last = body.len().checked_rem(4)?;
    if body.is_empty() || pad > 2 || text.len().checked_rem(4)? != 0 || last.checked_add(pad)? != 4
    {
        return None;
    }
    Some(body)
}

/// A base64 value as semaphore `decodeBase64` reads it.
///
/// The standard or URL-safe alphabet, padded or not, blanks and line breaks ignored anywhere, and trailing CR and LF of
/// the decoded text removed. `None` for anything else.
///
/// # Examples
///
/// ```
/// use sr_core::secret::decode_base64;
///
/// assert_eq!(decode_base64("aGVsbG8=").as_deref(), Some("hello"));
/// assert_eq!(decode_base64("!!!"), None);
/// ```
#[must_use]
pub fn decode_base64(text: &str) -> Option<String> {
    let clean: String = text
        .chars()
        .filter(|c| !matches!(c, ' ' | '\t' | '\r' | '\n'))
        .collect();
    let body = strip_padding(&clean)?;
    let bytes = Encoding::StandardNoPad
        .decode(body)
        .or_else(|_| Encoding::UrlSafeNoPad.decode(body))
        .ok()?;
    let text = String::from_utf8(bytes).ok()?;
    Some(text.trim_end_matches(['\r', '\n']).to_owned())
}

/// A secret reference that is present in the file and cannot be resolved. Carries no variable content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unresolved;

impl fmt::Display for Unresolved {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the secret cannot be resolved")
    }
}

impl std::error::Error for Unresolved {}

async fn secret_text(
    handle: &Handle,
    secret: &Secret,
    var: &Lookup,
) -> Result<Option<String>, Unresolved> {
    if let Some(name) = secret.from_env.as_deref().filter(|n| !n.is_empty()) {
        return var(name).map(Some).ok_or(Unresolved);
    }
    if let Some(name) = secret.from_env_b64.as_deref().filter(|n| !n.is_empty()) {
        let text = var(name).ok_or(Unresolved)?;
        return decode_base64(&text).map(Some).ok_or(Unresolved);
    }
    let Some(path) = secret.from_file.as_deref().filter(|p| !p.is_empty()) else {
        return Ok(None);
    };
    let bytes = sr_rt::fs::read(handle, Path::new(path))
        .await
        .map_err(|_| Unresolved)?;
    let text = String::from_utf8(bytes).map_err(|_| Unresolved)?;
    Ok(Some(text.trim_end_matches(['\r', '\n']).to_owned()))
}

/// Gives the value of an environment variable by name, `None` when it is not set. `main` is the one that reads the
/// process; everything below it is handed this.
pub type Lookup = dyn Fn(&str) -> Option<String> + Send + Sync;

/// The text of a secret reference, as semaphore `Secret.Resolve` reads it, with `var` giving the value of an
/// environment variable (`None` when it is not set).
///
/// `fromEnv` as it is, `fromEnvB64` decoded, `fromFile` without its trailing line break. `Ok(None)` when the key is
/// absent or names no source. The text is never logged.
///
/// # Errors
/// [`Unresolved`] when the reference is there and cannot be read: a variable that is not set, a value that is not
/// base64, a file that is missing or unreadable (as `specCredentials` of semaphore, which fails the start).
///
///
/// The file is read on the blocking pool of the runtime of `handle`.
///
/// `var` is not generic: Rattle refuses another crate that awaits this future with the caller's type in it (a compiler
/// bug).
pub async fn resolve_secret_with(
    handle: &Handle,
    secret: Option<&Secret>,
    var: &Lookup,
) -> Result<Option<String>, Unresolved> {
    match secret {
        Some(s) => secret_text(handle, s, var).await,
        None => Ok(None),
    }
}
