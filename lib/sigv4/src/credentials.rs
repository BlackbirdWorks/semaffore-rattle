use crate::SignError;

/// An access key, its secret and the token of a session. `Debug` shows none of them.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    access_key_id: String,
    secret: String,
    token: Option<String>,
}

impl Credentials {
    /// Checks that the parts can go into headers.
    ///
    /// # Errors
    /// [`SignError::Credentials`] for an empty part, or one with a character a header cannot carry.
    pub fn new(access_key_id: &str, secret: &str, token: Option<&str>) -> Result<Self, SignError> {
        let token_ok =
            token.is_none_or(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_graphic()));
        if !is_name(access_key_id) || secret.is_empty() || !token_ok {
            return Err(SignError::Credentials);
        }
        Ok(Self {
            access_key_id: access_key_id.to_owned(),
            secret: secret.to_owned(),
            token: token.map(str::to_owned),
        })
    }

    /// The id, which is no secret: it is sent with every request.
    #[must_use]
    pub fn access_key_id(&self) -> &str {
        &self.access_key_id
    }

    pub(crate) fn secret(&self) -> &str {
        &self.secret
    }

    pub(crate) fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials").finish_non_exhaustive()
    }
}

/// A part of the credential scope: visible ASCII without `/` or `,`.
pub(crate) fn is_name(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b'/' && b != b',')
}
