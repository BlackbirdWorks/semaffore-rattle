//! An endpoint with `user:password@`. The original sends the request without it and without any credential of its own
//! (its HTTP client takes such an address only off a URL that it builds itself), so it is taken off and dropped here.

// TODO(sr-httpclient): move

use sr_httpclient::Url;

/// Where to post. The user information is not kept.
pub(crate) struct Target {
    url: Url,
}

impl Target {
    /// `None` when the text is no URL, with or without its user information.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        Url::parse(&without_userinfo(text))
            .ok()
            .map(|url| Self { url })
    }

    pub(crate) const fn url(&self) -> &Url {
        &self.url
    }
}

fn without_userinfo(text: &str) -> String {
    let Some((scheme, rest)) = text.split_once("://") else {
        return text.to_owned();
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let Some((authority, tail)) = rest.split_at_checked(end) else {
        return text.to_owned();
    };
    match authority.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://{host}{tail}"),
        None => text.to_owned(),
    }
}
