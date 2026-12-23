//! The shared `config` and `credentials` files of the SDK's default chain. Nothing in them is used: a profile that
//! gives credentials is refused, so that the chain never goes past it to a later source.

use crate::error::CredsError;
use crate::provider::{Context, Provide, ProvideFuture};

/// What makes a profile a source of credentials (`profile/credentials/repr.rs`).
const SETTINGS: [&str; 13] = [
    "role_arn",
    "source_profile",
    "credential_source",
    "web_identity_token_file",
    "sso_session",
    "sso_account_id",
    "sso_role_name",
    "sso_start_url",
    "sso_region",
    "login_session",
    "credential_process",
    "aws_access_key_id",
    "aws_secret_access_key",
];

/// The setting by which the selected shared profile gives credentials, when the chain would reach it: not when the
/// environment gives keys. The profile is `AWS_PROFILE`, else `default`, of the files `AWS_CONFIG_FILE` and
/// `AWS_SHARED_CREDENTIALS_FILE` name, else those of `~/.aws`. A file that cannot be read counts as empty, as in the
/// SDK.
pub async fn unsupported_profile(context: &Context) -> Option<&'static str> {
    let env = &context.env;
    if env.var("AWS_ACCESS_KEY_ID").is_some() && env.var("AWS_SECRET_ACCESS_KEY").is_some() {
        return None;
    }
    let selected = env
        .var("AWS_PROFILE")
        .unwrap_or_else(|| "default".to_owned());
    let home = env.var("HOME");
    for (variable, name, prefixed) in [
        ("AWS_CONFIG_FILE", "config", true),
        ("AWS_SHARED_CREDENTIALS_FILE", "credentials", false),
    ] {
        let path = match (env.var(variable), home.as_deref()) {
            (Some(path), home) => match (path.strip_prefix("~/"), home) {
                (Some(rest), Some(home)) => format!("{home}/{rest}"),
                _ => path,
            },
            (None, Some(home)) => format!("{home}/.aws/{name}"),
            (None, None) => continue,
        };
        let Ok(text) = context.files.read(path).await else {
            continue;
        };
        if let Some(setting) = setting_of(&text, &selected, prefixed) {
            return Some(setting);
        }
    }
    None
}

/// The first setting of [`SETTINGS`] in the sections of `profile`. The config file says `[profile name]`, and
/// `[default]` for the default one.
fn setting_of(text: &str, profile: &str, prefixed: bool) -> Option<&'static str> {
    let mut inside = false;
    for line in text.lines() {
        // an indented line continues a setting or is a sub setting of one
        if line.starts_with([' ', '\t']) && !line.trim_start().starts_with('[') {
            continue;
        }
        let line = line.trim();
        if let Some(rest) = line.strip_prefix('[') {
            let section = rest.split(']').next().unwrap_or_default().trim();
            let named = section
                .strip_prefix("profile")
                .filter(|rest| prefixed && rest.starts_with([' ', '\t']))
                .map(str::trim);
            inside = match named {
                Some(named) => named == profile,
                None => section == profile && (!prefixed || profile == "default"),
            };
        } else if inside {
            let key = line.split_once('=').map(|(key, _)| key.trim());
            let found = SETTINGS
                .iter()
                .find(|setting| key.is_some_and(|key| key.eq_ignore_ascii_case(setting)));
            if found.is_some() {
                return found.copied();
            }
        }
    }
    None
}

/// The place of the shared profile in the default chain.
#[derive(Debug, Clone)]
pub struct Profile(pub Context);

impl Provide for Profile {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(async move {
            Err(unsupported_profile(&self.0)
                .await
                .map_or(CredsError::NotConfigured, CredsError::Profile))
        })
    }
}
