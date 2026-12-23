//! The bootstrap file.

/// Whether `name` matches `^[a-z][a-z0-9-]{0,62}$`, the name rule of semaphore (`flagspec.ValidName`) for flag sets,
/// connections and segments. The name `@public` of the merged public flag set can never match.
#[must_use]
pub fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && name.len() <= 63
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}
