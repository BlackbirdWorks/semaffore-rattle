//! The version of the headers and of `--version`: the one a release build sets, else semaffore's own.

use sr_http::server::{Settings, VERSION};

/// `SEMAFFORE_VERSION` at build time (the tag without the `v`), else the version of semaffore's workspace.
#[test]
fn the_version_is_the_release_one_or_semaffores_own() {
    let want = option_env!("SEMAFFORE_VERSION").unwrap_or("0.1.0");
    assert_eq!(VERSION, want);
    assert_eq!(Settings::default().version, format!("v{want}"));
}
