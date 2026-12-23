//! The start log of the keys that are ignored (see [`sr_config::Bootstrap::ignored`]).

use sr_config::IgnoredKey;
use sr_log::{Logger, Value};

/// The most paths one line holds; `more` counts the rest.
const SHOWN: usize = 200;

/// Logs the ignored keys in one `warn` line, sorted, by path, never by value; nothing when there are none.
pub fn warn(log: &Logger, ignored: &[IgnoredKey]) {
    if ignored.is_empty() {
        return;
    }
    let mut keys: Vec<String> = ignored.iter().map(ToString::to_string).collect();
    keys.sort_unstable();
    let more = keys.len().saturating_sub(SHOWN);
    keys.truncate(SHOWN);
    log.at("semaffore::unapplied").warn(
        "bootstrap keys not supported by this relay are ignored",
        &[
            ("keys", Value::display(keys.join(","))),
            ("total", Value::from(ignored.len())),
            ("more", Value::from(more)),
        ],
    );
}
