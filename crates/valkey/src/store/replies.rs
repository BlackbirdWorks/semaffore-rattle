//! The replies of a server as the answers of the port.

use std::str::FromStr;

use sr_core::segments::{Command, MetaRead, Reply, SdkMeta, StoreError};
use sr_resp::{ServerError, Value};
use sr_time::Timestamp;

/// What the version key value is prefixed with, so it never equals the token of an absent key.
const VERSION_PREFIX: &str = "v:";
/// The fields a reader asks of the metadata hash (semaphore `redisproto.MetaReadFields`).
pub(super) const META_FIELDS: [&str; 6] = [
    "version",
    "updatedAt",
    "members",
    "layout",
    "mode",
    "pending",
];

/// The [`StoreError`] of the error reply of one command of a lookup call: `READONLY` is read-only, any other reply is
/// not an answer of the command.
fn reply_error(text: &[u8]) -> StoreError {
    if ServerError::parse(text).code() == Some("READONLY") {
        StoreError::ReadOnly
    } else {
        StoreError::Protocol
    }
}

/// The replies of the commands of a call (semaphore `decodeAll`): an error reply or a failed group fails its own
/// commands only; a reply of a shape its command does not return means the stream cannot be trusted, so the whole call
/// fails.
pub(super) fn decode_replies(
    commands: &[Command],
    values: Vec<Result<Value, StoreError>>,
) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
    if values.len() != commands.len() {
        return Err(StoreError::Protocol);
    }
    commands
        .iter()
        .zip(values)
        .map(|(command, value)| match value {
            Err(err) => Ok(Err(err)),
            Ok(Value::Error(text)) => Ok(Err(reply_error(&text))),
            Ok(value) => reply_of(command, value).map(Ok).ok_or(StoreError::Protocol),
        })
        .collect()
}

fn flag(item: &Value) -> Option<bool> {
    match item {
        Value::Integer(0) | Value::Boolean(false) => Some(false),
        Value::Integer(1) | Value::Boolean(true) => Some(true),
        _ => None,
    }
}

/// One reply by the shape of its command, `None` for a shape it never has.
fn reply_of(command: &Command, value: Value) -> Option<Reply> {
    match (command, value) {
        (Command::Exists { .. }, value) => flag(&value).map(Reply::Exists),
        (Command::Members { ids, .. }, Value::Array(items) | Value::Set(items))
            if items.len() == ids.len() =>
        {
            items
                .iter()
                .map(flag)
                .collect::<Option<Vec<_>>>()
                .map(Reply::Flags)
        }
        (Command::Members { .. }, _) => None,
    }
}

/// The version token of a value.
pub(super) fn token(bytes: &[u8]) -> String {
    format!("{VERSION_PREFIX}{}", String::from_utf8_lossy(bytes))
}

/// One `GET` reply of a version key: the token, `None` for a key that does not exist.
pub(super) fn decode_version(value: &Value) -> Result<Option<String>, StoreError> {
    match value {
        Value::Bulk(bytes) => Ok(Some(token(bytes))),
        Value::Null => Ok(None),
        Value::Error(_) => Err(StoreError::Unavailable),
        _ => Err(StoreError::Protocol),
    }
}

/// The shape that Go's `time.Parse(time.RFC3339Nano, ...)` accepts: `T` between date and time, and `Z` or `+hh:mm`.
fn is_rfc3339(text: &str) -> bool {
    if text.as_bytes().get(10) != Some(&b'T') {
        return false;
    }
    if text.ends_with('Z') {
        return true;
    }
    text.len()
        .checked_sub(6)
        .and_then(|at| text.get(at..))
        .is_some_and(|tail| tail.starts_with(['+', '-']) && tail.as_bytes().get(3) == Some(&b':'))
}

/// An error reply of a metadata read.
fn meta_error(text: &[u8]) -> MetaRead {
    let reply = ServerError::parse(text);
    match reply.code() {
        Some("WRONGTYPE") => MetaRead::Bad,
        Some("NOPERM") => MetaRead::Denied,
        _ if reply.message().contains("unknown command")
            || reply.message().contains("unknown subcommand") =>
        {
            MetaRead::Denied
        }
        _ => MetaRead::Failed,
    }
}

/// One `HMGET` reply of [`META_FIELDS`] as the metadata it holds (semaphore `redisproto.DecodeMetaReply`): none of the
/// fields is absent; only the pending mark is a segment written for the first time; the version, the time, the layout
/// and the mode must all be there and well formed (the count of members is optional), or the hash is bad.
pub(super) fn decode_meta(value: &Value) -> MetaRead {
    let items = match value {
        Value::Error(text) => return meta_error(text),
        Value::Array(items) if items.len() == META_FIELDS.len() => items,
        _ => return MetaRead::Bad,
    };
    let mut fields: Vec<Option<String>> = Vec::with_capacity(items.len());
    for item in items {
        match item {
            Value::Null => fields.push(None),
            Value::Bulk(bytes) => fields.push(Some(String::from_utf8_lossy(bytes).into_owned())),
            _ => return MetaRead::Bad,
        }
    }
    let [version, updated, members, layout, mode, pending] = fields.as_slice() else {
        return MetaRead::Bad;
    };
    let pending = pending.is_some();
    if [version, updated, members, layout, mode]
        .iter()
        .all(|field| field.is_none())
    {
        return if pending {
            MetaRead::Found(SdkMeta {
                version: None,
                updated_at: None,
                members: None,
                pending,
            })
        } else {
            MetaRead::Absent
        };
    }
    let (Some(version), Some(updated), Some(_), Some(_)) = (version, updated, layout, mode) else {
        return MetaRead::Bad;
    };
    let Ok(version) = version.parse::<i64>() else {
        return MetaRead::Bad;
    };
    // Go reads `time.RFC3339Nano`: a `T`, then `Z` or an offset with a colon; the parser takes more forms than that
    let Some(updated) = is_rfc3339(updated)
        .then(|| Timestamp::from_str(updated).ok())
        .flatten()
    else {
        return MetaRead::Bad;
    };
    let members = match members {
        Some(text) => match text.parse::<i64>() {
            Ok(count) => Some(count),
            Err(_) => return MetaRead::Bad,
        },
        None => None,
    };
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some(updated.to_string()),
        members,
        pending,
    })
}
