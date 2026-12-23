//! Helpers shared by the tests.
#![allow(dead_code, clippy::unwrap_used, clippy::indexing_slicing)]

use sr_otel::Variables;
use sr_otlp::common::{Resource, Value};

pub fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

pub fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => format!("{other:?}"),
    }
}

pub fn attr(res: &Resource, key: &str) -> Option<String> {
    res.attributes()
        .iter()
        .find(|pair| pair.key() == key)
        .map(|pair| text(pair.value()))
}

pub fn decode(encoded: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard
        .decode(encoded)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}
