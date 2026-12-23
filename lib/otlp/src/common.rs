//! `opentelemetry/proto/common/v1/common.proto` and `resource/v1/resource.proto`
//! (`opentelemetry-proto` 0.33.1, `proto/tonic/opentelemetry.proto.{common,resource}.v1.rs`).

use crate::pb::Writer;

/// Values nested deeper than this are written empty, so encoding never recurses without bound.
pub const MAX_DEPTH: usize = 32;

/// `AnyValue`.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// Text.
    String(String),
    /// A flag.
    Bool(bool),
    /// A whole number.
    Int(i64),
    /// A number with a fraction.
    Double(f64),
    /// A list.
    Array(Vec<Value>),
    /// Named values.
    KvList(Vec<KeyValue>),
    /// Raw bytes.
    Bytes(Vec<u8>),
}

impl Value {
    /// The `AnyValue` message of this value.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut writer = Writer::new();
        self.write(&mut writer, 0);
        writer.finish()
    }

    fn write(&self, out: &mut Writer, depth: usize) {
        if depth >= MAX_DEPTH {
            return;
        }
        let next = depth.saturating_add(1);
        match self {
            Self::String(text) => out.bytes_present(1, text.as_bytes()),
            Self::Bool(flag) => out.uint_present(2, u64::from(*flag)),
            Self::Int(number) => out.int_present(3, *number),
            Self::Double(number) => out.double_present(4, *number),
            Self::Array(values) => out.message(5, |list| {
                for value in values {
                    list.message(1, |item| value.write(item, next));
                }
            }),
            Self::KvList(pairs) => out.message(6, |list| {
                for pair in pairs {
                    list.message(1, |item| pair.write_at(item, next));
                }
            }),
            Self::Bytes(bytes) => out.bytes_present(7, bytes),
        }
    }
}

/// `KeyValue`.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyValue {
    key: String,
    value: Value,
}

impl KeyValue {
    /// A named value.
    #[must_use]
    pub fn new(key: impl Into<String>, value: Value) -> Self {
        Self {
            key: key.into(),
            value,
        }
    }

    /// The name.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The value.
    #[must_use]
    pub fn value(&self) -> &Value {
        &self.value
    }

    fn write_at(&self, out: &mut Writer, depth: usize) {
        out.string(1, &self.key);
        out.message(2, |value| self.value.write(value, depth));
    }
}

/// Write each pair as a repeated message of `field`.
pub(crate) fn write_attributes(out: &mut Writer, field: u32, attributes: &[KeyValue]) {
    for pair in attributes {
        out.message(field, |item| pair.write_at(item, 0));
    }
}

/// `Resource`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Resource {
    attributes: Vec<KeyValue>,
}

impl Resource {
    /// A resource of these attributes, in this order.
    #[must_use]
    pub fn new(attributes: Vec<KeyValue>) -> Self {
        Self { attributes }
    }

    /// The attributes.
    #[must_use]
    pub fn attributes(&self) -> &[KeyValue] {
        &self.attributes
    }

    /// Set an attribute, replacing one of the same name.
    pub fn set(&mut self, key: &str, value: Value) {
        match self.attributes.iter_mut().find(|pair| pair.key == key) {
            Some(pair) => pair.value = value,
            None => self.attributes.push(KeyValue::new(key, value)),
        }
    }

    pub(crate) fn write(&self, out: &mut Writer) {
        write_attributes(out, 1, &self.attributes);
    }
}

/// `InstrumentationScope` with a name only, which is all the relay sets.
pub(crate) fn write_scope(out: &mut Writer, name: &str) {
    out.message(1, |scope| scope.string(1, name));
}
