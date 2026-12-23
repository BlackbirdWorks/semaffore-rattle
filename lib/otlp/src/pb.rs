//! Protobuf wire encoding. Encode only; the callers bound how deep messages nest.

const VARINT: u32 = 0;
const FIXED64: u32 = 1;
const LEN: u32 = 2;
const FIXED32: u32 = 5;

/// A protobuf message being written.
///
/// The plain field methods follow proto3 and leave a default value out; the `_present` ones write it, as a `oneof`,
/// an `optional` or a repeated element needs.
#[derive(Debug, Default)]
pub struct Writer {
    out: Vec<u8>,
}

impl Writer {
    /// An empty message.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The encoded bytes.
    #[must_use]
    pub fn finish(self) -> Vec<u8> {
        self.out
    }

    /// A base-128 varint without a tag.
    pub fn varint(&mut self, mut value: u64) {
        while value >= 0x80 {
            // the low seven bits and the continuation bit always fit a byte
            self.out.push(low_byte(value) | 0x80);
            value >>= 7;
        }
        self.out.push(low_byte(value));
    }

    fn tag(&mut self, field: u32, wire: u32) {
        self.varint((u64::from(field) << 3) | u64::from(wire));
    }

    fn length(&mut self, field: u32, len: usize) {
        self.tag(field, LEN);
        self.varint(u64::try_from(len).unwrap_or(u64::MAX));
    }

    /// An unsigned varint field.
    pub fn uint(&mut self, field: u32, value: u64) {
        if value != 0 {
            self.uint_present(field, value);
        }
    }

    /// An unsigned varint field, written even when zero.
    pub fn uint_present(&mut self, field: u32, value: u64) {
        self.tag(field, VARINT);
        self.varint(value);
    }

    /// An `int64` field written even when zero; a negative value takes its two's complement.
    pub fn int_present(&mut self, field: u32, value: i64) {
        self.uint_present(field, u64::from_le_bytes(value.to_le_bytes()));
    }

    /// A `fixed32` field.
    pub fn fixed32(&mut self, field: u32, value: u32) {
        if value != 0 {
            self.tag(field, FIXED32);
            self.out.extend_from_slice(&value.to_le_bytes());
        }
    }

    /// A `fixed64` field.
    pub fn fixed64(&mut self, field: u32, value: u64) {
        if value != 0 {
            self.fixed64_present(field, value);
        }
    }

    /// A `fixed64` or `sfixed64` field, written even when zero.
    pub fn fixed64_present(&mut self, field: u32, value: u64) {
        self.tag(field, FIXED64);
        self.out.extend_from_slice(&value.to_le_bytes());
    }

    /// A `double` field, written even when zero.
    pub fn double_present(&mut self, field: u32, value: f64) {
        self.fixed64_present(field, value.to_bits());
    }

    /// A `bytes` field.
    pub fn bytes(&mut self, field: u32, value: &[u8]) {
        if !value.is_empty() {
            self.bytes_present(field, value);
        }
    }

    /// A `bytes` field, written even when empty.
    pub fn bytes_present(&mut self, field: u32, value: &[u8]) {
        self.length(field, value.len());
        self.out.extend_from_slice(value);
    }

    /// A `string` field.
    pub fn string(&mut self, field: u32, value: &str) {
        self.bytes(field, value.as_bytes());
    }

    /// A nested message, written even when empty.
    pub fn message(&mut self, field: u32, body: impl FnOnce(&mut Writer)) {
        let mut inner = Writer::new();
        body(&mut inner);
        self.bytes_present(field, &inner.out);
    }

    /// A packed repeated varint field.
    pub fn packed_varint(&mut self, field: u32, values: &[u64]) {
        let mut inner = Writer::new();
        for value in values {
            inner.varint(*value);
        }
        self.bytes(field, &inner.out);
    }

    /// A packed repeated `fixed64` field.
    pub fn packed_fixed64(&mut self, field: u32, values: &[u64]) {
        let mut inner = Vec::new();
        for value in values {
            inner.extend_from_slice(&value.to_le_bytes());
        }
        self.bytes(field, &inner);
    }

    /// A packed repeated `double` field.
    pub fn packed_double(&mut self, field: u32, values: &[f64]) {
        let mut inner = Vec::new();
        for value in values {
            inner.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        self.bytes(field, &inner);
    }
}

fn low_byte(value: u64) -> u8 {
    let [byte, ..] = value.to_le_bytes();
    byte & 0x7f | if value < 0x80 { 0 } else { 0x80 }
}
