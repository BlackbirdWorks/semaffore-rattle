//! The checksums an answer of S3 may carry, as the SDK checks them.

use sr_crypto::base64::Encoding;
use sr_crypto::sha1::sha1;
use sr_crypto::sha256::sha256;
use sr_http1::HeaderMap;

/// A reflected CRC of up to 64 bits, one byte at a time over a table of the polynomial.
fn crc(body: &[u8], polynomial: u64, mask: u64) -> u64 {
    let table: Vec<u64> = (0..256_u64)
        .map(|byte| {
            (0..8).fold(byte, |value, _| {
                if value & 1 == 1 {
                    (value >> 1) ^ polynomial
                } else {
                    value >> 1
                }
            })
        })
        .collect();
    body.iter().fold(mask, |value, &byte| {
        let index = usize::from(value.to_le_bytes()[0] ^ byte);
        table.get(index).copied().unwrap_or_default() ^ (value >> 8)
    }) ^ mask
}

fn crc32(body: &[u8], polynomial: u64) -> Vec<u8> {
    let value = crc(body, polynomial, 0xffff_ffff);
    value.to_be_bytes().get(4..).unwrap_or_default().to_vec()
}

type Digest = fn(&[u8]) -> Vec<u8>;

/// In the order the SDK prefers them.
const KINDS: [(&str, Digest); 5] = [
    ("x-amz-checksum-crc64nvme", |body| {
        crc(body, 0x9a6c_9329_ac4b_c9b5, u64::MAX)
            .to_be_bytes()
            .to_vec()
    }),
    ("x-amz-checksum-crc32c", |body| crc32(body, 0x82f6_3b78)),
    ("x-amz-checksum-crc32", |body| crc32(body, 0xedb8_8320)),
    ("x-amz-checksum-sha1", |body| sha1(body).to_vec()),
    ("x-amz-checksum-sha256", |body| sha256(body).to_vec()),
];

/// Whether `body` has the checksum `headers` name. An answer with none passes, and so does a composite checksum of a
/// multipart upload (`…-N`), which is not of the whole object.
pub(crate) fn matches(headers: &HeaderMap, body: &[u8]) -> bool {
    KINDS
        .iter()
        .find_map(|(name, digest)| headers.get(name).map(|given| (given, digest)))
        .is_none_or(|(given, digest)| {
            given.contains(&b'-') || Encoding::Standard.encode(&digest(body)).as_bytes() == given
        })
}
