#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_crypto::hex::encode;
use sr_crypto::hmac::{hmac_sha256, HmacSha256};

struct Case {
    name: &'static str,
    key: Vec<u8>,
    data: Vec<u8>,
    mac: &'static str,
}

/// RFC 4231, section 4. Case 5 is published truncated to 128 bits.
fn published() -> Vec<Case> {
    vec![
        Case {
            name: "case 1",
            key: vec![0x0b; 20],
            data: b"Hi There".to_vec(),
            mac: "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
        },
        Case {
            name: "case 2, a key shorter than the output",
            key: b"Jefe".to_vec(),
            data: b"what do ya want for nothing?".to_vec(),
            mac: "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
        },
        Case {
            name: "case 3, combined length over one block",
            key: vec![0xaa; 20],
            data: vec![0xdd; 50],
            mac: "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe",
        },
        Case {
            name: "case 4",
            key: (1..=25).collect(),
            data: vec![0xcd; 50],
            mac: "82558a389a443c0ea4cc819899f2083a85f0faa3e578f8077a2e3ff46729665b",
        },
        Case {
            name: "case 5, truncated output",
            key: vec![0x0c; 20],
            data: b"Test With Truncation".to_vec(),
            mac: "a3b6167473100ee06e0c796c2955552b",
        },
        Case {
            name: "case 6, a key larger than a block",
            key: vec![0xaa; 131],
            data: b"Test Using Larger Than Block-Size Key - Hash Key First".to_vec(),
            mac: "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
        },
        Case {
            name: "case 7, key and data larger than a block",
            key: vec![0xaa; 131],
            data: b"This is a test using a larger than block-size key and a larger than block-size data. The key needs to be hashed before being used by the HMAC algorithm.".to_vec(),
            mac: "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2",
        },
    ]
}

fn pattern(length: u32) -> Vec<u8> {
    (0..length)
        .map(|i| u8::try_from((i * 31 + 7) % 256).unwrap())
        .collect()
}

/// Key length (bytes of 0xaa), message length (`pattern`) and the answer of `openssl dgst -sha256 -mac HMAC`.
const BY_LENGTH: &[(usize, u32, &str)] = &[
    (
        0,
        0,
        "b613679a0814d9ec772f95d778c35fc5ff1697c493715653c6c712144292c5ad",
    ),
    (
        1,
        1,
        "30509cf5de6ae1d0f2ba38f749640a22c43e13b49c1c92bb8c02fc55ab927272",
    ),
    (
        32,
        55,
        "081fa376ac511a7e8e1dca5474a19cf1a6f69dc31d7b35222d20ef8aee050336",
    ),
    (
        63,
        56,
        "1887c54395ab75c0257f11c89e3917353b48c5cf41ca232d3372892abdf796a5",
    ),
    (
        64,
        64,
        "6f08bea4bbc35875b70d1c5c2dec12ecddcd9de6367781c8540669971dfe374b",
    ),
    (
        65,
        65,
        "2e38704de528c077354263c8cfbae5d6e4b24c8e5fa1d29b31fc6e2381f8e608",
    ),
    (
        131,
        128,
        "7dac67bb76703a7f1c772123ed239cb62df763c0bef9de782b074989c327eaec",
    ),
    (
        20,
        300,
        "a0fa11000de1ce7bb5741ee76b429973af4c78950f3edf5a58bb7d98bc36ce46",
    ),
    (
        32,
        200,
        "6e7eb058c5006be1555e0581c89d509eba6e68a0ed3f02d0804e56184c8211ad",
    ),
];

#[test]
fn rfc_4231() {
    for case in published() {
        let mac = encode(&hmac_sha256(&case.key, &case.data));
        assert_eq!(mac.get(..case.mac.len()), Some(case.mac), "{}", case.name);
    }
}

#[test]
fn key_lengths_around_the_block() {
    for &(key, length, mac) in BY_LENGTH {
        let answer = hmac_sha256(&vec![0xaa; key], &pattern(length));
        assert_eq!(encode(&answer), mac, "key {key}, message {length}");
    }
}

#[test]
fn a_split_at_every_offset_equals_one_shot() {
    for case in published() {
        let whole = hmac_sha256(&case.key, &case.data);
        let started = HmacSha256::new(&case.key);
        for at in 0..=case.data.len() {
            let (head, tail) = case.data.split_at(at);
            let mut mac = started.clone();
            mac.update(head);
            mac.update(tail);
            assert_eq!(mac.finish(), whole, "{} split at {at}", case.name);
        }
    }
}
