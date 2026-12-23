#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_crypto::hex::encode;
use sr_crypto::sha1::{sha1, Sha1};

struct Case {
    name: &'static str,
    message: Vec<u8>,
    digest: &'static str,
}

fn case(name: &'static str, message: impl Into<Vec<u8>>, digest: &'static str) -> Case {
    Case {
        name,
        message: message.into(),
        digest,
    }
}

/// The examples of FIPS 180 and NIST.
fn published() -> Vec<Case> {
    vec![
        case("empty", "", "da39a3ee5e6b4b0d3255bfef95601890afd80709"),
        case("abc", "abc", "a9993e364706816aba3e25717850c26c9cd0d89d"),
        case(
            "448 bits",
            "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1",
        ),
        case(
            "896 bits",
            "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu",
            "a49b2446a02c645bf419f995b67091253a04a259",
        ),
        case("a million a", vec![b'a'; 1_000_000], "34aa973cd4c4daa4f61eeb2bdbad27316534016f"),
    ]
}

fn pattern(length: u32) -> Vec<u8> {
    (0..length)
        .map(|i| u8::try_from((i * 31 + 7) % 256).unwrap())
        .collect()
}

/// Lengths and digests of `pattern`, as `sha1sum` prints them.
const BY_LENGTH: &[(u32, &str)] = &[
    (0, "da39a3ee5e6b4b0d3255bfef95601890afd80709"),
    (1, "5d1be7e9dda1ee8896be5b7e34a85ee16452a7b4"),
    (2, "7878ac025cfe0384191ff21ebb1627fd25f8a60c"),
    (3, "d2df16b976a43628c63ea246436fccf6d7635d09"),
    (4, "d4f9ceaade7da644940e6e48e5f6f3df890012e5"),
    (31, "8a3cfab36a8e4e5510d5800dd0063725f29c614f"),
    (54, "d55036939dd1f1b82217b436fd60b32b5d015ab1"),
    (55, "749bbefb28edc4638b28b2b9a9e03ab9a4032b90"),
    (56, "a5b6e9c29d201c774753ff8e7fb64931656f5e63"),
    (57, "eb0737bed5451790722b2df351829ce117e3d9dd"),
    (63, "d1a454409359fc372b4d22b3cea6488d6ba1be00"),
    (64, "39a0d8b645ad85f1f976731ed112ac9455e28b78"),
    (65, "d0c96e18890114a14716e9686528d2e3fdba8d9e"),
    (119, "562ecf8a430f8e1056e3619bae33628e9a1d0a4e"),
    (120, "353f6d2bf0e91aa91b74a2e0b3f297510f7d825f"),
    (127, "bebc42d2d3d1e5fb8ad8895c2dcef2d68a6c279a"),
    (128, "0060f2a7e34b6e4d459f560197ef93243732a400"),
    (129, "3a16082d1bf09b604907ec6908b9893ca3e937c0"),
    (191, "90d881e31a36af55e527ceb7f011b051a6dd4ac2"),
    (192, "9d9112152625f518fae155f757471e6564167ac8"),
    (200, "9194d8145e556594766df1e7699e2dfda424d1ee"),
    (255, "f469c0183d0b5f087087d696bdda863ffcce6de6"),
    (256, "4408d62c2a3b36fd719686a008d3c873b7e89ff2"),
    (299, "e606bac6bd8401afb2691b0e7d92a30bc492d23a"),
    (300, "92de59cf7739d2cf8c2598a6c55b469c29ff92b6"),
];

#[test]
fn published_vectors() {
    for case in published() {
        assert_eq!(encode(&sha1(&case.message)), case.digest, "{}", case.name);
    }
}

#[test]
fn lengths_around_the_block_boundaries() {
    for &(length, digest) in BY_LENGTH {
        assert_eq!(encode(&sha1(&pattern(length))), digest, "length {length}");
    }
}

#[test]
fn a_split_at_every_offset_equals_one_shot() {
    for length in [0, 1, 55, 64, 65, 129, 300] {
        let message = pattern(length);
        let whole = sha1(&message);
        for at in 0..=message.len() {
            let (head, tail) = message.split_at(at);
            let mut hasher = Sha1::new();
            hasher.update(head);
            hasher.update(tail);
            assert_eq!(hasher.finish(), whole, "length {length} split at {at}");
        }
    }
}

#[test]
fn many_small_updates_and_a_clone() {
    let message = pattern(300);
    let mut hasher = Sha1::default();
    for chunk in message.chunks(7) {
        hasher.update(chunk);
        hasher.update(b"");
    }
    assert_eq!(hasher.clone().finish(), sha1(&message));
    assert_eq!(hasher.finish(), sha1(&message));
}
