#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_crypto::hex::encode;
use sr_crypto::sha256::{sha256, Sha256};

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
        case("empty", "", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
        case("abc", "abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
        case(
            "448 bits",
            "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
        ),
        case(
            "896 bits",
            "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu",
            "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1",
        ),
        case("a million a", vec![b'a'; 1_000_000], "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"),
    ]
}

fn pattern(length: u32) -> Vec<u8> {
    (0..length)
        .map(|i| u8::try_from((i * 31 + 7) % 256).unwrap())
        .collect()
}

/// Lengths and digests of `pattern`, as `sha256sum` prints them.
const BY_LENGTH: &[(u32, &str)] = &[
    (
        0,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    ),
    (
        1,
        "ca358758f6d27e6cf45272937977a748fd88391db679ceda7dc7bf1f005ee879",
    ),
    (
        2,
        "140d811b81973993df99b8b1742b383ab83f6f52bf7af850812e7bba02ff11da",
    ),
    (
        3,
        "647674a296197442f518bcca323ec605dd8d098b2d4f22ee1fdcdd2bb753a189",
    ),
    (
        4,
        "b999f79c534a332dfb989ab78cda3d1967c16133ca1d668cf62737f8d768962f",
    ),
    (
        31,
        "5e5f9fa56d6337115e86a2508477e87c7d5296d0b0743ecfde2d0caeed2db37d",
    ),
    (
        54,
        "c802146d5788fb540fbf29d8ff485730ad10f4f13b78961c032e78691b582647",
    ),
    (
        55,
        "8aa994584139d128848eeebc4e815639ba5ab6e6e39574195a63ac4f14f7c43b",
    ),
    (
        56,
        "ad574708f75c044c9b85de64cb568ee7711ff4f36448c6242f053ba8f6cc2b63",
    ),
    (
        57,
        "5b46e502092be01b1100193e089fdda95638c12e19a1d24f308eb2c3d3ae849d",
    ),
    (
        63,
        "280ed3e8ff1df845b2e7dfe6ac6cee817bef20e783cc65abc41b818b4d2fe076",
    ),
    (
        64,
        "c6ab9724ade5b6a7a1edfffb12f3aa9181351355af8fd08c919952ad211339dd",
    ),
    (
        65,
        "788367c73c7ddf4c53f65e68cc0d943e6227ab55b0e78ba63ace822b1c6301c0",
    ),
    (
        119,
        "3d610547d68216dedf7435a4fb6260353911f6b3fd3f18805ddb8be285d726fe",
    ),
    (
        120,
        "1f80156a804cb7862ad113e8200e9d74499723e7c7854d5f48776d3148e09656",
    ),
    (
        127,
        "192409cd280e14b743642ad1343fbd3e82d9305de72c078117745a679210cc3d",
    ),
    (
        128,
        "cc548ca2dec1f6fe4f58b2e27aa9c7521607df1130d140b55a4dad0665302356",
    ),
    (
        129,
        "81e89a7b2911aaa7795f9e3d4910cb47d6cd2b00d83b8399481527261a1a7519",
    ),
    (
        191,
        "2a30958d124d569d0a4832c608c772181557edbae684ff368be6592d3bf500c7",
    ),
    (
        192,
        "6e3a9b4ecba7af3a46e4f5c90fe02c99b5715144444b38049a42ac8313b30346",
    ),
    (
        200,
        "44cae5223d431caed4a9e32271d6abf17c3f2f4abac45fcdb48a99fcc6072a09",
    ),
    (
        255,
        "c9241bc45a34a7e4028b10346f6edc6336c11c4e2484dff4e4cff74a003b6da1",
    ),
    (
        256,
        "c8c6e02d597fa6c407a5fec30c981c7bbad08972240eea89841b8f37e2fbf32c",
    ),
    (
        299,
        "22f2b4feb869540ec94834b3eb0907bffd987c9fd4eb6181feedf0fb9c529789",
    ),
    (
        300,
        "4ebe2a8bd5ece93fb899b68e8a5fe64464b2058a5ddca6c079bc907930aa3003",
    ),
];

#[test]
fn published_vectors() {
    for case in published() {
        assert_eq!(encode(&sha256(&case.message)), case.digest, "{}", case.name);
    }
}

#[test]
fn lengths_around_the_block_boundaries() {
    for &(length, digest) in BY_LENGTH {
        assert_eq!(encode(&sha256(&pattern(length))), digest, "length {length}");
    }
}

#[test]
fn a_split_at_every_offset_equals_one_shot() {
    for length in [0, 1, 55, 64, 65, 129, 300] {
        let message = pattern(length);
        let whole = sha256(&message);
        for at in 0..=message.len() {
            let (head, tail) = message.split_at(at);
            let mut hasher = Sha256::new();
            hasher.update(head);
            hasher.update(tail);
            assert_eq!(hasher.finish(), whole, "length {length} split at {at}");
        }
    }
}

#[test]
fn many_small_updates_and_a_clone() {
    let message = pattern(300);
    let mut hasher = Sha256::default();
    for chunk in message.chunks(7) {
        hasher.update(chunk);
        hasher.update(b"");
    }
    assert_eq!(hasher.clone().finish(), sha256(&message));
    assert_eq!(hasher.finish(), sha256(&message));
}
