use sr_crypto::fnv::{bucket, fnv1a32, Fnv1a32};

#[test]
fn published_fnv_1a_vectors() {
    let cases: [(&str, &str, u32); 4] = [
        ("empty", "", 0x811c_9dc5),
        ("one letter", "a", 0xe40c_292c),
        ("another letter", "b", 0xe70c_2de5),
        ("a word", "foobar", 0xbf9c_f968),
    ];
    for (name, text, hash) in cases {
        assert_eq!(fnv1a32(text.as_bytes()), hash, "{name}");
    }
}

#[test]
fn a_split_at_every_offset_equals_one_shot() {
    let data = b"flag-a user-1 \x00\xff";
    for at in 0..=data.len() {
        let (head, tail) = data.split_at(at);
        let mut hash = Fnv1a32::new();
        hash.update(head);
        hash.update(tail);
        assert_eq!(hash.finish(), fnv1a32(data), "split at {at}");
    }
    assert_eq!(Fnv1a32::default().finish(), fnv1a32(b""));
}

/// The flag and bucketing keys of semaffore's rollout rows, with the buckets worked out apart from this code.
#[test]
fn buckets_the_flag_key_then_the_bucketing_key() {
    struct Case {
        name: &'static str,
        flag: &'static str,
        key: &'static str,
        modulus: u32,
        bucket: u32,
    }
    let case = |name, flag, key, modulus, bucket| Case {
        name,
        flag,
        key,
        modulus,
        bucket,
    };
    let cases = [
        case("an uneven split", "my-flag", "user-1", 100000, 33501),
        case("one share holds all", "my-flag", "user-2", 100000, 644),
        case("no flag key and no bucketing key", "", "", 100100, 72361),
        case("a sum of one", "other-flag", "user-3", 1000, 129),
        case("a sum of one bucket", "my-flag", "user-1", 0, 0),
        case("a modulus of one", "my-flag", "user-1", 1, 0),
        case(
            "the whole range",
            "flag-a",
            "user-1",
            4294967295,
            1222496636,
        ),
        case("percent", "flag-a", "user-1", 100, 36),
        case("letters beyond ascii", "drapeau-é", "用户", 100000, 88426),
    ];
    for case in cases {
        let found = bucket(case.flag, case.key, case.modulus);
        assert_eq!(found, case.bucket, "{}", case.name);
    }
}
