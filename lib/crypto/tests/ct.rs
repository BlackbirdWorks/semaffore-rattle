use sr_crypto::ct::eq;

#[test]
fn equal_only_for_the_same_bytes() {
    struct Case {
        name: &'static str,
        left: &'static [u8],
        right: &'static [u8],
        equal: bool,
    }
    let case = |name, left, right, equal| Case {
        name,
        left,
        right,
        equal,
    };
    let cases: [Case; 9] = [
        case("both empty", b"", b"", true),
        case("empty against one", b"", b"a", false),
        case("same", b"abcdef", b"abcdef", true),
        case("first differs", b"abcdef", b"Abcdef", false),
        case("last differs", b"abcdef", b"abcdeF", false),
        case("a prefix", b"abc", b"abcdef", false),
        case("longer by a zero", b"abc", b"abc\0", false),
        case("differences that cancel", &[1, 1], &[0, 0], false),
        case("high bit", &[0x80], &[0x00], false),
    ];
    for case in cases {
        assert_eq!(eq(case.left, case.right), case.equal, "{}", case.name);
        assert_eq!(eq(case.right, case.left), case.equal, "{}", case.name);
    }
}

#[test]
fn every_single_bit_flip_is_seen() {
    let base = [0x5a_u8; 40];
    for at in 0..base.len() {
        for bit in 0..8 {
            let mut other = base;
            if let Some(byte) = other.get_mut(at) {
                *byte ^= 1 << bit;
            }
            assert!(!eq(&base, &other), "byte {at} bit {bit}");
        }
    }
}
