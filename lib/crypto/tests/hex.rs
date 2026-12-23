use sr_crypto::hex::{decode, encode, DecodeError};

struct Case {
    name: &'static str,
    bytes: &'static [u8],
    text: &'static str,
}

const PAIRS: &[Case] = &[
    Case {
        name: "empty",
        bytes: b"",
        text: "",
    },
    Case {
        name: "zero byte",
        bytes: &[0],
        text: "00",
    },
    Case {
        name: "every nibble",
        bytes: &[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
        text: "0123456789abcdef",
    },
    Case {
        name: "high bytes",
        bytes: &[0xff, 0x80, 0x7f],
        text: "ff807f",
    },
];

#[test]
fn encodes_lower_case() {
    for case in PAIRS {
        assert_eq!(encode(case.bytes), case.text, "{}", case.name);
    }
}

#[test]
fn decodes_either_case() {
    for case in PAIRS {
        assert_eq!(decode(case.text), Ok(case.bytes.to_vec()), "{}", case.name);
        let upper = case.text.to_ascii_uppercase();
        assert_eq!(decode(&upper), Ok(case.bytes.to_vec()), "{}", case.name);
    }
}

#[test]
fn every_byte_round_trips() {
    let all: Vec<u8> = (0..=255).collect();
    assert_eq!(decode(&encode(&all)), Ok(all));
}

#[test]
fn refuses_what_is_not_hex() {
    struct Bad {
        name: &'static str,
        text: &'static str,
        error: DecodeError,
    }
    let cases = [
        Bad {
            name: "one digit",
            text: "a",
            error: DecodeError::OddLength,
        },
        Bad {
            name: "three digits",
            text: "abc",
            error: DecodeError::OddLength,
        },
        Bad {
            name: "bad first",
            text: "g0",
            error: DecodeError::InvalidByte { index: 0 },
        },
        Bad {
            name: "bad second",
            text: "0g",
            error: DecodeError::InvalidByte { index: 1 },
        },
        Bad {
            name: "bad later",
            text: "00 1",
            error: DecodeError::InvalidByte { index: 2 },
        },
        Bad {
            name: "below 0",
            text: "/0",
            error: DecodeError::InvalidByte { index: 0 },
        },
        Bad {
            name: "after 9",
            text: ":0",
            error: DecodeError::InvalidByte { index: 0 },
        },
        Bad {
            name: "before A",
            text: "@0",
            error: DecodeError::InvalidByte { index: 0 },
        },
        Bad {
            name: "before a",
            text: "`0",
            error: DecodeError::InvalidByte { index: 0 },
        },
        Bad {
            name: "not ascii",
            text: "é",
            error: DecodeError::InvalidByte { index: 0 },
        },
    ];
    for case in cases {
        assert_eq!(decode(case.text), Err(case.error), "{}", case.name);
    }
}

#[test]
fn errors_read_as_lower_case_sentences() {
    let cases: [(&str, DecodeError, &str); 2] = [
        ("odd", DecodeError::OddLength, "hex text has an odd length"),
        (
            "byte",
            DecodeError::InvalidByte { index: 3 },
            "byte 3 is not a hex digit",
        ),
    ];
    for (name, error, message) in cases {
        let error: &dyn std::error::Error = &error;
        assert_eq!(error.to_string(), message, "{name}");
    }
}
