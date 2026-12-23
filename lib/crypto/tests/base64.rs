#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_crypto::base64::{DecodeError, Encoding};

const ALL: [Encoding; 4] = [
    Encoding::Standard,
    Encoding::StandardNoPad,
    Encoding::UrlSafe,
    Encoding::UrlSafeNoPad,
];

/// RFC 4648, section 10: plain text and its padded form.
const RFC: &[(&str, &str)] = &[
    ("", ""),
    ("f", "Zg=="),
    ("fo", "Zm8="),
    ("foo", "Zm9v"),
    ("foob", "Zm9vYg=="),
    ("fooba", "Zm9vYmE="),
    ("foobar", "Zm9vYmFy"),
];

fn pattern(length: u32) -> Vec<u8> {
    (0..length)
        .map(|i| u8::try_from((i * 31 + 7) % 256).unwrap())
        .collect()
}

/// Lengths of `pattern` and what `base64 -w0` prints for them.
const BY_LENGTH: &[(u32, &str)] = &[
    (0, ""),
    (1, "Bw=="),
    (2, "ByY="),
    (3, "ByZF"),
    (4, "ByZFZA=="),
    (5, "ByZFZIM="),
    (6, "ByZFZIOi"),
    (47, "ByZFZIOiweD/Hj1ce5q52PcWNVRzkrHQ7w4tTGuKqcjnBiVEY4KhwN/+HTxbepk="),
    (48, "ByZFZIOiweD/Hj1ce5q52PcWNVRzkrHQ7w4tTGuKqcjnBiVEY4KhwN/+HTxbepm4"),
    (49, "ByZFZIOiweD/Hj1ce5q52PcWNVRzkrHQ7w4tTGuKqcjnBiVEY4KhwN/+HTxbepm41w=="),
    (100, "ByZFZIOiweD/Hj1ce5q52PcWNVRzkrHQ7w4tTGuKqcjnBiVEY4KhwN/+HTxbepm41/YVNFNykbDP7g0sS2qJqMfmBSRDYoGgv979HDtaeZi31vUUM1JxkK/O7QwrSmmIp8blBA=="),
    (300, "ByZFZIOiweD/Hj1ce5q52PcWNVRzkrHQ7w4tTGuKqcjnBiVEY4KhwN/+HTxbepm41/YVNFNykbDP7g0sS2qJqMfmBSRDYoGgv979HDtaeZi31vUUM1JxkK/O7QwrSmmIp8blBCNCYYCfvt38GzpZeJe21fQTMlFwj67N7AsqSWiHpsXkAyJBYH+evdz7GjlYd5a11PMSMVBvjq3M6wopSGeGpcTjAiFAX36dvNv6GThXdpW00/IRME9ujazL6gkoR2aFpMPiASA/Xn2cu9r5GDdWdZSz0vEQL05tjKvK6QgnRmWEo8LhAB8+XXybutn4FzZVdJOy0fAPLk1si6rJ6AcmRWSDosHg/x49XHuaudj3FjVUc5Kx0O8OLUxriqnI5wYlRGOCocDf/h08"),
];

/// The form `encoding` gives to what the standard padded alphabet writes as `standard`.
fn in_form(encoding: Encoding, standard: &str) -> String {
    match encoding {
        Encoding::Standard => standard.to_owned(),
        Encoding::StandardNoPad => standard.trim_end_matches('=').to_owned(),
        Encoding::UrlSafe => standard.replace('+', "-").replace('/', "_"),
        Encoding::UrlSafeNoPad => standard
            .trim_end_matches('=')
            .replace('+', "-")
            .replace('/', "_"),
    }
}

#[test]
fn rfc_4648_vectors_both_ways() {
    for encoding in ALL {
        for &(plain, standard) in RFC {
            let text = in_form(encoding, standard);
            assert_eq!(
                encoding.encode(plain.as_bytes()),
                text,
                "{encoding:?} {plain:?}"
            );
            let back = Ok(plain.as_bytes().to_vec());
            assert_eq!(encoding.decode(&text), back, "{encoding:?} {plain:?}");
        }
    }
}

#[test]
fn the_system_tool_agrees() {
    for encoding in ALL {
        for &(length, standard) in BY_LENGTH {
            let text = in_form(encoding, standard);
            let bytes = pattern(length);
            assert_eq!(
                encoding.encode(&bytes),
                text,
                "{encoding:?} length {length}"
            );
            assert_eq!(
                encoding.decode(&text),
                Ok(bytes),
                "{encoding:?} length {length}"
            );
        }
    }
}

#[test]
fn every_length_and_byte_round_trips() {
    for encoding in ALL {
        for length in 0..=300 {
            let bytes = pattern(length);
            let text = encoding.encode(&bytes);
            assert_eq!(
                encoding.decode(&text),
                Ok(bytes),
                "{encoding:?} length {length}"
            );
        }
    }
}

#[test]
fn the_last_two_symbols_differ_by_alphabet() {
    let cases = [
        (Encoding::Standard, "+/8="),
        (Encoding::StandardNoPad, "+/8"),
        (Encoding::UrlSafe, "-_8="),
        (Encoding::UrlSafeNoPad, "-_8"),
    ];
    for (encoding, text) in cases {
        assert_eq!(encoding.encode(&[0xfb, 0xff]), text, "{encoding:?}");
        assert_eq!(encoding.decode(text), Ok(vec![0xfb, 0xff]), "{encoding:?}");
    }
}

#[test]
fn refuses_what_is_not_canonical() {
    use DecodeError::{InvalidByte, InvalidLastSymbol, InvalidLength, InvalidPadding};
    use Encoding::{Standard, StandardNoPad, UrlSafe, UrlSafeNoPad};

    struct Case {
        name: &'static str,
        encoding: Encoding,
        text: &'static str,
        error: DecodeError,
    }
    let case = |name, encoding, text, error| Case {
        name,
        encoding,
        text,
        error,
    };
    let cases = [
        case("padding missing", Standard, "Zg", InvalidPadding),
        case("padding short", Standard, "Zg=", InvalidPadding),
        case("padding long", Standard, "Zg===", InvalidPadding),
        case("three pads", Standard, "Zg======", InvalidPadding),
        case(
            "padding after a whole group",
            Standard,
            "Zm9v=",
            InvalidPadding,
        ),
        case("a group of padding", Standard, "Zm9v====", InvalidPadding),
        case("only padding", Standard, "====", InvalidPadding),
        case("padding missing, url", UrlSafe, "Zm8", InvalidPadding),
        case(
            "padding where none goes",
            StandardNoPad,
            "Zg==",
            InvalidPadding,
        ),
        case(
            "padding where none goes, url",
            UrlSafeNoPad,
            "Zm8=",
            InvalidPadding,
        ),
        case("one symbol", StandardNoPad, "Z", InvalidLength),
        case("five symbols", UrlSafeNoPad, "Zm9vY", InvalidLength),
        case("one symbol, padded", Standard, "Z==", InvalidLength),
        case(
            "padding inside",
            Standard,
            "Zg==Zg==",
            InvalidByte { index: 2 },
        ),
        case("a space", Standard, "Zm 9", InvalidByte { index: 2 }),
        case("a line break", Standard, "Zm9v\n", InvalidByte { index: 4 }),
        case(
            "url letters in standard",
            Standard,
            "-_8=",
            InvalidByte { index: 0 },
        ),
        case(
            "url letter in standard",
            StandardNoPad,
            "A_",
            InvalidByte { index: 1 },
        ),
        case(
            "standard letters in url",
            UrlSafe,
            "+/8=",
            InvalidByte { index: 0 },
        ),
        case(
            "standard letter in url",
            UrlSafeNoPad,
            "A/",
            InvalidByte { index: 1 },
        ),
        case("not ascii", Standard, "Zg\u{e9}", InvalidByte { index: 2 }),
        case(
            "trailing bits of one byte",
            Standard,
            "Zh==",
            InvalidLastSymbol { index: 1 },
        ),
        case(
            "trailing bits of two bytes",
            Standard,
            "Zm9=",
            InvalidLastSymbol { index: 2 },
        ),
        case(
            "trailing bits, no padding",
            UrlSafeNoPad,
            "Zh",
            InvalidLastSymbol { index: 1 },
        ),
    ];
    for case in cases {
        assert_eq!(
            case.encoding.decode(case.text),
            Err(case.error),
            "{}",
            case.name
        );
    }
}

#[test]
fn errors_read_as_lower_case_sentences() {
    let cases = [
        (
            DecodeError::InvalidByte { index: 2 },
            "byte 2 is not in the base64 alphabet",
        ),
        (
            DecodeError::InvalidLength,
            "base64 text ends in a single symbol",
        ),
        (DecodeError::InvalidPadding, "base64 padding is wrong"),
        (
            DecodeError::InvalidLastSymbol { index: 1 },
            "byte 1 is not a last base64 symbol",
        ),
    ];
    for (error, message) in cases {
        let shown: &dyn std::error::Error = &error;
        assert_eq!(shown.to_string(), message, "{error:?}");
    }
}
