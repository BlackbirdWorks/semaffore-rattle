//! Lower-case hex and the text of a document.
use sr_core::text::{document, hex};

#[test]
fn bytes_are_lower_case_hex() {
    assert_eq!(hex(&[0x0a, 0xff]), "0aff");
    assert_eq!(hex(&[]), "");
    assert_eq!(hex(&[0x00, 0x10, 0x9a]), "00109a");
}

#[test]
fn a_document_is_utf_8_or_utf_16_behind_its_mark() {
    let cases: [(&str, &[u8], Option<&str>); 8] = [
        ("utf-8", b"a", Some("a")),
        ("utf-8 mark stays", b"\xef\xbb\xbfa", Some("\u{feff}a")),
        ("little endian", &[0xff, 0xfe, b'a', 0], Some("\u{feff}a")),
        ("big endian", &[0xfe, 0xff, 0, b'a'], Some("\u{feff}a")),
        ("odd length", &[0xff, 0xfe, b'a'], None),
        ("lone surrogate", &[0xff, 0xfe, 0, 0xd8], None),
        ("neither", &[0xc3], None),
        ("empty", b"", Some("")),
    ];
    for (name, body, want) in cases {
        assert_eq!(document(body).as_deref(), want, "{name}");
    }
}
