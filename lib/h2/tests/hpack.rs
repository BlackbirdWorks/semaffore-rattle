//! HPACK against the examples of RFC 7541 appendix C, plus limits and a round trip.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::type_complexity,
    clippy::manual_is_multiple_of
)]

use sr_h2::hpack::{huffman_decode, huffman_encode, Decoder, Encoder, HpackError};

fn hex(text: &str) -> Vec<u8> {
    let digits: Vec<u8> = text.bytes().filter(u8::is_ascii_hexdigit).collect();
    digits
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

type Pairs = &'static [(&'static str, &'static str)];

struct Block {
    name: &'static str,
    wire: &'static str,
    fields: Pairs,
    table: Pairs,
    size: usize,
}

fn pairs(list: Pairs) -> Vec<(Vec<u8>, Vec<u8>)> {
    list.iter()
        .map(|(n, v)| (n.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect()
}

fn run(table_size: usize, blocks: &[Block]) {
    let mut decoder = Decoder::new(table_size, 1 << 20);
    for block in blocks {
        let got = decoder.decode(&hex(block.wire)).unwrap();
        let fields: Vec<_> = got
            .fields
            .iter()
            .map(|field| (field.name.clone(), field.value.clone()))
            .collect();
        assert_eq!(fields, pairs(block.fields), "{}: fields", block.name);
        let table: Vec<_> = decoder
            .table_entries()
            .map(|(n, v)| (n.to_vec(), v.to_vec()))
            .collect();
        assert_eq!(table, pairs(block.table), "{}: table", block.name);
        assert_eq!(
            decoder.dynamic_table_size(),
            block.size,
            "{}: size",
            block.name
        );
        assert!(!got.over_size, "{}", block.name);
    }
}

const AUTHORITY: (&str, &str) = (":authority", "www.example.com");
const NO_CACHE: (&str, &str) = ("cache-control", "no-cache");
const CUSTOM: (&str, &str) = ("custom-key", "custom-value");
const REQUEST_1: Pairs = &[
    (":method", "GET"),
    (":scheme", "http"),
    (":path", "/"),
    AUTHORITY,
];
const REQUEST_2: Pairs = &[
    (":method", "GET"),
    (":scheme", "http"),
    (":path", "/"),
    AUTHORITY,
    NO_CACHE,
];
const REQUEST_3: Pairs = &[
    (":method", "GET"),
    (":scheme", "https"),
    (":path", "/index.html"),
    AUTHORITY,
    CUSTOM,
];

fn requests(wires: [&'static str; 3]) -> [Block; 3] {
    [
        Block {
            name: "request 1",
            wire: wires[0],
            fields: REQUEST_1,
            table: &[AUTHORITY],
            size: 57,
        },
        Block {
            name: "request 2",
            wire: wires[1],
            fields: REQUEST_2,
            table: &[NO_CACHE, AUTHORITY],
            size: 110,
        },
        Block {
            name: "request 3",
            wire: wires[2],
            fields: REQUEST_3,
            table: &[CUSTOM, NO_CACHE, AUTHORITY],
            size: 164,
        },
    ]
}

#[test]
fn rfc_c3_requests_without_huffman() {
    run(
        4096,
        &requests([
            "8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d",
            "8286 84be 5808 6e6f 2d63 6163 6865",
            "8287 85bf 400a 6375 7374 6f6d 2d6b 6579 0c63 7573 746f 6d2d 7661 6c75 65",
        ]),
    );
}

#[test]
fn rfc_c4_requests_with_huffman() {
    run(
        4096,
        &requests([
            "8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff",
            "8286 84be 5886 a8eb 1064 9cbf",
            "8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf",
        ]),
    );
}

const PRIVATE: (&str, &str) = ("cache-control", "private");
const DATE_1: (&str, &str) = ("date", "Mon, 21 Oct 2013 20:13:21 GMT");
const DATE_2: (&str, &str) = ("date", "Mon, 21 Oct 2013 20:13:22 GMT");
const LOCATION: (&str, &str) = ("location", "https://www.example.com");
const STATUS_302: (&str, &str) = (":status", "302");
const STATUS_307: (&str, &str) = (":status", "307");
const GZIP: (&str, &str) = ("content-encoding", "gzip");
const COOKIE: (&str, &str) = (
    "set-cookie",
    "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1",
);

fn responses(wires: [&'static str; 3]) -> [Block; 3] {
    [
        Block {
            name: "response 1",
            wire: wires[0],
            fields: &[STATUS_302, PRIVATE, DATE_1, LOCATION],
            table: &[LOCATION, DATE_1, PRIVATE, STATUS_302],
            size: 222,
        },
        Block {
            name: "response 2",
            wire: wires[1],
            fields: &[STATUS_307, PRIVATE, DATE_1, LOCATION],
            table: &[STATUS_307, LOCATION, DATE_1, PRIVATE],
            size: 222,
        },
        Block {
            name: "response 3",
            wire: wires[2],
            fields: &[(":status", "200"), PRIVATE, DATE_2, LOCATION, GZIP, COOKIE],
            table: &[COOKIE, GZIP, DATE_2],
            size: 215,
        },
    ]
}

#[test]
fn rfc_c5_responses_without_huffman() {
    run(
        256,
        &responses([
            "4803 3330 3258 0770 7269 7661 7465 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 \
             2032 303a 3133 3a32 3120 474d 546e 1768 7474 7073 3a2f 2f77 7777 2e65 7861 6d70 \
             6c65 2e63 6f6d",
            "4803 3330 37c1 c0bf",
            "88c1 611d 4d6f 6e2c 2032 3120 4f63 7420 3230 3133 2032 303a 3133 3a32 3220 474d \
             54c0 5a04 677a 6970 7738 666f 6f3d 4153 444a 4b48 514b 425a 584f 5157 454f 5049 \
             5541 5851 5745 4f49 553b 206d 6178 2d61 6765 3d33 3630 303b 2076 6572 7369 6f6e 3d31",
        ]),
    );
}

#[test]
fn rfc_c6_responses_with_huffman() {
    run(
        256,
        &responses([
            "4882 6402 5885 aec3 771a 4b61 96d0 7abe 9410 54d4 44a8 2005 9504 0b81 66e0 82a6 \
             2d1b ff6e 919d 29ad 1718 63c7 8f0b 97c8 e9ae 82ae 43d3",
            "4883 640e ffc1 c0bf",
            "88c1 6196 d07a be94 1054 d444 a820 0595 040b 8166 e084 a62d 1bff c05a 839b d9ab \
             77ad 94e7 821d d7f2 e6c7 b335 dfdf cd5b 3960 d5af 2708 7f36 72c1 ab27 0fb5 291f \
             9587 3160 65c0 03ed 4ee5 b106 3d50 07",
        ]),
    );
}

#[test]
fn rfc_c2_literal_forms() {
    let cases: [(&str, &str, (&str, &str), usize); 4] = [
        (
            "c.2.1 indexing",
            "400a 6375 7374 6f6d 2d6b 6579 0d63 7573 746f 6d2d 6865 6164 6572",
            ("custom-key", "custom-header"),
            55,
        ),
        (
            "c.2.2 without indexing",
            "040c 2f73 616d 706c 652f 7061 7468",
            (":path", "/sample/path"),
            0,
        ),
        (
            "c.2.3 never indexed",
            "1008 7061 7373 776f 7264 0673 6563 7265 74",
            ("password", "secret"),
            0,
        ),
        ("c.2.4 indexed", "82", (":method", "GET"), 0),
    ];
    for (name, wire, (header, value), size) in cases {
        let mut decoder = Decoder::new(4096, 1 << 20);
        let got = decoder.decode(&hex(wire)).unwrap();
        assert_eq!(got.fields.len(), 1, "{name}");
        assert_eq!(got.fields[0].name, header.as_bytes(), "{name}");
        assert_eq!(got.fields[0].value, value.as_bytes(), "{name}");
        assert_eq!(decoder.dynamic_table_size(), size, "{name}");
    }
}

#[test]
fn refused_blocks() {
    let cases: [(&str, &str, HpackError); 13] = [
        ("index zero", "80", HpackError::Index),
        ("index past the table", "ff 40", HpackError::Index),
        ("name index past the table", "7f 0001 61", HpackError::Index),
        (
            "size update over settings",
            "3fe2 1f",
            HpackError::TableSize,
        ),
        ("size update after a field", "82 20", HpackError::TableSize),
        ("truncated integer", "ff", HpackError::Truncated),
        ("truncated string", "40 05 61", HpackError::Truncated),
        ("no value", "40 01 61", HpackError::Truncated),
        (
            "integer of six octets",
            "ff ffff ffff 01",
            HpackError::Integer,
        ),
        (
            "huge string length",
            "00 7f ffff ff7f",
            HpackError::Truncated,
        ),
        ("eight bits of padding", "00 81 ff 00", HpackError::Huffman),
        ("padding not ones", "00 81 00 00", HpackError::Huffman),
        ("eos in a string", "00 84 ffff ffff 00", HpackError::Huffman),
    ];
    for (name, wire, want) in cases {
        let got = Decoder::new(4096, 1 << 20).decode(&hex(wire));
        assert_eq!(got.err(), Some(want), "{name}");
    }
}

#[test]
fn size_update_at_the_start_evicts() {
    let mut decoder = Decoder::new(4096, 1 << 20);
    decoder.decode(&hex("400161 0162")).unwrap();
    assert_eq!(decoder.dynamic_table_size(), 34, "inserted");
    decoder.decode(&hex("20 3fe1 1f")).unwrap();
    assert_eq!(decoder.dynamic_table_size(), 0, "emptied by the update");
}

#[test]
fn an_entry_larger_than_the_table_empties_it() {
    let mut decoder = Decoder::new(40, 1 << 20);
    decoder.decode(&hex("400161 0162")).unwrap();
    let got = decoder.decode(&hex("400161 08 6161616161616161")).unwrap();
    assert_eq!(got.fields.len(), 1, "still a field");
    assert_eq!(decoder.dynamic_table_size(), 0, "nothing fits");
}

/// One entry of 4000 bytes, then `copies` one-byte references to it.
fn bomb(copies: usize) -> Vec<u8> {
    let mut wire = hex("400161 7fa11e");
    wire.extend(std::iter::repeat_n(b'v', 4000));
    wire.extend(std::iter::repeat_n(0xbe, copies));
    wire
}

#[test]
fn bombs_are_cut_without_being_expanded() {
    // entry size 4033; the list limit is 16 KiB, four times that is refused
    let cases: [(&str, usize, Option<(bool, usize)>); 4] = [
        ("under the limit", 3, Some((false, 4))),
        ("over the limit keeps four", 4, Some((true, 4))),
        ("at the abuse limit", 15, Some((true, 4))),
        ("past the abuse limit", 100_000, None),
    ];
    for (name, copies, want) in cases {
        let got = Decoder::new(4096, 16 * 1024).decode(&bomb(copies));
        match want {
            Some((over, kept)) => {
                let got = got.unwrap();
                assert_eq!((got.over_size, got.fields.len()), (over, kept), "{name}");
            }
            None => assert_eq!(got.err(), Some(HpackError::ListTooLarge), "{name}"),
        }
    }
}

#[test]
fn encoder_writes_the_rfc_c4_requests() {
    let mut encoder = Encoder::new();
    let wires = [
        "8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff",
        "8286 84be 5886 a8eb 1064 9cbf",
        "8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf",
    ];
    for (wire, fields) in wires.iter().zip([REQUEST_1, REQUEST_2, REQUEST_3]) {
        let mut out = Vec::new();
        encoder.start_block(&mut out);
        for (name, value) in fields {
            encoder.field(name.as_bytes(), value.as_bytes(), &mut out);
        }
        assert_eq!(out, hex(wire), "{wire}");
    }
}

#[test]
fn sensitive_names_are_never_indexed() {
    for name in [
        "authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "proxy-authorization",
    ] {
        let mut encoder = Encoder::new();
        let mut out = Vec::new();
        encoder.field(name.as_bytes(), b"v", &mut out);
        assert_eq!(out[0] & 0xf0, 0x10, "{name}: never indexed form");
        assert_eq!(encoder.dynamic_table_size(), 0, "{name}");
    }
}

#[test]
fn a_lowered_table_size_is_announced_once() {
    let mut encoder = Encoder::new();
    let mut decoder = Decoder::new(4096, 1 << 20);
    let mut out = Vec::new();
    encoder.field(b"a", b"b", &mut out);
    decoder.decode(&out).unwrap();
    encoder.set_max_table_size(0);
    encoder.set_max_table_size(100);
    out.clear();
    encoder.start_block(&mut out);
    assert_eq!(out, hex("20 3f45"), "the lowest, then the last");
    encoder.field(b"c", b"d", &mut out);
    let got = decoder.decode(&out).unwrap();
    assert_eq!(got.fields[0].name, b"c");
    assert_eq!(decoder.dynamic_table_size(), 34, "only the new entry");
    out.clear();
    encoder.start_block(&mut out);
    assert!(out.is_empty(), "nothing more to announce");
}

#[test]
fn huffman_of_every_byte() {
    let all: Vec<u8> = (0..=255).collect();
    let mut wire = Vec::new();
    huffman_encode(&all, &mut wire);
    assert_eq!(huffman_decode(&wire), Ok(all));
}

fn next(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

#[test]
fn round_trip_with_a_fixed_seed() {
    let names = [
        "content-type",
        "x-a",
        ":status",
        "etag",
        "set-cookie",
        "date",
        "x-b",
    ];
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut encoder = Encoder::new();
    let mut decoder = Decoder::new(4096, 1 << 20);
    for round in 0..3000 {
        let mut want = Vec::new();
        for _ in 0..next(&mut seed) % 6 {
            let name = names[(next(&mut seed) % 7) as usize];
            let length = next(&mut seed) % if round % 97 == 0 { 6000 } else { 40 };
            let low = if next(&mut seed) % 2 == 0 { 3 } else { 256 };
            let value: Vec<u8> = (0..length)
                .map(|_| b'a'.wrapping_add((next(&mut seed) % low) as u8))
                .collect();
            want.push((name.as_bytes().to_vec(), value));
        }
        if round % 251 == 0 {
            encoder.set_max_table_size((next(&mut seed) % 5000) as usize);
        }
        let mut out = Vec::new();
        encoder.start_block(&mut out);
        for (name, value) in &want {
            encoder.field(name, value, &mut out);
        }
        let got = decoder.decode(&out).unwrap();
        let got: Vec<_> = got.fields.into_iter().map(|f| (f.name, f.value)).collect();
        assert_eq!(got, want, "round {round}");
        assert_eq!(
            decoder.dynamic_table_size(),
            encoder.dynamic_table_size(),
            "round {round}"
        );
        assert!(encoder.dynamic_table_size() <= 4096, "round {round}");
    }
}
