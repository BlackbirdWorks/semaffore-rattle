//! Rows from the protobuf encoding documentation and the varint boundaries.

use sr_otlp::pb::Writer;

struct Case {
    name: &'static str,
    write: fn(&mut Writer),
    want: &'static [u8],
}

#[test]
fn wire_encoding() {
    let cases = [
        Case {
            name: "doc 150",
            write: |w| w.uint(1, 150),
            want: &[0x08, 0x96, 0x01],
        },
        Case {
            name: "doc testing",
            write: |w| w.string(2, "testing"),
            want: b"\x12\x07testing",
        },
        Case {
            name: "doc nested",
            write: |w| w.message(3, |m| m.uint(1, 150)),
            want: &[0x1a, 0x03, 0x08, 0x96, 0x01],
        },
        Case {
            name: "doc packed",
            write: |w| w.packed_varint(6, &[3, 270, 86942]),
            want: &[0x32, 0x06, 0x03, 0x8e, 0x02, 0x9e, 0xa7, 0x05],
        },
        Case {
            name: "varint 1",
            write: |w| w.varint(1),
            want: &[0x01],
        },
        Case {
            name: "varint 127",
            write: |w| w.varint(127),
            want: &[0x7f],
        },
        Case {
            name: "varint 128",
            write: |w| w.varint(128),
            want: &[0x80, 0x01],
        },
        Case {
            name: "varint 16383",
            write: |w| w.varint(16_383),
            want: &[0xff, 0x7f],
        },
        Case {
            name: "varint 16384",
            write: |w| w.varint(16_384),
            want: &[0x80, 0x80, 0x01],
        },
        Case {
            name: "varint max",
            write: |w| w.varint(u64::MAX),
            want: &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
        },
        Case {
            name: "field 16 tag is two bytes",
            write: |w| w.fixed32(16, 1),
            want: &[0x85, 0x01, 1, 0, 0, 0],
        },
        Case {
            name: "fixed64",
            write: |w| w.fixed64(7, 1000),
            want: &[0x39, 0xe8, 0x03, 0, 0, 0, 0, 0, 0],
        },
        Case {
            name: "packed fixed64",
            write: |w| w.packed_fixed64(6, &[1]),
            want: &[0x32, 0x08, 1, 0, 0, 0, 0, 0, 0, 0],
        },
        Case {
            name: "packed double",
            write: |w| w.packed_double(7, &[1.5]),
            want: &[0x3a, 0x08, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f],
        },
        Case {
            name: "defaults are omitted",
            write: |w| {
                w.uint(1, 0);
                w.string(2, "");
                w.bytes(3, &[]);
                w.fixed32(4, 0);
                w.fixed64(5, 0);
                w.packed_varint(6, &[]);
                w.packed_fixed64(7, &[]);
                w.packed_double(8, &[]);
            },
            want: &[],
        },
        Case {
            name: "an empty message is still written",
            write: |w| w.message(15, |_| {}),
            want: &[0x7a, 0x00],
        },
    ];
    for case in cases {
        let mut writer = Writer::new();
        (case.write)(&mut writer);
        assert_eq!(writer.finish(), case.want, "{}", case.name);
    }
}
