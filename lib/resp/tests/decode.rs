#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_resp::{DecodeError, Decoder, Limits, Value};

fn b(s: &str) -> Value {
    Value::Bulk(s.into())
}
fn s(s: &str) -> Value {
    Value::Simple(s.into())
}
fn e(s: &str) -> Value {
    Value::Error(s.into())
}
fn i(n: i64) -> Value {
    Value::Integer(n)
}
fn a(v: Vec<Value>) -> Value {
    Value::Array(v)
}

fn all(decoder: &mut Decoder) -> Result<Vec<Value>, DecodeError> {
    let mut out = Vec::new();
    while let Some(value) = decoder.next_value()? {
        out.push(value);
    }
    Ok(out)
}

fn whole(raw: &[u8], limits: Limits) -> Result<Vec<Value>, DecodeError> {
    let mut decoder = Decoder::new(limits);
    decoder.feed(raw);
    all(&mut decoder)
}

fn split(raw: &[u8], at: usize) -> Result<Vec<Value>, DecodeError> {
    let mut decoder = Decoder::new(Limits::default());
    let mut out = Vec::new();
    for part in [&raw[..at], &raw[at..]] {
        decoder.feed(part);
        out.extend(all(&mut decoder)?);
    }
    Ok(out)
}

fn accepted() -> Vec<(&'static str, &'static [u8], Vec<Value>)> {
    vec![
        ("simple", b"+OK\r\n", vec![s("OK")]),
        ("simple empty", b"+\r\n", vec![s("")]),
        ("simple bare cr", b"+a\rb\r\n", vec![s("a\rb")]),
        ("error", b"-ERR x\r\n", vec![e("ERR x")]),
        ("integer", b":42\r\n", vec![i(42)]),
        ("integer negative", b":-7\r\n", vec![i(-7)]),
        ("integer plus", b":+7\r\n", vec![i(7)]),
        ("integer min", b":-9223372036854775808\r\n", vec![i(i64::MIN)]),
        ("integer max", b":9223372036854775807\r\n", vec![i(i64::MAX)]),
        ("bulk", b"$5\r\nhe\r\nl\r\n", vec![b("he\r\nl")]),
        ("bulk empty", b"$0\r\n\r\n", vec![b("")]),
        ("bulk null", b"$-1\r\n", vec![Value::Null]),
        ("array null", b"*-1\r\n", vec![Value::Null]),
        ("resp3 null", b"_\r\n", vec![Value::Null]),
        ("array empty", b"*0\r\n", vec![a(vec![])]),
        ("array nested", b"*2\r\n*1\r\n:1\r\n$1\r\nx\r\n", vec![a(vec![a(vec![i(1)]), b("x")])]),
        ("true", b"#t\r\n", vec![Value::Boolean(true)]),
        ("false", b"#f\r\n", vec![Value::Boolean(false)]),
        ("double", b",1.5\r\n", vec![Value::Double(1.5)]),
        ("double exp", b",-1.5e3\r\n", vec![Value::Double(-1500.0)]),
        ("double inf", b",inf\r\n", vec![Value::Double(f64::INFINITY)]),
        ("double -inf", b",-inf\r\n", vec![Value::Double(f64::NEG_INFINITY)]),
        ("big", b"(-3492890328409238509324850943850943825024385\r\n",
            vec![Value::BigNumber("-3492890328409238509324850943850943825024385".into())]),
        ("bulk error", b"!10\r\nERR a\r\nbcd\r\n", vec![e("ERR a\r\nbcd")]),
        ("verbatim", b"=8\r\ntxt:some\r\n",
            vec![Value::Verbatim { format: *b"txt", data: "some".into() }]),
        ("map", b"%1\r\n+k\r\n:1\r\n", vec![Value::Map(vec![(s("k"), i(1))])]),
        ("map empty", b"%0\r\n", vec![Value::Map(vec![])]),
        ("set", b"~1\r\n:1\r\n", vec![Value::Set(vec![i(1)])]),
        ("push", b">1\r\n+msg\r\n", vec![Value::Push(vec![s("msg")])]),
        ("attribute skipped", b"|1\r\n+ttl\r\n:3600\r\n:1\r\n", vec![i(1)]),
        ("attribute inside", b"*2\r\n|1\r\n+a\r\n+b\r\n:1\r\n:2\r\n", vec![a(vec![i(1), i(2)])]),
        ("attribute empty", b"|0\r\n:1\r\n", vec![i(1)]),
        ("pipeline", b"+OK\r\n:1\r\n$-1\r\n-ERR\r\n*1\r\n$1\r\na\r\n",
            vec![s("OK"), i(1), Value::Null, e("ERR"), a(vec![b("a")])]),
        // Recorded from valkey 9.1.5.
        ("real smismember", b"*2\r\n:1\r\n:0\r\n", vec![a(vec![i(1), i(0)])]),
        ("real sscan", b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n",
            vec![a(vec![b("0"), a(vec![b("a"), b("b")])])]),
        ("real hmget resp2", b"*2\r\n$1\r\n3\r\n$-1\r\n", vec![a(vec![b("3"), Value::Null])]),
        ("real hmget resp3", b"*2\r\n$1\r\n3\r\n_\r\n", vec![a(vec![b("3"), Value::Null])]),
        ("real smembers resp3", b"~2\r\n$1\r\na\r\n$1\r\nb\r\n", vec![Value::Set(vec![b("a"), b("b")])]),
        ("real hgetall resp3", b"%1\r\n$7\r\nversion\r\n$1\r\n3\r\n", vec![Value::Map(vec![(b("version"), b("3"))])]),
        ("real zscore resp3", b",5\r\n", vec![Value::Double(5.0)]),
        ("real tx inner error", b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
            vec![s("OK"), s("QUEUED"), s("QUEUED"), a(vec![i(1), e("WRONGTYPE Operation against a key holding the wrong kind of value")])]),
        ("real tx watch abort resp2", b"+OK\r\n+QUEUED\r\n*-1\r\n", vec![s("OK"), s("QUEUED"), Value::Null]),
        ("real cluster slots resp2",
            b"*1\r\n*3\r\n:0\r\n:16383\r\n*4\r\n$0\r\n\r\n:6379\r\n$40\r\nccfec6de0738bbf5e7b8576939244cec2e066c57\r\n*0\r\n",
            vec![a(vec![a(vec![i(0), i(16383), a(vec![b(""), i(6379), b("ccfec6de0738bbf5e7b8576939244cec2e066c57"), a(vec![])])])])]),
        ("real hello resp3 head", b"%2\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n$7\r\nmodules\r\n*1\r\n%2\r\n$3\r\nver\r\n:1\r\n$4\r\nargs\r\n*0\r\n",
            vec![Value::Map(vec![(b("server"), b("valkey")), (b("modules"), a(vec![Value::Map(vec![(b("ver"), i(1)), (b("args"), a(vec![]))])]))])]),
    ]
}

#[test]
fn accepts_whole_split_and_bytewise() {
    for (name, raw, expected) in accepted() {
        assert_eq!(
            whole(raw, Limits::default()),
            Ok(expected.clone()),
            "{name}"
        );
        for at in 0..=raw.len() {
            assert_eq!(split(raw, at), Ok(expected.clone()), "{name} split at {at}");
        }
        let mut decoder = Decoder::new(Limits::default());
        let mut out = Vec::new();
        for byte in raw {
            decoder.feed(&[*byte]);
            out.extend(all(&mut decoder).unwrap());
        }
        assert_eq!(out, expected, "{name} bytewise");
        assert_eq!(decoder.buffered(), 0, "{name} leftover");
    }
}

#[test]
fn nan() {
    for raw in [&b",nan\r\n"[..], b",-nan\r\n"] {
        let values = whole(raw, Limits::default()).unwrap();
        assert!(
            matches!(values.as_slice(), [Value::Double(d)] if d.is_nan()),
            "{raw:?}"
        );
    }
}

#[test]
fn leaves_the_rest() {
    let mut decoder = Decoder::new(Limits::default());
    decoder.feed(b":1\r\n$3\r\nab");
    assert_eq!(decoder.next_value(), Ok(Some(i(1))));
    assert_eq!(decoder.next_value(), Ok(None));
    assert_eq!(decoder.buffered(), 6);
}

#[test]
fn malformed() {
    use DecodeError::{
        BadBoolean, BadDouble, BadInteger, BadLength, BadNumber, BadTerminator, BadVerbatim,
        UnknownType,
    };
    let rows: Vec<(&str, &[u8], DecodeError)> = vec![
        ("unknown type", b"?x\r\n", UnknownType(b'?')),
        ("inline", b"PING\r\n", UnknownType(b'P')),
        ("streamed string", b"$?\r\n", BadLength),
        ("bulk -2", b"$-2\r\n", BadLength),
        ("array -2", b"*-2\r\n", BadLength),
        ("map -1", b"%-1\r\n", BadLength),
        ("set -1", b"~-1\r\n", BadLength),
        ("push -1", b">-1\r\n", BadLength),
        ("verbatim -1", b"=-1\r\n", BadLength),
        ("length empty", b"$\r\n", BadLength),
        ("length non digit", b"$1a\r\n", BadLength),
        ("length plus", b"*+1\r\n", BadLength),
        ("length space", b"* 1\r\n", BadLength),
        ("bulk longer than declared", b"$1\r\nab\r\n", BadTerminator),
        ("bulk missing lf", b"$1\r\na\rx", BadTerminator),
        ("line bare lf", b"+a\nb\r\n", BadTerminator),
        ("integer empty", b":\r\n", BadInteger),
        ("integer sign only", b":-\r\n", BadInteger),
        ("integer letters", b":1x\r\n", BadInteger),
        ("integer overflow", b":9223372036854775808\r\n", BadInteger),
        (
            "integer underflow",
            b":-9223372036854775809\r\n",
            BadInteger,
        ),
        ("boolean", b"#y\r\n", BadBoolean),
        ("double empty", b",\r\n", BadDouble),
        ("double word", b",infinity\r\n", BadDouble),
        ("double junk", b",1.2.3\r\n", BadDouble),
        ("big letters", b"(12a\r\n", BadNumber),
        ("big empty", b"(\r\n", BadNumber),
        ("null with text", b"_x\r\n", BadTerminator),
        ("verbatim short", b"=2\r\nab\r\n", BadVerbatim),
        ("verbatim no colon", b"=4\r\ntxts\r\n", BadVerbatim),
    ];
    for (name, raw, error) in rows {
        assert_eq!(whole(raw, Limits::default()), Err(error), "{name}");
    }
}

#[test]
fn poisoned_after_an_error() {
    let mut decoder = Decoder::new(Limits::default());
    decoder.feed(b"?\r\n");
    let first = decoder.next_value();
    decoder.feed(b"+OK\r\n");
    assert_eq!(decoder.next_value(), first);
    assert!(first.is_err());
}

#[test]
fn caps() {
    let limits = Limits {
        max_bulk: 4,
        max_aggregate: 2,
        max_depth: 2,
        max_total: 22,
    };
    let ok: &[(&str, &[u8])] = &[
        ("bulk at limit", b"$4\r\nabcd\r\n"),
        ("line at limit", b"+abcd\r\n"),
        ("aggregate at limit", b"*2\r\n:1\r\n:2\r\n"),
        ("map at limit", b"%2\r\n:1\r\n:2\r\n:3\r\n:4\r\n"),
        ("depth at limit", b"*1\r\n*1\r\n:1\r\n"),
        ("total at limit", b"*2\r\n$4\r\nabcd\r\n:12345\r\n"),
        (
            "total per value, not per stream",
            b"$4\r\nabcd\r\n$4\r\nabcd\r\n$4\r\nabcd\r\n",
        ),
    ];
    for (name, raw) in ok {
        assert!(
            whole(raw, limits).is_ok(),
            "{name}: {:?}",
            whole(raw, limits)
        );
    }
    let over: &[(&str, &[u8], DecodeError)] = &[
        ("bulk one over", b"$5\r\n", DecodeError::BulkTooLong),
        ("bulk huge", b"$999999999999\r\n", DecodeError::BulkTooLong),
        ("line one over", b"+abcde\r\n", DecodeError::LineTooLong),
        ("line unterminated", b"+abcdefgh", DecodeError::LineTooLong),
        (
            "aggregate one over",
            b"*3\r\n",
            DecodeError::AggregateTooLong,
        ),
        (
            "aggregate huge",
            b"*2147483647\r\n",
            DecodeError::AggregateTooLong,
        ),
        ("map one over", b"%3\r\n", DecodeError::AggregateTooLong),
        (
            "depth one over",
            b"*1\r\n*1\r\n*1\r\n",
            DecodeError::TooDeep,
        ),
        (
            "attributes nest",
            b"|1\r\n|1\r\n|1\r\n",
            DecodeError::TooDeep,
        ),
        (
            "total one over",
            b"*2\r\n$4\r\nabcd\r\n:123456\r\n",
            DecodeError::ValueTooLarge,
        ),
        (
            "total by attributes",
            b"|0\r\n|0\r\n|0\r\n|0\r\n|0\r\n|0\r\n|0\r\n",
            DecodeError::ValueTooLarge,
        ),
    ];
    for (name, raw, error) in over {
        assert_eq!(whole(raw, limits), Err(*error), "{name}");
    }
}

#[test]
fn depth_has_a_hard_ceiling() {
    let limits = Limits {
        max_depth: usize::MAX,
        max_total: usize::MAX,
        ..Limits::default()
    };
    let raw = b"*1\r\n".repeat(100_000);
    assert_eq!(whole(&raw, limits), Err(DecodeError::TooDeep));
}

#[test]
fn errors_display() {
    for error in [
        DecodeError::UnknownType(1),
        DecodeError::BadLength,
        DecodeError::BadTerminator,
        DecodeError::BadInteger,
        DecodeError::BadBoolean,
        DecodeError::BadDouble,
        DecodeError::BadNumber,
        DecodeError::BadVerbatim,
        DecodeError::BulkTooLong,
        DecodeError::LineTooLong,
        DecodeError::AggregateTooLong,
        DecodeError::TooDeep,
        DecodeError::ValueTooLarge,
    ] {
        let boxed: Box<dyn std::error::Error> = Box::new(error);
        assert!(!boxed.to_string().is_empty(), "{error:?}");
    }
}

struct Random(u64);
impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n.max(1) as u64) as usize
    }
}

#[test]
fn mutations_return_and_stay_bounded() {
    let seeds: Vec<&[u8]> = accepted().iter().map(|row| row.1).collect();
    let pieces: &[&[u8]] = &[
        b"*",
        b"$",
        b"%",
        b"|",
        b"\r\n",
        b"-1",
        b"999999999",
        b"~",
        b">",
        b"=",
        b"!",
        b"#",
        b",",
        b"_",
        b"(",
        b":",
        b"+",
    ];
    let limits = Limits {
        max_bulk: 64,
        max_aggregate: 16,
        max_depth: 6,
        max_total: 256,
    };
    let mut random = Random(0x9E37_79B9_7F4A_7C15);
    for _ in 0..200_000 {
        let mut raw = seeds[random.below(seeds.len())].to_vec();
        for _ in 0..=random.below(4) {
            let at = random.below(raw.len() + 1);
            match random.below(4) {
                0 => raw.truncate(at),
                1 => drop(raw.splice(at..at, pieces[random.below(pieces.len())].iter().copied())),
                2 => raw.insert(at, random.below(256) as u8),
                _ => raw.extend_from_slice(seeds[random.below(seeds.len())]),
            }
        }
        let at = random.below(raw.len() + 1);
        let mut decoder = Decoder::new(limits);
        let mut values = 0;
        for part in [&raw[..at], &raw[at..]] {
            decoder.feed(part);
            while let Ok(Some(value)) = decoder.next_value() {
                values += 1;
                let _ = sr_resp::parse_slots(&value);
                let _ = sr_resp::read_transaction(1, std::slice::from_ref(&value));
                if let Value::Error(text) = &value {
                    let _ = sr_resp::ServerError::parse(text);
                }
            }
        }
        assert!(values <= raw.len());
    }
}
