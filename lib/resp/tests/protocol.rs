#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_resp::{
    encode_command, key_slot, parse_slots, read_transaction, EncodeError, ErrorKind, Node,
    Redirect, Refusal, ReplyError, ServerError, SlotRange, TransactionError, TransactionOutcome,
    Value,
};

fn b(s: &str) -> Value {
    Value::Bulk(s.into())
}
fn i(n: i64) -> Value {
    Value::Integer(n)
}
fn ok() -> Value {
    Value::Simple(b"OK".to_vec())
}
fn queued() -> Value {
    Value::Simple(b"QUEUED".to_vec())
}
fn e(s: &str) -> Value {
    Value::Error(s.into())
}
fn se(s: &str) -> ServerError {
    ServerError::parse(s.as_bytes())
}

#[test]
fn encodes_commands() {
    let mut out = Vec::new();
    encode_command(&mut out, &["SMISMEMBER", "s", "a\r\nb", ""]).unwrap();
    encode_command(&mut out, &[b"PING"]).unwrap();
    assert_eq!(
        out,
        b"*4\r\n$10\r\nSMISMEMBER\r\n$1\r\ns\r\n$4\r\na\r\nb\r\n$0\r\n\r\n*1\r\n$4\r\nPING\r\n"
    );
    assert_eq!(
        encode_command::<&str>(&mut out, &[]),
        Err(EncodeError::Empty)
    );
    assert!(!EncodeError::Empty.to_string().is_empty());
}

#[test]
fn classifies_server_errors() {
    let at = |slot, host: &str, port| Redirect {
        slot,
        host: host.to_owned(),
        port,
    };
    let rows: Vec<(&str, ErrorKind)> = vec![
        (
            "READONLY You can't write against a read only replica.",
            ErrorKind::ReadOnly,
        ),
        (
            "MOVED 3999 127.0.0.1:6381",
            ErrorKind::Moved(at(3999, "127.0.0.1", 6381)),
        ),
        (
            "MOVED 16383 ::1:6381",
            ErrorKind::Moved(at(16383, "::1", 6381)),
        ),
        (
            "MOVED 0 [fe80::2]:6381",
            ErrorKind::Moved(at(0, "fe80::2", 6381)),
        ),
        ("ASK 12 :6380", ErrorKind::Ask(at(12, "", 6380))),
        (
            "ASK 12 node-1.example:6380",
            ErrorKind::Ask(at(12, "node-1.example", 6380)),
        ),
        (
            "NOPERM User bob has no permissions to run the 'set' command",
            ErrorKind::NoPerm,
        ),
        ("NOAUTH Authentication required.", ErrorKind::NoAuth),
        (
            "WRONGPASS invalid username-password pair or user is disabled.",
            ErrorKind::WrongPass,
        ),
        (
            "WRONGTYPE Operation against a key holding the wrong kind of value",
            ErrorKind::WrongType,
        ),
        (
            "LOADING Valkey is loading the dataset in memory",
            ErrorKind::Loading,
        ),
        ("CLUSTERDOWN The cluster is down", ErrorKind::ClusterDown),
        (
            "TRYAGAIN Multiple keys request during rehashing of slot",
            ErrorKind::TryAgain,
        ),
        (
            "EXECABORT Transaction discarded because of previous errors.",
            ErrorKind::ExecAbort,
        ),
        ("BUSY Valkey is busy running a script.", ErrorKind::Busy),
        (
            "NOTBUSY No scripts in execution right now.",
            ErrorKind::NotBusy,
        ),
        ("MASTERDOWN Link with MASTER is down", ErrorKind::MasterDown),
        ("NOSCRIPT No matching script.", ErrorKind::NoScript),
        (
            "CROSSSLOT Keys in request don't hash to the same slot",
            ErrorKind::CrossSlot,
        ),
        (
            "OOM command not allowed when used memory > 'maxmemory'.",
            ErrorKind::OutOfMemory,
        ),
        (
            "ERR unknown command 'NOPE', with args beginning with: ",
            ErrorKind::Generic,
        ),
        ("SOMETHING new", ErrorKind::Other),
        ("lower case text", ErrorKind::Other),
        ("", ErrorKind::Other),
        ("MOVED", ErrorKind::Other),
        ("MOVED 16384 h:1", ErrorKind::Other),
        ("MOVED 1 h", ErrorKind::Other),
        ("MOVED 1 h:65536", ErrorKind::Other),
        ("MOVED x h:1", ErrorKind::Other),
        ("MOVED 1 h:1 extra", ErrorKind::Other),
        ("ASK 1 [::1:5", ErrorKind::Other),
    ];
    for (text, kind) in rows {
        assert_eq!(se(text).kind(), &kind, "{text}");
    }
}

#[test]
fn server_error_details() {
    assert_eq!(se("READONLY x").code(), Some("READONLY"));
    assert!(se("READONLY x").is_read_only());
    assert!(se("EXECABORT y ReadOnly: z").is_read_only());
    assert!(!se("ERR x").is_read_only());
    assert_eq!(se("lower").code(), None);
    assert_eq!(se(&"A".repeat(33)).code(), None);
    assert_eq!(se(&"A".repeat(32)).code(), Some("A".repeat(32).as_str()));
    assert_eq!(se("ERR x").message(), "ERR x");
    let named = [
        (
            "NOPERM User bob has no permissions to run the 'SET' command",
            Some("set"),
        ),
        (
            "NOPERM User bob has no permissions to run the 'cluster|slots' command",
            Some("cluster|slots"),
        ),
        (
            "ERR wrong number of arguments for 'get' command",
            Some("get"),
        ),
        ("NOPERM to run the 'x' thing", None),
        ("ERR nothing", None),
    ];
    for (text, command) in named {
        assert_eq!(se(text).named_command().as_deref(), command, "{text}");
    }
    let denied = [
        (
            "NOPERM User bob has no permissions to run the 'multi' command",
            true,
            true,
        ),
        (
            "NOPERM User bob has no permissions to run the 'get' command",
            true,
            false,
        ),
        (
            "ERR unknown command 'MULTI', with args beginning with: ",
            true,
            true,
        ),
        ("ERR unknown command 'NOPE'", true, false),
        ("ERR unknown subcommand 'x'", true, false),
        ("ERR other", false, false),
    ];
    for (text, is_denied, transaction) in denied {
        assert_eq!(se(text).is_denied(), is_denied, "{text}");
        assert_eq!(se(text).is_transaction_denied(), transaction, "{text}");
    }
    assert!(se("NOAUTH x").is_auth_failure());
    assert!(se("WRONGPASS x").is_auth_failure());
    assert!(se("ERR invalid username-password pair").is_auth_failure());
    assert!(!se("ERR x").is_auth_failure());
    assert_eq!(
        se("ERR x").to_string(),
        "the server answered with an ERR error"
    );
    assert_eq!(se("x").to_string(), "the server answered with an error");
}

#[test]
fn typed_accessors() {
    let map = Value::Map(vec![(b("k"), i(1))]);
    let flat = Value::Array(vec![b("k"), i(1), b("j"), i(2)]);
    assert_eq!(i(3).as_integer(), Ok(3));
    assert_eq!(b("x").as_bytes(), Ok(&b"x"[..]));
    assert_eq!(ok().as_bytes(), Ok(&b"OK"[..]));
    assert_eq!(
        Value::Verbatim {
            format: *b"txt",
            data: b"v".to_vec()
        }
        .as_bytes(),
        Ok(&b"v"[..])
    );
    assert_eq!(Value::Null.as_optional_bytes(), Ok(None));
    assert_eq!(b("x").as_optional_bytes(), Ok(Some(&b"x"[..])));
    assert_eq!(Value::Boolean(true).as_flag(), Ok(true));
    assert_eq!(i(0).as_flag(), Ok(false));
    assert_eq!(i(1).as_flag(), Ok(true));
    assert_eq!(
        Value::Set(vec![i(1), i(0)]).as_flags(2),
        Ok(vec![true, false])
    );
    assert_eq!(
        Value::Array(vec![i(1)]).as_flags(2),
        Err(ReplyError::Length {
            expected: 2,
            got: 1
        })
    );
    assert_eq!(
        Value::Array(vec![i(2)]).as_flags(1),
        Err(ReplyError::Mismatch {
            expected: "flag",
            got: "integer"
        })
    );
    assert_eq!(Value::Array(vec![i(5)]).as_integers(), Ok(vec![5]));
    assert_eq!(map.map_get(b"k"), Ok(Some(&i(1))));
    assert_eq!(map.map_get(b"z"), Ok(None));
    assert_eq!(flat.map_get(b"j"), Ok(Some(&i(2))));
    assert_eq!(
        Value::Array(vec![b("k")]).map_get(b"k"),
        Err(ReplyError::Mismatch {
            expected: "map",
            got: "array"
        })
    );
    assert_eq!(
        b("x").as_integer(),
        Err(ReplyError::Mismatch {
            expected: "integer",
            got: "bulk"
        })
    );
    assert_eq!(
        e("ERR x").as_integer(),
        Err(ReplyError::Server(se("ERR x")))
    );
    assert_eq!(e("ERR x").as_items(), Err(ReplyError::Server(se("ERR x"))));
    for value in [
        ok(),
        e("x"),
        i(1),
        b("x"),
        Value::Null,
        Value::Boolean(true),
        Value::Double(1.0),
        Value::BigNumber(vec![]),
        Value::Verbatim {
            format: *b"txt",
            data: vec![],
        },
        Value::Array(vec![]),
        Value::Set(vec![]),
        Value::Push(vec![]),
        Value::Map(vec![]),
    ] {
        let error = value.map_get(b"k").err();
        if let Some(error) = error {
            assert!(!error.to_string().is_empty(), "{value:?}");
        }
    }
    assert!(!ReplyError::Length {
        expected: 1,
        got: 2
    }
    .to_string()
    .is_empty());
}

#[test]
fn transactions() {
    let readonly = "READONLY You can't write against a read only replica.";
    let abort = "EXECABORT Transaction discarded because of previous errors.";
    let committed = [
        ok(),
        queued(),
        queued(),
        Value::Array(vec![i(1), e("WRONGTYPE no")]),
    ];
    assert_eq!(
        read_transaction(2, &committed),
        Ok(TransactionOutcome::Committed(vec![
            Ok(i(1)),
            Err(se("WRONGTYPE no"))
        ]))
    );
    assert_eq!(
        read_transaction(1, &[ok(), queued(), Value::Null]),
        Ok(TransactionOutcome::Aborted)
    );
    assert_eq!(
        read_transaction(0, &[ok(), Value::Array(vec![])]),
        Ok(TransactionOutcome::Committed(vec![]))
    );
    let rows: Vec<(&str, usize, Vec<Value>, TransactionError)> = vec![
        (
            "readonly queued",
            1,
            vec![ok(), e(readonly), e(abort)],
            TransactionError::Refused(Box::new(Refusal {
                multi: None,
                queued: vec![(0, se(readonly))],
                exec: Some(se(abort)),
            })),
        ),
        (
            "multi refused",
            1,
            vec![e("NOPERM a"), i(1), e("ERR EXEC without MULTI")],
            TransactionError::Refused(Box::new(Refusal {
                multi: Some(se("NOPERM a")),
                queued: vec![],
                exec: Some(se("ERR EXEC without MULTI")),
            })),
        ),
        (
            "exec refused",
            1,
            vec![ok(), queued(), e("NOPERM b")],
            TransactionError::Refused(Box::new(Refusal {
                multi: None,
                queued: vec![],
                exec: Some(se("NOPERM b")),
            })),
        ),
        (
            "short reply",
            2,
            vec![ok(), queued()],
            TransactionError::ReplyCount {
                expected: 4,
                got: 2,
            },
        ),
        (
            "count overflow",
            usize::MAX,
            vec![],
            TransactionError::ReplyCount {
                expected: usize::MAX,
                got: 0,
            },
        ),
        (
            "multi not ok",
            0,
            vec![i(1), Value::Array(vec![])],
            TransactionError::Protocol,
        ),
        (
            "not queued",
            1,
            vec![ok(), i(1), Value::Array(vec![i(1)])],
            TransactionError::Protocol,
        ),
        (
            "exec short",
            1,
            vec![ok(), queued(), Value::Array(vec![])],
            TransactionError::Protocol,
        ),
        (
            "exec wrong type",
            1,
            vec![ok(), queued(), i(1)],
            TransactionError::Protocol,
        ),
    ];
    for (name, n, replies, error) in rows {
        assert_eq!(read_transaction(n, &replies), Err(error), "{name}");
    }
    let refused = read_transaction(1, &[ok(), e(readonly), e(abort)]).unwrap_err();
    assert_eq!(refused.first_error(), Some(&se(readonly)));
    assert_eq!(TransactionError::Protocol.first_error(), None);
    for error in [
        refused,
        TransactionError::Protocol,
        TransactionError::ReplyCount {
            expected: 1,
            got: 0,
        },
    ] {
        assert!(!error.to_string().is_empty());
    }
}

#[test]
fn key_slots() {
    // Every row answered by `CLUSTER KEYSLOT` of valkey 9.1.5.
    let rows = [
        ("123456789", 12739),
        ("foo", 12182),
        ("{user1000}.following", 3443),
        ("{user1000}.followers", 3443),
        ("foo{}{bar}", 8363),
        ("foo{{bar}}zap", 4015),
        ("foo{bar}{zap}", 5061),
        ("{}", 15257),
        ("{", 4092),
        ("a}b{c}", 7365),
        ("sg:v1:{set}:h:2026", 2964),
        ("héllo", 11061),
        ("", 0),
    ];
    for (key, slot) in rows {
        assert_eq!(key_slot(key.as_bytes()), slot, "{key}");
    }
}

#[test]
fn cluster_slots() {
    let node = |host: &str, port| Node {
        host: host.to_owned(),
        port,
    };
    let entry = |low, high, nodes: Vec<Value>| {
        let mut all = vec![i(low), i(high)];
        all.extend(nodes);
        Value::Array(all)
    };
    let n = |host: &str, port| Value::Array(vec![b(host), i(port), b("id"), Value::Array(vec![])]);
    let reply = Value::Array(vec![
        entry(
            0,
            5460,
            vec![n("10.0.0.1", 6379), n("10.0.0.2", 6380), Value::Null],
        ),
        entry(5461, 16383, vec![n("", 6379)]),
        entry(9, 1, vec![n("h", 1)]),
        entry(0, 16384, vec![n("h", 1)]),
        entry(0, 1, vec![n("h", 65536)]),
        entry(0, 1, vec![]),
        entry(2, 3, vec![Value::Array(vec![Value::Null, i(7)])]),
        i(1),
    ]);
    assert_eq!(
        parse_slots(&reply),
        Ok(vec![
            SlotRange {
                start: 0,
                end: 5460,
                primary: node("10.0.0.1", 6379),
                replicas: vec![node("10.0.0.2", 6380)]
            },
            SlotRange {
                start: 5461,
                end: 16383,
                primary: node("", 6379),
                replicas: vec![]
            },
            SlotRange {
                start: 2,
                end: 3,
                primary: node("", 7),
                replicas: vec![]
            },
        ])
    );
    assert_eq!(
        parse_slots(&e("ERR This instance has cluster support disabled")),
        Err(ReplyError::Server(se(
            "ERR This instance has cluster support disabled"
        )))
    );
    assert_eq!(
        parse_slots(&i(1)),
        Err(ReplyError::Mismatch {
            expected: "array",
            got: "integer"
        })
    );
}
