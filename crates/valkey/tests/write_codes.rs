//! The reply codes and the verdict of each error: semaffore's `write_codes.rs`, with the server's own texts where it
//! has GLIDE's wording of them.
//!
//! GLIDE words a reply `An error was signalled by the server: - <Kind>: <text>`; this client hands over the reply as
//! the server sent it, code word first.
#![allow(clippy::unwrap_used)]

use sr_core::segments::StoreError;
use sr_resp::{Refusal, ServerError};
use sr_valkey::client::ClientError;
use sr_valkey::{
    classify, classify_write, is_denied, is_malformed, is_transaction_denied, reply_code, slot_of,
    WriteError,
};

fn request(text: &str) -> ClientError {
    ClientError::Server(ServerError::parse(text.as_bytes()))
}

fn refused(code: &str, command: Option<&str>) -> WriteError {
    WriteError::Refused {
        code: code.to_owned(),
        command: command.map(str::to_owned),
    }
}

type Row = (&'static str, ClientError, Option<&'static str>, WriteError);

/// The replies that are final or that stop the flush.
fn decided() -> Vec<Row> {
    let noperm = |user: &str, command: &str| {
        request(&format!(
            "NOPERM User {user} has no permissions to run the '{command}' command"
        ))
    };
    vec![
        (
            "noperm on the marker command",
            noperm("u", "set"),
            Some("NOPERM"),
            refused("NOPERM", Some("set")),
        ),
        (
            "noperm on a counter command",
            noperm("u", "hincrby"),
            Some("NOPERM"),
            refused("NOPERM", Some("hincrby")),
        ),
        (
            "noperm for a user whose name holds a quote (the server forbids spaces, not quotes)",
            noperm("to-run-the-'z", "set"),
            Some("NOPERM"),
            refused("NOPERM", Some("set")),
        ),
        (
            "noperm for a user named like the end of the text",
            noperm("x'-command", "hincrby"),
            Some("NOPERM"),
            refused("NOPERM", Some("hincrby")),
        ),
        (
            "noperm on a subcommand",
            noperm("u", "config|get"),
            Some("NOPERM"),
            refused("NOPERM", Some("config|get")),
        ),
        (
            "wrongtype",
            request("WRONGTYPE Operation against a key holding the wrong kind of value"),
            Some("WRONGTYPE"),
            refused("WRONGTYPE", None),
        ),
        (
            "err",
            request("ERR wrong number of arguments for 'hincrby' command"),
            Some("ERR"),
            refused("ERR", Some("hincrby")),
        ),
        (
            "readonly",
            request("READONLY You can't write against a read only replica."),
            Some("READONLY"),
            WriteError::ReadOnly,
        ),
        (
            "readonly as the reason of an aborted transaction",
            ClientError::Refused(Box::new(Refusal {
                multi: None,
                queued: Vec::new(),
                exec: Some(ServerError::parse(
                    b"EXECABORT Transaction discarded because of: READONLY You can't write",
                )),
            })),
            Some("EXECABORT"),
            WriteError::ReadOnly,
        ),
    ]
}

/// The replies that leave the counts owed.
fn owed() -> Vec<Row> {
    let reply = |name, text: &str, code| (name, request(text), code, WriteError::Owed);
    vec![
        reply(
            "loading stays owed",
            "LOADING Valkey is loading the dataset in memory",
            Some("LOADING"),
        ),
        reply(
            "masterdown stays owed",
            "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.",
            Some("MASTERDOWN"),
        ),
        reply(
            "tryagain stays owed",
            "TRYAGAIN Multiple keys request during rehashing of slot",
            Some("TRYAGAIN"),
        ),
        reply(
            "clusterdown stays owed",
            "CLUSTERDOWN The cluster is down",
            Some("CLUSTERDOWN"),
        ),
        reply(
            "busy stays owed",
            "BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
            Some("BUSY"),
        ),
        reply(
            "oom stays owed",
            "OOM command not allowed when used memory > 'maxmemory'.",
            Some("OOM"),
        ),
        reply("a text with no code word is never err", "upstream timeout", None),
        (
            "a timeout is a lost answer",
            ClientError::Timeout,
            None,
            WriteError::Lost,
        ),
        (
            "a lost connection is a lost answer",
            ClientError::Connection("closed"),
            None,
            WriteError::Lost,
        ),
        (
            "a request that cannot be written sent nothing",
            ClientError::Request,
            None,
            WriteError::Owed,
        ),
        (
            "a stream that cannot be read ends the connection, so the answer is lost",
            ClientError::Malformed(None),
            None,
            WriteError::Lost,
        ),
    ]
}

#[test]
fn the_reply_code_and_the_verdict_of_each_text() {
    for (name, err, code, verdict) in decided().into_iter().chain(owed()) {
        assert_eq!(reply_code(&err).as_deref(), code, "{name}");
        assert_eq!(classify_write(&err), verdict, "{name}");
    }
}

#[test]
fn the_store_error_of_each_failure() {
    let cases = [
        ("readonly", request("READONLY no"), StoreError::ReadOnly),
        ("wrongtype", request("WRONGTYPE no"), StoreError::WrongType),
        ("another reply", request("ERR no"), StoreError::Protocol),
        ("timeout", ClientError::Timeout, StoreError::Unavailable),
        (
            "lost",
            ClientError::Connection("closed"),
            StoreError::Unavailable,
        ),
        (
            "malformed",
            ClientError::Malformed(None),
            StoreError::Protocol,
        ),
        ("aborted", ClientError::Aborted, StoreError::Protocol),
    ];
    for (name, err, want) in cases {
        assert_eq!(classify(&err), want, "{name}");
    }
}

#[test]
fn a_denial_and_a_denied_transaction() {
    let noperm = |command: &str| {
        request(&format!(
            "NOPERM User u has no permissions to run the '{command}' command"
        ))
    };
    let cases = [
        // name, error, denied, transaction denied
        ("multi", noperm("multi"), true, true),
        ("exec", noperm("exec"), true, true),
        ("a lookup command", noperm("smismember"), true, false),
        (
            "unknown multi",
            request("ERR unknown command 'MULTI'"),
            true,
            true,
        ),
        (
            "unknown other",
            request("ERR unknown command 'x'"),
            true,
            false,
        ),
        ("another reply", request("ERR no"), false, false),
        ("no reply", ClientError::Timeout, false, false),
    ];
    for (name, err, denied, transaction) in cases {
        assert_eq!(is_denied(&err), denied, "{name}");
        assert_eq!(is_transaction_denied(&err), transaction, "{name}");
    }
}

#[test]
fn only_a_stream_that_cannot_be_read_is_malformed() {
    assert!(is_malformed(&ClientError::Malformed(None)));
    assert!(!is_malformed(&request("ERR no")));
}

#[test]
fn the_slot_of_a_key_counts_only_its_hash_tag() {
    let cases = [
        ("plain", "123456789", 12739),
        ("tag", "a{123456789}b", 12739),
        ("empty tag is no tag", "foo{}{bar}", 8363),
        ("first tag", "foo{bar}{zap}", slot_of("bar")),
    ];
    for (name, key, want) in cases {
        assert_eq!(slot_of(key), want, "{name}");
    }
}

#[test]
fn the_text_of_each_client_error() {
    let cases = [
        (ClientError::Timeout, "timed out"),
        (
            ClientError::Connection("refused"),
            "the connection failed: refused",
        ),
        (ClientError::Malformed(None), "the reply cannot be read"),
        (request("ERR secret-key"), "the server refused the command"),
        (ClientError::Aborted, "the transaction was aborted"),
        (ClientError::Request, "a command has no name"),
        (ClientError::NoPrimary, "No primary node found"),
    ];
    for (err, want) in cases {
        assert_eq!(err.to_string(), want, "{err:?}");
    }
}
