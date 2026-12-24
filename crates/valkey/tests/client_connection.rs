//! One connection of the client layer: handshake, pipelining, transactions, failures.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_resp::Value;
use sr_rt::{Handle, JoinSet, ManualTimer, Semaphore, Timer};
use sr_valkey::client::{ClientError, Connection, Credentials, Pipeline, Settings};
use support::{bulk, run, send, until, Act, Fake};

fn settings(fake: &Fake) -> Settings {
    Settings::new(fake.address.ip().to_string(), fake.address.port())
}

/// `+OK` for the handshake, `+PONG` for `PING`, the key for `GET`.
fn usual(words: &[String]) -> Act {
    match words[0].as_str() {
        "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
        "PING" => send("+PONG\r\n"),
        "GET" => Act::Send(bulk(&words[1]).into_bytes()),
        _ => send("+OK\r\n"),
    }
}

async fn open(handle: &Handle, settings: &Settings) -> (Connection, Arc<ManualTimer>) {
    let timer = Arc::new(ManualTimer::new());
    let shared: Arc<dyn Timer> = timer.clone();
    let connection = Connection::connect(handle, shared, settings).await.unwrap();
    (connection, timer)
}

fn get(key: &str) -> Pipeline {
    let mut pipeline = Pipeline::new();
    pipeline.cmd("GET").arg(key);
    pipeline
}

/// Two calls under way together: from then on a deadline fails only its caller, as in valkey-go.
async fn share(connection: &Connection) {
    let mut ping = Pipeline::new();
    ping.cmd("PING");
    let (one, two) = sr_rt::join2(connection.send(&ping), connection.send(&ping)).await;
    one.unwrap();
    two.unwrap();
}

/// A name, the login (`Some(None)`: a password alone), the database, replica, and the commands.
type Handshake = (
    &'static str,
    Option<Option<&'static str>>,
    i64,
    bool,
    Vec<String>,
);

#[test]
fn the_handshake_is_sent_in_order() {
    // the secret-looking value is kept encoded: base64 of "pw-for-test"
    let password = String::from_utf8(base64_decode("cHctZm9yLXRlc3Q=")).unwrap();
    let cases: [Handshake; 4] = [
        (
            "plain",
            None,
            0,
            false,
            vec![
                "HELLO 3".into(),
                "CLIENT SETINFO LIB-NAME semaffore-rattle".into(),
            ],
        ),
        (
            "a user and a database",
            Some(Some("relay")),
            2,
            false,
            vec![
                format!("HELLO 3 AUTH relay {password}"),
                "CLIENT SETINFO LIB-NAME semaffore-rattle".into(),
                "SELECT 2".into(),
            ],
        ),
        (
            "a password alone is the default user",
            Some(None),
            0,
            false,
            vec![
                format!("HELLO 3 AUTH default {password}"),
                "CLIENT SETINFO LIB-NAME semaffore-rattle".into(),
            ],
        ),
        (
            "a replica connection reads only",
            None,
            0,
            true,
            vec![
                "HELLO 3".into(),
                "CLIENT SETINFO LIB-NAME semaffore-rattle".into(),
                "READONLY".into(),
            ],
        ),
    ];
    for (name, user, db, replica, want) in cases {
        let password = password.clone();
        run(|handle| async move {
            let fake = Fake::start(&handle, |_, words| usual(words));
            let mut settings = settings(&fake);
            settings.credentials =
                user.map(|user| Credentials::new(user.map(str::to_owned), password));
            settings.db = db;
            settings.replica = replica;
            let (connection, _) = open(&handle, &settings).await;
            assert_eq!(fake.log.words(), want, "{name}");
            connection.close().await;
            fake.stop().await;
        });
    }
}

/// Standard base64, enough for the test values.
fn base64_decode(text: &str) -> Vec<u8> {
    const SET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let (mut bits, mut count, mut out) = (0_u32, 0_u32, Vec::new());
    for letter in text.bytes().take_while(|b| *b != b'=') {
        let value = SET.iter().position(|s| *s == letter).unwrap();
        bits = (bits << 6) | u32::try_from(value).unwrap();
        count += 6;
        if count >= 8 {
            count -= 8;
            out.push(u8::try_from((bits >> count) & 0xff).unwrap());
        }
    }
    out
}

#[test]
fn a_server_without_hello_gets_auth() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "HELLO" => send("-ERR unknown command 'HELLO'\r\n"),
            _ => usual(words),
        });
        let mut settings = settings(&fake);
        settings.credentials = Some(Credentials::new(None, "x".to_owned()));
        let (connection, _) = open(&handle, &settings).await;
        assert_eq!(fake.log.words()[1], "AUTH x");
        connection.close().await;
        fake.stop().await;
    });
}

#[test]
fn a_refused_login_fails_the_connect_with_the_reply() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, _| {
            send("-WRONGPASS invalid username-password pair\r\n")
        });
        let mut settings = settings(&fake);
        settings.credentials = Some(Credentials::new(None, "x".to_owned()));
        let timer: Arc<dyn Timer> = Arc::new(ManualTimer::new());
        let error = Connection::connect(&handle, timer, &settings)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ClientError::Server(e) if e.is_auth_failure()),
            "{error:?}"
        );
        fake.stop().await;
    });
}

#[test]
fn a_thousand_callers_of_one_connection_each_get_their_own_reply() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| usual(words));
        let (connection, _) = open(&handle, &settings(&fake)).await;
        let connection = Arc::new(connection);
        let mut callers = JoinSet::new(&handle);
        for caller in 0..1000 {
            let connection = Arc::clone(&connection);
            callers.spawn(async move {
                let key = format!("k{caller}");
                let replies = connection.send(&get(&key)).await.unwrap();
                assert_eq!(replies, [Value::Bulk(key.into_bytes())]);
            });
        }
        let mut done = 0;
        while let Some(result) = callers.join_next().await {
            result.unwrap();
            done += 1;
        }
        assert_eq!(done, 1000);
        assert_eq!(fake.log.accepted(), 1);
        drop(callers);
        Arc::into_inner(connection).unwrap().close().await;
        fake.stop().await;
    });
}

#[test]
fn a_reply_that_arrives_byte_by_byte_is_one_reply() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "SMISMEMBER" => Act::Split(b">1\r\n+note\r\n*2\r\n:1\r\n:0\r\n".to_vec()),
            _ => usual(words),
        });
        let (connection, _) = open(&handle, &settings(&fake)).await;
        let mut pipeline = Pipeline::new();
        pipeline.cmd("SMISMEMBER").arg("s").arg("a").arg("b");
        let replies = connection.send(&pipeline).await.unwrap();
        assert_eq!(
            replies,
            [Value::Array(vec![Value::Integer(1), Value::Integer(0)])]
        );
        connection.close().await;
        fake.stop().await;
    });
}

// follows valkey-go (owner decision 2026-12-23); semaffore/GLIDE: the same with no second call before it. A
// connection that has never been shared is closed by a deadline (`client_liveness.rs`).
#[test]
fn a_caller_that_gives_up_does_not_shift_the_replies() {
    run(|handle| async move {
        let gate = Arc::new(Semaphore::new(0));
        let held = Arc::clone(&gate);
        let fake = Fake::start(&handle, move |_, words| match words {
            [name, key] if name == "GET" && key == "slow" => {
                Act::Wait(Arc::clone(&held), bulk("slow").into_bytes())
            }
            _ => usual(words),
        });
        let (connection, _) = open(&handle, &settings(&fake)).await;
        share(&connection).await;
        let slow = get("slow");
        let gave_up = sr_rt::race2(connection.send(&slow), async {
            until("the slow get arrived", || {
                fake.log.words().iter().any(|c| c == "GET slow")
            })
            .await;
        })
        .await;
        assert!(matches!(gave_up, sr_rt::Race2::Second(())));
        gate.add_permits(1);
        let replies = connection.send(&get("next")).await.unwrap();
        assert_eq!(replies, [Value::Bulk(b"next".to_vec())]);
        connection.close().await;
        fake.stop().await;
    });
}

#[test]
fn a_closed_connection_fails_every_call_in_flight() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words {
            [name, key] if name == "GET" && key == "drop" => Act::Close(b"$4\r\nha".to_vec()),
            [name, _] if name == "GET" => Act::Mute,
            _ => usual(words),
        });
        let (connection, _) = open(&handle, &settings(&fake)).await;
        let (one, two, three) = (get("drop"), get("b"), get("c"));
        let (a, b) = sr_rt::join2(
            connection.send(&one),
            sr_rt::join2(connection.send(&two), connection.send(&three)),
        )
        .await;
        for (name, result) in [("first", a), ("second", b.0), ("third", b.1)] {
            assert!(
                matches!(result, Err(ClientError::Connection(_))),
                "{name}: {result:?}"
            );
        }
        connection.broken().await;
        assert!(matches!(
            connection.send(&get("late")).await,
            Err(ClientError::Connection(_))
        ));
        connection.close().await;
        fake.stop().await;
    });
}

#[test]
fn a_reply_that_is_no_protocol_fails_the_connection_as_malformed() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "GET" => send("?what\r\n"),
            _ => usual(words),
        });
        let (connection, _) = open(&handle, &settings(&fake)).await;
        let result = connection.send(&get("k")).await;
        assert!(
            matches!(result, Err(ClientError::Malformed(_))),
            "{result:?}"
        );
        connection.close().await;
        fake.stop().await;
    });
}

// GLIDE times out the one request: the connection stays, and the late reply is read and discarded.
// follows valkey-go (owner decision 2026-12-23); semaffore/GLIDE: the same with no second call before it. A
// connection that has never been shared is closed by a deadline (`client_liveness.rs`).
#[test]
fn a_stalled_reply_times_out_its_request_only() {
    run(|handle| async move {
        let gate = Arc::new(Semaphore::new(0));
        let held = Arc::clone(&gate);
        let fake = Fake::start(&handle, move |_, words| match words {
            [name, key] if name == "GET" && key == "slow" => {
                Act::Wait(Arc::clone(&held), bulk("slow").into_bytes())
            }
            _ => usual(words),
        });
        let (connection, timer) = open(&handle, &settings(&fake)).await;
        share(&connection).await;
        let (slow, next) = (get("slow"), get("next"));
        let start_next = AtomicBool::new(false);
        let gave_up = AtomicBool::new(false);
        let (first, (second, ())) = sr_rt::join2(
            async {
                let result = connection.send(&slow).await;
                gave_up.store(true, Ordering::SeqCst);
                result
            },
            sr_rt::join2(
                async {
                    until("the second call may start", || {
                        start_next.load(Ordering::SeqCst)
                    })
                    .await;
                    connection.send(&next).await
                },
                async {
                    until("the slow get arrived", || {
                        fake.log.words().iter().any(|c| c == "GET slow")
                    })
                    .await;
                    until("the first bound", || timer.sleepers() >= 1).await;
                    timer.advance(Duration::from_millis(500));
                    let before = timer.sleepers();
                    start_next.store(true, Ordering::SeqCst);
                    until("the second bound", || timer.sleepers() > before).await;
                    timer.advance(Duration::from_millis(500));
                    until("the first call gave up", || gave_up.load(Ordering::SeqCst)).await;
                    // the reply of the first call is late, not lost
                    gate.add_permits(1);
                },
            ),
        )
        .await;
        assert_eq!(first, Err(ClientError::Timeout));
        assert_eq!(second, Ok(vec![Value::Bulk(b"next".to_vec())]));
        assert!(!connection.is_broken());
        assert_eq!((fake.log.accepted(), fake.log.closed()), (1, 0));
        connection.close().await;
        fake.stop().await;
    });
}

// follows valkey-go (owner decision 2026-12-23); semaffore/GLIDE: the same with no second call before it. A
// connection that has never been shared is closed by a deadline (`client_liveness.rs`).
#[test]
fn a_server_that_never_answers_times_every_call_out() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "GET" => Act::Mute,
            _ => usual(words),
        });
        let (connection, timer) = open(&handle, &settings(&fake)).await;
        share(&connection).await;
        for turn in 1..=3 {
            let pipeline = get("k");
            let (result, ()) = sr_rt::join2(connection.send(&pipeline), async {
                until("the get arrived", || {
                    fake.log.words().iter().filter(|c| *c == "GET k").count() == turn
                })
                .await;
                until("the bound", || timer.sleepers() >= 1).await;
                timer.advance(Duration::from_secs(1));
            })
            .await;
            assert_eq!(result, Err(ClientError::Timeout), "turn {turn}");
        }
        assert!(!connection.is_broken());
        connection.close().await;
        fake.stop().await;
    });
}

#[test]
fn transactions_are_written_whole_and_answer_with_the_exec_array() {
    run(|handle| async move {
        let queued = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let fake = Fake::start(&handle, move |_, words| {
            let mut queued = queued.lock().unwrap();
            match words[0].as_str() {
                "MULTI" => send("+OK\r\n"),
                "EXEC" => {
                    let mut reply = format!("*{}\r\n", queued.len());
                    for key in queued.drain(..) {
                        reply.push_str(&bulk(&key));
                    }
                    Act::Send(reply.into_bytes())
                }
                "GET" => {
                    queued.push(words[1].clone());
                    send("+QUEUED\r\n")
                }
                _ => usual(words),
            }
        });
        let (connection, _) = open(&handle, &settings(&fake)).await;
        let connection = Arc::new(connection);
        let mut callers = JoinSet::new(&handle);
        for caller in 0..200 {
            let connection = Arc::clone(&connection);
            callers.spawn(async move {
                let (a, b) = (format!("a{caller}"), format!("b{caller}"));
                let mut pipeline = Pipeline::new();
                pipeline.atomic();
                pipeline.cmd("GET").arg(&a);
                pipeline.cmd("GET").arg(&b);
                let replies = connection.send(&pipeline).await.unwrap();
                assert_eq!(
                    replies,
                    [Value::Bulk(a.into_bytes()), Value::Bulk(b.into_bytes())]
                );
            });
        }
        while let Some(result) = callers.join_next().await {
            result.unwrap();
        }
        drop(callers);
        let words = fake.log.words();
        let blocks: Vec<&[String]> = words[2..].chunks(4).collect();
        assert_eq!(blocks.len(), 200);
        for block in blocks {
            assert_eq!(block[0], "MULTI");
            assert_eq!(block[3], "EXEC");
        }
        Arc::into_inner(connection).unwrap().close().await;
        fake.stop().await;
    });
}

#[test]
fn a_refused_transaction_keeps_which_reply_refused_it() {
    const NOPERM: &str = "-NOPERM User relay has no permissions to run the 'multi' command\r\n";
    const ABORT: &str = "-EXECABORT Transaction discarded because of previous errors.\r\n";
    let cases = [
        // name, reply to MULTI, to GET, to EXEC, MULTI refused, first error code
        (
            "multi refused",
            NOPERM,
            "$1\r\nv\r\n",
            "-ERR EXEC without MULTI\r\n",
            true,
            "NOPERM",
        ),
        (
            "queued command refused",
            "+OK\r\n",
            "-ERR nope\r\n",
            ABORT,
            false,
            "ERR",
        ),
    ];
    for (name, multi, get_reply, exec, multi_refused, code) in cases {
        run(|handle| async move {
            let fake = Fake::start(&handle, move |_, words| match words[0].as_str() {
                "MULTI" => send(multi),
                "GET" => send(get_reply),
                "EXEC" => send(exec),
                _ => usual(words),
            });
            let (connection, _) = open(&handle, &settings(&fake)).await;
            let mut pipeline = get("k");
            pipeline.atomic();
            let error = connection.send(&pipeline).await.unwrap_err();
            let ClientError::Refused(refused) = &error else {
                panic!("{name}: {error:?}");
            };
            assert_eq!(refused.multi.is_some(), multi_refused, "{name}");
            assert_eq!(
                error.server_error().and_then(sr_resp::ServerError::code),
                Some(code),
                "{name}"
            );
            // sent once
            let execs = fake.log.words().iter().filter(|c| *c == "EXEC").count();
            assert_eq!(execs, 1, "{name}");
            // the connection stays usable
            assert!(connection.send(&get("x")).await.is_ok(), "{name}");
            connection.close().await;
            fake.stop().await;
        });
    }
}

#[test]
fn connections_killed_two_thousand_times_leave_nothing_behind() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "GET" => Act::Close(Vec::new()),
            _ => usual(words),
        });
        let settings = settings(&fake);
        let timer: Arc<dyn Timer> = Arc::new(ManualTimer::new());
        for turn in 0..2000 {
            let connection = Connection::connect(&handle, Arc::clone(&timer), &settings)
                .await
                .unwrap();
            let result = connection.send(&get("k")).await;
            assert!(
                matches!(result, Err(ClientError::Connection(_))),
                "turn {turn}: {result:?}"
            );
            // dropped, not closed: the drop alone has to end both tasks
            drop(connection);
        }
        // the listener and the accept loop are what is left
        until("the tasks ended", || handle.alive_tasks() == 1).await;
        until("the descriptors closed", || handle.registered_fds() == 1).await;
        fake.stop().await;
    });
}

/// A caller that was told of the loss must not find the connection usable, or it would send on it again instead of
/// waiting for the next one.
#[test]
fn a_caller_told_of_the_loss_finds_the_connection_broken() {
    run(|handle| async move {
        let fake = Fake::start(&handle, |_, words| match words[0].as_str() {
            "GET" => Act::Close(Vec::new()),
            _ => usual(words),
        });
        for turn in 0..500 {
            let (connection, _timer) = open(&handle, &settings(&fake)).await;
            assert!(connection.send(&get("k")).await.is_err(), "{turn}");
            assert!(connection.is_broken(), "{turn}");
            connection.close().await;
        }
        fake.stop().await;
    });
}
