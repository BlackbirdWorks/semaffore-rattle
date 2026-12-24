//! Rows on what is read again, what is told of a refusal, held connections, slow parses and the forms of a document.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use sr_core::segments::{meta_key, MetaRead, Store};
use sr_core::state::Readiness;
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{oneshot, yield_now, Config, Handle, Runtime};

use super::{
    defines_beta, flag_file, named, rig_at, rig_over, segments_bucket, segments_rig, served,
    setup_with, value, Mem, Rig, BROKEN, BROKEN_OTHER, GATED, KEY, NOT_FAILING, SEGMENTS_SET,
    SEGMENT_SET, SET, SET_AB, SNAPSHOT, STATIC_SEGMENTS, TOLD, VALID_AGAIN,
};
use crate::common::{leaving_no_descriptor, no_task_left, run, BOUND};
use crate::seg_store::MemoryStore;

/// A rig with `stores`, whose states of the connections tell to the sink of the rig.
fn stores_rig(handle: &Handle, mem: &Arc<Mem>, stores: BTreeMap<String, Arc<dyn Store>>) -> Rig {
    let mut rig = rig_over(handle, mem);
    let log = Logger::new(Format::Text, Level::Info, Arc::new(rig.sink.clone()));
    rig.loader = rig.loader.with_segments(setup_with(stores, log));
    rig
}

fn mem_store(connection: &str) -> (Arc<MemoryStore>, BTreeMap<String, Arc<dyn Store>>) {
    let store = Arc::new(MemoryStore::default());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    (store, BTreeMap::from([(connection.to_owned(), shared)]))
}

fn gets(mem: &Mem) -> u64 {
    mem.gets.load(Ordering::SeqCst)
}

fn told(sink: &Capture) -> usize {
    sink.lines_with(TOLD)
}

/// Refused content is judged once per version: a flag file or a segments file that never loaded and is invalid is not
/// read again while it stays the same (semaphore: `TestSource_Poll_UnchangedObjectsAreNotRead`; the source reads an
/// object once per version and the consumer judges the bytes, so three polls of unchanged bad content cost the three
/// reads of the first).
#[test]
fn unchanged_bad_content_that_never_loaded_is_read_once() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET_AB);
        mem.put("a.yaml", &named("fa", 1));
        mem.put("b.yaml", BROKEN);
        let mut rig = rig_over(&handle, &mem);
        for _ in 0..3 {
            rig.loader.pass().await;
        }
        assert_eq!(gets(&mem), 3, "set file, a, b: once");
        assert_eq!(value(&rig, "fa").await, Some(1));
        // a change of the bad content is read again
        mem.put("b.yaml", BROKEN_OTHER);
        rig.loader.pass().await;
        assert_eq!(gets(&mem), 4);
        // the same for a segments file
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENT_SET);
        mem.put("f.yaml", GATED);
        mem.put("segs.yaml", BROKEN);
        let mut rig = segments_rig(&handle, &mem);
        for _ in 0..3 {
            rig.loader.pass().await;
        }
        assert_eq!(gets(&mem), 3, "set file, flags, segments: once");
    });
}

/// `redact` keeps the class, the count and the first problem of a rule that is broken, and the line of a document that
/// does not decode: a segments file that moves from one broken rule to another is told again, as `problemKey` does
/// (`TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`), and no value reaches the log.
#[test]
fn two_different_reasons_of_one_file_are_told_twice_and_no_value_is_logged() {
    run(|handle| async move {
        const SECRET_LOOKING: &str = "c2VjcmV0LWxvb2tpbmc=";
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SEGMENT_SET);
        mem.put("f.yaml", GATED);
        mem.put("segs.yaml", SNAPSHOT);
        let (_, stores) = mem_store("mem");
        let mut rig = stores_rig(&handle, &mem, stores);
        rig.loader.pass().await;
        let value_text = super::decode(SECRET_LOOKING);
        let bodies = [
            format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: \"{value_text}!\", members: [x]}}\n"
            ),
            "kind: Wrong\nsegments: []\n".to_owned(),
            "segments: [not a list".to_owned(),
        ];
        for body in &bodies {
            mem.put("segs.yaml", body);
            // the first pass that sees a problem tells nothing, the second tells it
            rig.loader.pass().await;
            rig.loader.pass().await;
        }
        let all = rig.sink.text();
        assert_eq!(told(&rig.sink), 3, "{all}");
        assert!(
            all.contains("1 problems, first problem: segments[0].name"),
            "{all}"
        );
        assert!(
            all.contains("first problem: kind: kind must be Segments"),
            "{all}"
        );
        assert!(all.contains("decode error"), "{all}");
        assert!(!all.contains(&value_text), "no value in the log: {all}");
    });
}

/// A flag set file that becomes valid with other API keys while every flag file is invalid: the last good flags go
/// under the new keys and the dropped key is free (`TestConsumer_LastGoodContentGoesUnderTheNewKeys`; sequence (viii)).
#[test]
fn last_good_flags_go_under_the_new_keys_when_every_flag_file_breaks() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET_AB);
        mem.put("a.yaml", &named("fa", 1));
        mem.put("b.yaml", &named("fb", 1));
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(
            rig.registry.load().resolve(KEY).map(|s| s.flags.len()),
            Some(2)
        );
        mem.put(
            "sets/s.yaml",
            "name: s\napiKeys: [other-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n",
        );
        mem.put("a.yaml", BROKEN);
        mem.put("b.yaml", BROKEN);
        rig.loader.pass().await;
        let snapshot = rig.registry.load();
        assert_eq!(
            snapshot.resolve("other-key").map(|s| s.flags.len()),
            Some(2)
        );
        assert!(snapshot.resolve(KEY).is_none(), "the dropped key is free");
    });
}

/// (ix) One flag file cannot be read in the store while the other changes: the new a and the old b are served, the
/// failure counts, and an unreadable file is told at once (`Consumer.serve` falls back for any problem of a file; no Go
/// test pins the told-at-once of an unreadable file, `stillSettling` reads only invalid and missing).
#[test]
fn a_transport_error_on_one_flag_file_while_another_changes() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET_AB);
        mem.put("a.yaml", &named("fa", 1));
        mem.put("b.yaml", &named("fb", 1));
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        mem.put("a.yaml", &named("fa", 2));
        mem.put("b.yaml", &named("fb", 5));
        mem.down.lock().unwrap().insert("b.yaml".to_owned());
        let report = rig.loader.pass().await;
        assert_eq!(report.failures, 1);
        assert_eq!(value(&rig, "fa").await, Some(2), "a is new");
        assert_eq!(value(&rig, "fb").await, Some(1), "b is the old one");
        assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
        assert_eq!(told(&rig.sink), 1, "told at once");
        mem.down.lock().unwrap().clear();
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fb").await, Some(5));
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

/// (x) What is SERVED across a partial pass and then a full one: the partial pass (the request limit stops the listing)
/// keeps what was served; the full pass applies the change and holds the broken file.
#[test]
fn what_is_served_across_a_partial_pass_and_then_a_full_one() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET_AB);
        mem.put("a.yaml", &named("fa", 1));
        mem.put("b.yaml", &named("fb", 1));
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        mem.put("a.yaml", &named("fa", 2));
        mem.put("b.yaml", BROKEN);
        mem.refuse_list.store(true, Ordering::SeqCst);
        rig.loader.pass().await;
        assert_eq!(
            value(&rig, "fa").await,
            Some(1),
            "a partial pass keeps what was served"
        );
        assert_eq!(value(&rig, "fb").await, Some(1));
        mem.refuse_list.store(false, Ordering::SeqCst);
        rig.loader.pass().await;
        assert_eq!(value(&rig, "fa").await, Some(2), "the full pass applies a");
        assert_eq!(value(&rig, "fb").await, Some(1), "and holds the old b");
        assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    });
}

/// Low 4: while a flag set file is unusable and held whole, a flag file of it that was failing and reads again is not
/// told as recovered (`noteRecoveredFiles`, the `unt.cur == nil` branch); it is told when the flag set file is usable.
#[test]
fn a_failing_file_of_a_held_flag_set_stays_failing_until_the_set_file_is_usable() {
    run(|handle| async move {
        let mem = Arc::new(Mem::default());
        mem.put("sets/s.yaml", SET_AB);
        mem.put("a.yaml", &named("fa", 1));
        mem.put("b.yaml", &named("fb", 1));
        let mut rig = rig_over(&handle, &mem);
        rig.loader.pass().await;
        mem.put("b.yaml", BROKEN);
        rig.loader.pass().await;
        rig.loader.pass().await;
        assert_eq!(told(&rig.sink), 1);
        // the flag set file breaks, and b is fixed meanwhile
        mem.put("sets/s.yaml", "not: [a set");
        mem.put("b.yaml", &named("fb", 2));
        rig.loader.pass().await;
        rig.loader.pass().await;
        assert_eq!(
            rig.sink.lines_with(NOT_FAILING),
            0,
            "held whole: b stays failing"
        );
        mem.put("sets/s.yaml", SET_AB);
        rig.loader.pass().await;
        assert_eq!(rig.sink.lines_with(NOT_FAILING), 1);
        assert_eq!(value(&rig, "fb").await, Some(2));
    });
}

const DENIED_WARNING: &str = "may not read the metadata";
const DYNAMIC_SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: sa, connection: c, mode: snapshot}\n";

/// A rig whose segments file names one snapshot segment on the connection `c`, whose store denies the metadata read.
fn denied_rig(handle: &Handle, mem: &Arc<Mem>) -> (Rig, Arc<MemoryStore>) {
    let (store, stores) = mem_store("c");
    store.put_meta(&meta_key("", "sa"), MetaRead::Denied);
    (stores_rig(handle, mem, stores), store)
}

/// The state of a denied metadata read belongs to the connection (semaphore keeps it on the provider, which outlives a
/// reload, `valkeysegment.disableMeta`): a reload that rebuilds the segments neither warns again nor reads again
/// before the one minute is up.
#[test]
fn a_reload_keeps_the_denial_of_the_metadata_of_a_connection() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put("segs.yaml", DYNAMIC_SEGMENTS);
        let (mut rig, store) = denied_rig(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(rig.sink.lines_with(DENIED_WARNING), 1);
        assert_eq!(store.meta_calls(), 1);
        // another definition: the segments are built again
        mem.put(
            "segs.yaml",
            &format!("{DYNAMIC_SEGMENTS}  - {{name: other, members: [alice]}}\n"),
        );
        rig.loader.pass().await;
        assert!(
            rig.registry
                .load()
                .resolve(KEY)
                .and_then(|s| s.segments.clone())
                .is_some_and(|h| h.0.defines("other")),
            "the segments were rebuilt"
        );
        assert_eq!(rig.sink.lines_with(DENIED_WARNING), 1, "told once");
        assert_eq!(store.meta_calls(), 1, "not read before the retry is due");
    });
}

/// The state belongs to the connection, not to the segments that follow it (the provider outlives them): when no
/// segment follows the connection for a while and one comes back, the denial is still there (no new warning, no read
/// before the retry is due).
#[test]
fn the_denial_of_a_connection_outlives_the_segments_that_follow_it() {
    run(|handle| async move {
        let mem = segments_bucket();
        mem.put("segs.yaml", DYNAMIC_SEGMENTS);
        let (mut rig, store) = denied_rig(&handle, &mem);
        rig.loader.pass().await;
        assert_eq!(rig.sink.lines_with(DENIED_WARNING), 1);
        mem.put("segs.yaml", STATIC_SEGMENTS);
        rig.loader.pass().await;
        mem.put("segs.yaml", DYNAMIC_SEGMENTS);
        rig.loader.pass().await;
        assert_eq!(
            rig.sink.lines_with(DENIED_WARNING),
            1,
            "the state is the connection's"
        );
        assert_eq!(store.meta_calls(), 1);
    });
}

/// The one blocking thread of the runtime, taken by the test until this is dropped: a parse of the loader, which runs on
/// that thread, waits behind it.
type Held = std::sync::mpsc::Sender<()>;

/// Run `test` on a runtime with one thread for the tasks and one blocking thread.
fn with_one_blocking_thread<F: Future<Output = ()>>(test: impl FnOnce(Handle) -> F) {
    leaving_no_descriptor(|| {
        let mut runtime = Runtime::with_config(Config::new(1).blocking_threads(1)).unwrap();
        let handle = runtime.handle();
        runtime.block_on(test(handle));
        no_task_left(&runtime);
        runtime.shutdown(Duration::from_secs(30));
    });
}

/// Take the blocking thread, behind every job that waits for it now: dropping `previous` lets those run.
async fn hold_parses(handle: &Handle, previous: Option<Held>) -> Held {
    let (held, release) = std::sync::mpsc::channel::<()>();
    let (taken, is_taken) = oneshot::channel();
    let job = handle.spawn_blocking(move || {
        let _ = taken.send(());
        // ends when the sender is dropped
        let _ = release.recv();
    });
    drop(previous);
    is_taken.await.unwrap();
    // the job has started and runs to its end: dropping its handle does not end it
    drop(job);
    held
}

/// Poll `pass` once: it goes as far as it can, and whether it still waits.
async fn still_waits(pass: Pin<&mut impl Future>) -> bool {
    let mut pass = pass;
    std::future::poll_fn(|cx| Poll::Ready(pass.as_mut().poll(cx).is_pending())).await
}

/// Go parses on a goroutine that the scheduler preempts, so requests are answered while a document is parsed. The
/// runtime of this test has one thread for its tasks, and the parse is held on the blocking thread: a parse on the
/// thread of the tasks would end the pass at once.
#[test]
fn requests_are_answered_while_a_slow_document_is_parsed() {
    struct Case {
        name: &'static str,
        input: (&'static str, String),
        /// The value served and whether the segment `beta` is defined, after the parse.
        want: (Option<i64>, bool),
    }
    let cases = [
        Case {
            name: "a flag file",
            input: ("f.yaml", flag_file(2)),
            want: (Some(2), true),
        },
        Case {
            name: "a flag set file, refused for its unknown field",
            input: ("sets/s.yaml", format!("{SET}extra: 1\n")),
            want: (Some(1), true),
        },
        Case {
            name: "a segments file",
            input: ("segs.yaml", STATIC_SEGMENTS.replace("beta", "gamma")),
            want: (Some(1), false),
        },
    ];
    with_one_blocking_thread(|handle| async move {
        for Case { name, input, want } in cases {
            let mem = segments_bucket();
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            let before = rig.loader.stats().documents_parsed;
            mem.put(input.0, &input.1);
            let held = hold_parses(&handle, None).await;
            {
                let mut pass = pin!(rig.loader.pass());
                assert!(still_waits(pass.as_mut()).await, "{name}: no parse to hold");
                for _ in 0..3 {
                    let registry = Arc::clone(&rig.registry);
                    let request = handle.spawn(async move { served(&registry, KEY, "f").await });
                    assert_eq!(request.await.unwrap(), Some(1), "{name}: during the parse");
                    assert!(
                        still_waits(pass.as_mut()).await,
                        "{name}: the parse is held"
                    );
                }
                drop(held);
                pass.await;
            }
            let got = (value(&rig, "f").await, defines_beta(&rig));
            assert_eq!(got, want, "{name}");
            let parses = rig.loader.stats().documents_parsed.saturating_sub(before);
            assert_eq!(
                parses, 1,
                "{name}: the held parse is of the changed document"
            );
        }
    });
}

/// A pass that is dropped while a document is parsed (its bound, or a stop) leaves the parse with the loader: the next
/// pass takes its result, or waits for it and reads the newer content.
#[test]
fn a_pass_dropped_during_a_parse_is_made_good_by_the_next() {
    struct Case {
        name: &'static str,
        input: Option<String>,
        /// The value served, and the parses started by both passes: set file, flag file and segments file.
        want: (i64, usize),
    }
    let cases = [
        Case {
            name: "the same content",
            input: None,
            want: (1, 3),
        },
        Case {
            name: "newer content",
            input: Some(flag_file(2)),
            want: (2, 4),
        },
    ];
    with_one_blocking_thread(|handle| async move {
        for Case { name, input, want } in cases {
            let mem = segments_bucket();
            let mut rig = segments_rig(&handle, &mem);
            let mut held = hold_parses(&handle, None).await;
            {
                let mut pass = pin!(rig.loader.pass());
                assert!(still_waits(pass.as_mut()).await, "{name}: the set file");
                held = hold_parses(&handle, Some(held)).await;
                // the finished parse reaches the pass through a task of its own: poll until the flag file is read
                let began = Instant::now();
                while gets(&mem) < 2 {
                    assert!(began.elapsed() < BOUND, "{name}: the flag file is not read");
                    yield_now().await;
                    assert!(still_waits(pass.as_mut()).await, "{name}: the flag file");
                }
            }
            // the set file and then the flag file were read: the parse of the flag file is held
            assert_eq!(gets(&mem), 2, "{name}");
            assert!(rig.registry.load().resolve(KEY).is_none(), "{name}");
            if let Some(newer) = input {
                mem.put("f.yaml", &newer);
            }
            {
                let mut pass = pin!(rig.loader.pass());
                assert!(still_waits(pass.as_mut()).await, "{name}: the next pass");
                drop(held);
                pass.await;
            }
            let got = (value(&rig, "f").await, rig.loader.stats().documents_parsed);
            assert_eq!(got, (Some(want.0), want.1), "{name}");
        }
    });
}

/// Drop a pass once it has asked for one object and the parse of that one is held.
async fn drop_during_the_parse(handle: &Handle, rig: &mut Rig, mem: &Mem, name: &str) {
    let asked = gets(mem);
    let held = hold_parses(handle, None).await;
    {
        let pass = pin!(rig.loader.pass());
        assert!(still_waits(pass).await, "{name}: no parse to hold");
    }
    assert_eq!(gets(mem), asked.saturating_add(1), "{name}");
    drop(held);
}

/// An object changes, the pass that reads the new content is dropped, and the object goes back to the version that was
/// refused: the refusal is still reported, and nothing is said to have recovered.
#[test]
fn a_refusal_is_still_reported_after_a_dropped_pass() {
    struct Case {
        name: &'static str,
        input: (&'static str, String),
    }
    let cases = [
        Case {
            name: "a flag file",
            input: ("f.yaml", flag_file(2)),
        },
        Case {
            name: "a flag set file",
            input: ("sets/s.yaml", format!("{SEGMENTS_SET}extra: 1\n")),
        },
    ];
    with_one_blocking_thread(|handle| async move {
        for Case { name, input } in cases {
            let mem = segments_bucket();
            mem.put("f.yaml", &flag_file(1));
            mem.put(input.0, BROKEN);
            let refused = mem.files.lock().unwrap().get(input.0).cloned().unwrap();
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            rig.loader.pass().await;
            let before = told(&rig.sink);
            assert_eq!(before, 1, "{name}: {}", rig.sink.text());
            mem.put(input.0, &input.1);
            drop_during_the_parse(&handle, &mut rig, &mem, name).await;
            mem.files
                .lock()
                .unwrap()
                .insert(input.0.to_owned(), refused);
            rig.loader.pass().await;
            rig.loader.pass().await;
            let got = (
                told(&rig.sink),
                rig.sink.lines_with(NOT_FAILING),
                rig.sink.lines_with(VALID_AGAIN),
            );
            assert_eq!(got, (before, 0, 0), "{name}: {}", rig.sink.text());
        }
    });
}

#[derive(Clone, Copy)]
enum Form {
    Little,
    Big,
    NoMark,
    CutInAUnit,
    TwoMarks,
}

fn encoded(form: Form, text: &str) -> Vec<u8> {
    let marked = match form {
        Form::Little | Form::Big | Form::CutInAUnit => format!("\u{feff}{text}"),
        Form::NoMark => text.to_owned(),
        Form::TwoMarks => format!("\u{feff}\u{feff}{text}"),
    };
    let mut bytes: Vec<u8> = marked
        .encode_utf16()
        .flat_map(|unit| match form {
            Form::Big => unit.to_be_bytes(),
            Form::Little | Form::NoMark | Form::CutInAUnit | Form::TwoMarks => unit.to_le_bytes(),
        })
        .collect();
    if matches!(form, Form::CutInAUnit) {
        bytes.push(b'x');
    }
    bytes
}

/// `yaml.v3` reads a document in UTF-16 behind its byte order mark, so the relay does too, for each of the three kinds
/// of document. Without the mark, cut in a unit, or with a second mark it is refused (each row run on semaphore).
#[test]
fn documents_in_utf_16_are_read_as_semaphore_reads_them() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            object: &'static str,
            form: Form,
            want: bool,
        }
        let case = |name, object, form, want| Case {
            name,
            object,
            form,
            want,
        };
        let cases = [
            case("segments, little endian", "segs.yaml", Form::Little, true),
            case("segments, big endian", "segs.yaml", Form::Big, true),
            case("flag file", "f.yaml", Form::Little, true),
            case("flag set file", "sets/s.yaml", Form::Big, true),
            case("no byte order mark", "segs.yaml", Form::NoMark, false),
            case("cut in a unit", "segs.yaml", Form::CutInAUnit, false),
            case("two byte order marks", "segs.yaml", Form::TwoMarks, false),
        ];
        let flags = flag_file(1);
        for Case {
            name,
            object,
            form,
            want,
        } in cases
        {
            let mem = Arc::new(Mem::default());
            for (key, text) in [
                ("sets/s.yaml", SEGMENTS_SET),
                ("f.yaml", flags.as_str()),
                ("segs.yaml", STATIC_SEGMENTS),
            ] {
                if key == object {
                    mem.put_bytes(key, encoded(form, text));
                } else {
                    mem.put(key, text);
                }
            }
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert_eq!(
                rig.registry.load().resolve(KEY).is_some(),
                want,
                "{name}: served"
            );
            assert_eq!(defines_beta(&rig), want, "{name}: segment");
        }
    });
}

/// The `spanAttributes` block of a flag (`InternalFlag.IsValid`): a bad one refuses the flag file, as a scheduled step
/// that has one does; a header the operator refuses leaves out that flag only (each row run on semaphore).
#[test]
fn the_span_attributes_block_of_a_flag_is_checked_as_semaphore_checks_it() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            block: &'static str,
            want: (Option<i64>, Option<i64>),
        }
        let case = |name, block, want| Case { name, block, want };
        let both = (Some(1), Some(2));
        let none = (None, None);
        let cases = [
            case(
                "allowed names",
                "  spanAttributes: {requestHeaders: [x-tenant], flagMetadata: [owner]}\n",
                both,
            ),
            case("an empty block", "  spanAttributes: {}\n", both),
            case(
                "a credential header",
                "  spanAttributes: {requestHeaders: [Cookie]}\n",
                none,
            ),
            case(
                "a wildcard",
                "  spanAttributes: {requestHeaders: ['x-*']}\n",
                none,
            ),
            case(
                "an empty header name",
                "  spanAttributes: {requestHeaders: ['']}\n",
                none,
            ),
            case(
                "an empty metadata key",
                "  spanAttributes: {flagMetadata: ['']}\n",
                none,
            ),
            case(
                "a header the operator refuses",
                "  spanAttributes: {requestHeaders: [X-Internal]}\n",
                (None, Some(2)),
            ),
            case(
                "a step with a null block",
                "  scheduledRollout: [{date: 2020-01-01T00:00:00Z, spanAttributes: null}]\n",
                both,
            ),
            case(
                "a step with a block",
                "  scheduledRollout: [{date: 2020-01-01T00:00:00Z, spanAttributes: {}}]\n",
                none,
            ),
        ];
        for Case { name, block, want } in cases {
            let mem = Arc::new(Mem::default());
            mem.put(
                "sets/s.yaml",
                "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n",
            );
            mem.put(
                "f.yaml",
                &format!(
                    "{}{block}g:\n  variations: {{a: 2}}\n  defaultRule: {{variation: a}}\n",
                    flag_file(1)
                ),
            );
            let mut rig = rig_over(&handle, &mem);
            rig.loader = rig
                .loader
                .with_refused_span_headers(&["x-internal".to_owned()]);
            rig.loader.pass().await;
            let got = (value(&rig, "f").await, value(&rig, "g").await);
            assert_eq!(got, want, "{name}");
        }
    });
}

/// An object that the listing shows and that the read does not find, or finds empty: semaphore keeps the last good
/// content of a segments file (`Consumer.serve`) and the last good version of a flag set file (`assignClaims`, phase
/// two).
#[test]
fn an_object_gone_or_empty_between_listing_and_read() {
    run(|handle| async move {
        struct Row {
            name: &'static str,
            key: &'static str,
            body: &'static str,
            empty: bool,
            told: &'static str,
        }
        let row = |name, key, body, empty, told| Row {
            name,
            key,
            body,
            empty,
            told,
        };
        let (gone, empty) = ("the object does not exist", "the object is empty");
        let rows = [
            row(
                "a segments file is gone",
                "segs.yaml",
                STATIC_SEGMENTS,
                false,
                gone,
            ),
            row(
                "a segments file is empty",
                "segs.yaml",
                STATIC_SEGMENTS,
                true,
                empty,
            ),
            row(
                "a flag set file is gone",
                "sets/s.yaml",
                SEGMENTS_SET,
                false,
                gone,
            ),
            row(
                "a flag set file is empty",
                "sets/s.yaml",
                SEGMENTS_SET,
                true,
                empty,
            ),
        ];
        for row in rows {
            let mem = segments_bucket();
            let mut rig = segments_rig(&handle, &mem);
            rig.loader.pass().await;
            assert!(defines_beta(&rig), "{}: before", row.name);
            // a new version, so that the object is read again
            mem.put(row.key, row.body);
            *mem.vanished.lock().unwrap() = Some((row.key, row.empty));
            rig.loader.pass().await;
            rig.loader.pass().await;
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{}", row.name);
            assert!(defines_beta(&rig), "{}", row.name);
            let logged = rig.sink.text();
            assert!(logged.contains(row.told), "{}: {logged}", row.name);
        }
    });
}

/// A flag set file that is not found after a version refused for its API keys alone: semaphore keeps the claims of a
/// file that its source names by key (`keepNamed`), so it goes on serving nothing, and gives a listed one its last good
/// version back (`assignClaims`, phase two).
#[test]
fn a_set_file_gone_after_it_was_refused_for_its_keys() {
    run(|handle| async move {
        let rows = [
            ("named by key", None, Some("sets/s.yaml"), None),
            ("found by a listing", Some("sets/"), None, Some(1)),
        ];
        for (name, prefix, key, served_after) in rows {
            let mem = Arc::new(Mem::default());
            mem.put("f.yaml", &flag_file(1));
            mem.put("sets/s.yaml", SET);
            let mut rig = rig_at(&handle, &mem, prefix, key);
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, Some(1), "{name}: good");
            mem.put(
                "sets/s.yaml",
                &SET.replace("[reload-key]", "[reload-key, reload-key]"),
            );
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, None, "{name}: bad keys");
            mem.put("sets/s.yaml", SET);
            *mem.vanished.lock().unwrap() = Some(("sets/s.yaml", false));
            rig.loader.pass().await;
            rig.loader.pass().await;
            assert_eq!(value(&rig, "f").await, served_after, "{name}: gone");
        }
    });
}
