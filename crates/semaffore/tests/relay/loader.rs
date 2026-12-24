//! The loader and the poll loop over flag files.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::poll::{run_refreshable, PollSettings, Polling, Spread, Waiter};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError};
use sr_core::state::{Readiness, Registry, Status};
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{mpsc, watch, ManualTimer};

use crate::common::{parts, run, TempDir};
use crate::rig::{
    decode, flags_of, prepare, standard_files, start, tenant_set, write, FLAGS_A, TENANT,
};

/// One invalid flag refuses the whole flag file (`flagcheck.Error`); the only file of the flag set is gone with it, so
/// the set is absent (its key answers 401). `onError: bogus` is not a finding and serves everything.
#[test]
fn one_invalid_flag_refuses_the_whole_file() {
    run(|handle| async move {
        let cases = [
            (
                "default rule names an unknown variation",
                "{variations: {a: 1, b: 2}, defaultRule: {variation: zzz}}",
                0,
            ),
            (
                "variations of mixed types",
                "{variations: {a: 1, b: \"x\"}, defaultRule: {variation: a}}",
                0,
            ),
            (
                "a query that does not parse",
                "{variations: {a: 1, b: 2}, targeting: [{query: 'size gt 10 and', variation: b}], defaultRule: {variation: a}}",
                0,
            ),
            (
                "a null variation",
                "{variations: {a: 1, b: ~}, defaultRule: {variation: a}}",
                0,
            ),
            (
                "trackEvents that is not a boolean",
                "{trackEvents: maybe, variations: {a: 1, b: 2}, defaultRule: {variation: a}}",
                0,
            ),
            (
                "a flag-level onError is not a key of the flag and is not rejected",
                "{onError: bogus, variations: {a: 1, b: 2}, defaultRule: {variation: a}}",
                10,
            ),
        ];
        for (name, bad, want_flags) in cases {
            let broken = format!("{FLAGS_A}broken-flag: {bad}\n");
            let files = [
                ("flagsets/tenant.yaml", tenant_set()),
                ("flags-a.yaml", broken),
            ];
            let rig = start(&handle, &files, "").await;
            assert_eq!(flags_of(&rig, TENANT).len(), want_flags, "{name}");
            rig.stop().await;
        }
    });
}

const ONLY: &str = "only:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

#[test]
fn an_unparsable_file_keeps_the_last_good_state() {
    run(|handle| async move {
        let mut rig = start(&handle, &standard_files(), "").await;
        assert_eq!(flags_of(&rig, TENANT).len(), 9);
        write(&rig.dir, "flags-a.yaml", "this: [is not a flag file");
        let report = rig.loader.pass().await;
        assert_eq!(
            flags_of(&rig, TENANT).len(),
            9,
            "last good flags are served"
        );
        assert_eq!(report.failures, 1);
        // the same bad content is not counted again
        assert_eq!(rig.loader.pass().await.failures, 0);
        // a good file replaces them
        write(&rig.dir, "flags-a.yaml", ONLY);
        rig.loader.pass().await;
        assert_eq!(flags_of(&rig, TENANT), vec!["only".to_owned()]);
        rig.stop().await;
    });
}

/// `polling/load.go`: an object of zero bytes is the transient problem "the object is empty": the last good content
/// stays, nothing counts as a store failure, and a set whose only object is empty is not served. The same holds for a
/// flag set file. A file of blank lines is a file with no flags and is served.
#[test]
fn a_zero_byte_object_is_refused_and_the_last_good_state_kept() {
    run(|handle| async move {
        let cases = [
            ("empty flag file after a good one", "flags-a.yaml", "", 9),
            (
                "empty flag set file after a good one",
                "flagsets/tenant.yaml",
                "",
                9,
            ),
            (
                "blank lines are a file with no flags",
                "flags-a.yaml",
                "\n\n",
                0,
            ),
        ];
        for (name, path, then, want_after) in cases {
            let mut rig = start(&handle, &standard_files(), "").await;
            assert_eq!(flags_of(&rig, TENANT).len(), 9, "{name}");
            write(&rig.dir, path, then);
            let report = rig.loader.pass().await;
            assert_eq!(report.failures, 0, "{name}: not a store failure");
            assert_eq!(flags_of(&rig, TENANT).len(), want_after, "{name}");
            rig.stop().await;
        }
        let firsts = [
            (
                "empty flag file at the first pass",
                [
                    ("flagsets/tenant.yaml", tenant_set()),
                    ("flags-a.yaml", String::new()),
                ],
            ),
            (
                "empty flag set file at the first pass",
                [
                    ("flagsets/tenant.yaml", String::new()),
                    ("flags-a.yaml", FLAGS_A.to_owned()),
                ],
            ),
        ];
        for (name, input) in firsts {
            let rig = start(&handle, &input, "").await;
            assert!(flags_of(&rig, TENANT).is_empty(), "{name}");
            rig.stop().await;
        }
    });
}

const UNKNOWN_SET: &str =
    "name: s\napiKeys: [KEY]\nflags:\n  - key: flags.yaml\n  - key: a/flags2.yaml\n";
const UNKNOWN_F1: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, bogusDefault: 1}\n  bogusFlag: 1\n  targeting:\n    - {name: r, query: 'a eq 1', variation: a, bogusRule: 2}\n    - {name: r2, query: 'a eq 2', variation: a, zz: 1, aa: 2}\n  metadata: {free: 1}\n";
const UNKNOWN_CLEAN: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const UNKNOWN_F2: &str = "g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  zzz: 1\n";
const UNKNOWN_F1_NAME: &str = "f-2afce97f4663-58304645";
const CLEARED: &str = "unknown fields cleared in flag files and segments files";

/// The paths the Go relay logged for `UNKNOWN_F1`, with the name of its object.
fn f1_paths() -> Vec<String> {
    [
        "f.bogusFlag",
        "f.defaultRule.bogusDefault",
        "f.targeting[0].bogusRule",
        "f.targeting[1].aa",
        "f.targeting[1].zz",
    ]
    .map(|path| format!("{UNKNOWN_F1_NAME}/{path}"))
    .to_vec()
}

/// What a WARN line of the unknown fields holds: the kind, the count and the paths.
fn warned(count: usize, paths: &[String]) -> Vec<String> {
    vec![
        "unknown fields in flag files and segments files".to_owned(),
        "kind=\"flags\"".to_owned(),
        format!("count={count}"),
        format!("fields={paths:?}"),
    ]
}

fn unknown_lines(sink: &Capture) -> Vec<String> {
    sink.text()
        .lines()
        .filter(|line| line.contains("unknown fields"))
        .map(str::to_owned)
        .collect()
}

/// `relaycore.unknownFields` (`TestCore_UnknownFields`, `logspam_test.go`): the unknown keys of the flag files are told
/// once for a kind when the count or the paths change, in the order of the object names, ten paths at most, never a
/// value; a kind that has none again tells that it is cleared; a pass that changes nothing tells nothing. The rows are
/// what the Go relay logged for these files (the object names are hashes of the place and the content, so they are
/// the same in both).
#[test]
fn unknown_keys_are_told_once_per_change_and_once_when_cleared() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            input: Vec<(&'static str, String)>,
            want: Vec<String>,
        }
        let key = decode("azE=");
        let files = [
            ("flagsets/s.yaml", UNKNOWN_SET.replace("KEY", &key)),
            ("flags.yaml", UNKNOWN_F1.to_owned()),
            ("a/flags2.yaml", UNKNOWN_F2.to_owned()),
        ];
        let mut rig = start(&handle, &files, "").await;
        let first = [f1_paths(), vec!["f-aace06e0943f-fee1e5a4/g.zzz".to_owned()]].concat();
        let lines = unknown_lines(&rig.sink);
        assert_eq!(lines.len(), 1, "the first read: {lines:?}");
        for piece in warned(6, &first) {
            assert!(lines[0].contains(&piece), "the first read: {piece}");
        }
        let many_file = format!(
            "g:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n{}",
            (0..14).fold(String::new(), |text, n| format!("{text}  x{n:02}: 1\n"))
        );
        let capped = [
            f1_paths(),
            (0..5)
                .map(|n| format!("f-aace06e0943f-efcb0e4a/g.x{n:02}"))
                .collect(),
        ]
        .concat();
        let moved = [f1_paths(), vec!["f-aace06e0943f-f9995f34/g.yyy".to_owned()]].concat();
        // each step: what is written, and the pieces of the one line it tells (none: nothing is told)
        let steps = [
            Case {
                name: "the same content again",
                input: vec![("flags.yaml", UNKNOWN_F1.to_owned())],
                want: vec![],
            },
            Case {
                name: "a path changes and the count stays",
                input: vec![("a/flags2.yaml", UNKNOWN_F2.replace("zzz", "yyy"))],
                want: warned(6, &moved),
            },
            Case {
                name: "the flag files are clean",
                input: vec![
                    ("flags.yaml", UNKNOWN_CLEAN.to_owned()),
                    ("a/flags2.yaml", UNKNOWN_F2.replace("  zzz: 1\n", "")),
                ],
                want: vec![CLEARED.to_owned()],
            },
            Case {
                name: "nineteen keys, ten paths",
                input: vec![
                    ("a/flags2.yaml", many_file),
                    ("flags.yaml", UNKNOWN_F1.to_owned()),
                ],
                want: warned(19, &capped),
            },
        ];
        let mut seen = 1;
        for Case { name, input, want } in steps {
            for (path, text) in input {
                write(&rig.dir, path, &text);
            }
            rig.loader.pass().await;
            let lines = unknown_lines(&rig.sink);
            let now = lines.get(seen..).unwrap_or_default();
            assert_eq!(
                now.len(),
                usize::from(!want.is_empty()),
                "{name}: {lines:?}"
            );
            for piece in &want {
                assert!(
                    now[0].contains(piece.as_str()),
                    "{name}: {piece} in {}",
                    now[0]
                );
            }
            seen = lines.len();
        }
        assert!(
            !rig.sink.text().contains("bogusRule: 2"),
            "no value is logged"
        );
        rig.stop().await;
    });
}

/// Two flag set sources tell one report for both, as the Go relay with these files: the counts summed, ten paths over
/// all of them in the order of the object names, cleared only when no source has any, and nothing of a flag set file
/// whose name an earlier source holds.
#[test]
fn unknown_keys_of_two_sources_are_told_together() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            input: Vec<(&'static str, String)>,
            want: Vec<String>,
        }
        let flag = |key: &str, unknown: usize| {
            (0..unknown).fold(
                format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
                |text, n| format!("{text}  x{n:02}: 1\n"),
            )
        };
        let set = |name: &str, file: &str| format!("name: {name}\nflags:\n  - key: {file}\n");
        let logged = |object: &str, key: &str, count: usize| -> Vec<String> {
            (0..count)
                .map(|n| format!("{object}/{key}.x{n:02}"))
                .collect()
        };
        let dir = TempDir::new();
        write(&dir, "one/s.yaml", &set("s", "flags1.yaml"));
        write(&dir, "two/t.yaml", &set("t", "flags2.yaml"));
        write(&dir, "flags1.yaml", &flag("f", 7));
        write(&dir, "flags2.yaml", &flag("g", 8));
        let yaml = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: one/}}\n    - {{connection: control, prefix: two/}}\n",
            dir.path().display()
        );
        let parts = parts(&handle, &yaml).await;
        let sink = Capture::default();
        let log = Logger::new(Format::Text, Level::Info, Arc::new(sink.clone()));
        let loader = Loader::new(
            &handle,
            parts.loader,
            parts.sources,
            Arc::new(Registry::new().with_logger(log)),
            Arc::new(Status::new()),
        );
        let (gather, mut places) = loader.into_lanes();

        let both = [
            logged("f-329b7e76a061-9ff7195a", "g", 8),
            logged("f-59bb97620fa8-a0417734", "f", 2),
        ]
        .concat();
        let steps = [
            Case {
                name: "both sources have unknown keys",
                input: vec![],
                want: warned(15, &both),
            },
            Case {
                name: "one source is fixed",
                input: vec![("flags1.yaml", flag("f", 0))],
                want: warned(8, &logged("f-329b7e76a061-9ff7195a", "g", 8)),
            },
            Case {
                name: "both are fixed",
                input: vec![("flags2.yaml", flag("g", 0))],
                want: vec![CLEARED.to_owned()],
            },
            Case {
                name: "the second takes the name of the first",
                input: vec![
                    ("two/t.yaml", set("s", "flags2.yaml")),
                    ("flags2.yaml", flag("g", 3)),
                ],
                want: vec![],
            },
        ];
        let mut seen = 0;
        for Case { name, input, want } in steps {
            for (path, text) in input {
                write(&dir, path, &text);
            }
            for lane in &mut places {
                lane.pass().await;
                let key = lane.lane_key().cloned().unwrap();
                gather.publish(&key, lane.take_out().unwrap());
            }
            let lines = unknown_lines(&sink);
            if want.is_empty() {
                assert_eq!(lines.len(), seen, "{name}: {lines:?}");
                continue;
            }
            seen += 1;
            assert_eq!(lines.len(), seen, "{name}: {lines:?}");
            for piece in want {
                assert!(
                    lines[seen - 1].contains(&piece),
                    "{name}: {piece}: {lines:?}"
                );
            }
        }
    });
}

#[test]
fn flag_sets_load_independently_and_the_first_wins() {
    run(|handle| async move {
        let files = [
            ("flagsets/a-tenant.yaml", tenant_set()),
            ("flagsets/b-broken.yaml", "not: [a set file".to_owned()),
            (
                "flagsets/c-missing-flags.yaml",
                format!(
                    "name: c\napiKeys: [{}]\nflags:\n  - key: nowhere.yaml\n",
                    decode("b3RoZXI=")
                ),
            ),
            // the same name and the same key as the first: it wins both
            (
                "flagsets/d-twin.yaml",
                format!(
                    "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags-b.yaml\n",
                    decode(TENANT)
                ),
            ),
            ("flags-a.yaml", FLAGS_A.to_owned()),
            (
                "flags-b.yaml",
                "twin:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n".to_owned(),
            ),
        ];
        let mut prepared = prepare(&handle, &files, "").await;
        let report = prepared.loader.pass().await;
        assert_eq!(
            report.sets, 1,
            "tenant; the broken file, the twin and c (its only flag file is missing, nothing to serve: \
             `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`) are not sets"
        );
        let snapshot = prepared.registry.load();
        assert_eq!(
            snapshot.resolve(&decode(TENANT)).map(|s| s.flags.len()),
            Some(9)
        );
        assert!(snapshot.resolve(&decode("b3RoZXI=")).is_none());
        assert_eq!(prepared.status.readiness(), Readiness::Ready("serving"));
    });
}

/// A source that cannot be reached.
struct Failing;

impl Source for Failing {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async { Err(SourceError::failed("unreachable")) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::failed("unreachable")) })
    }
}

#[test]
fn a_source_that_was_never_read_keeps_the_relay_unready() {
    run(|handle| async move {
        let down: Arc<dyn Source> = Arc::new(Failing);
        let sources = BTreeMap::from([("down".to_owned(), down)]);
        let cfg = LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: vec![SetSource {
                connection: "down".to_owned(),
                prefix: Some("flagsets/".to_owned()),
                key: None,
            }],
            default_set: None,
        };
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let mut loader = Loader::new(&handle, cfg, sources, registry, Arc::clone(&status));
        assert_eq!(status.readiness(), Readiness::NotReady("starting"));
        let report = loader.pass().await;
        assert_eq!(report.failures, 1);
        assert_eq!(
            status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
    });
}

#[test]
fn the_delay_has_interval_jitter_and_backoff() {
    let settings = PollSettings {
        interval: Duration::from_secs(60),
        jitter: 0.1,
        backoff_max: Duration::from_secs(300),
    };
    let rows = [
        ("middle", 0, 0.5, 60_000),
        ("low jitter", 0, 0.0, 54_000),
        ("high jitter", 0, 1.0, 66_000),
        ("first failure, full", 1, 1.0, 120_000),
        ("first failure, floor", 1, 0.0, 60_000),
        ("second failure", 2, 1.0, 240_000),
        ("capped", 3, 1.0, 300_000),
        ("capped, floor", 9, 0.0, 150_000),
    ];
    for (name, failures, unit, millis) in rows {
        let got = settings.delay(failures, unit).as_millis();
        assert_eq!(got, millis, "{name}");
    }
    let defaults = PollSettings::from_bootstrap(None);
    assert_eq!(
        (defaults.interval, defaults.jitter),
        (Duration::from_secs(60), 0.1)
    );
}

/// A waiter that the test drives: each tick releases one wait.
struct Ticks(sr_rt::Mutex<mpsc::Receiver<()>>);

impl Waiter for Ticks {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.0.lock().await.recv().await;
        })
    }
}

#[test]
fn the_poll_loop_applies_changes_one_tick_at_a_time() {
    run(|handle| async move {
        let prepared = prepare(&handle, &standard_files(), "").await;
        let (registry, status, dir) = (
            Arc::clone(&prepared.registry),
            Arc::clone(&prepared.status),
            prepared.dir,
        );
        let flags = || {
            registry
                .load()
                .resolve(&decode(TENANT))
                .map(|set| set.flags.len())
        };
        let (tick, ticks) = mpsc::channel(1);
        let (stop, stopped) = watch::channel(false);
        let mut passes = status.subscribe();
        let waiter: Arc<dyn Waiter> = Arc::new(Ticks(sr_rt::Mutex::new(ticks)));
        let polling = Polling {
            loader: prepared.loader,
            settings: PollSettings::default(),
            waiter,
            spread: Spread::new(7),
            stop: stopped,
            timer: Arc::new(ManualTimer::new()),
        };
        let task = handle.spawn(run_refreshable(polling, None));
        passes.wait_for(|n| *n >= 1).await.unwrap();
        assert_eq!(flags(), Some(9));
        write(&dir, "flags-a.yaml", ONLY);
        // nothing changes until the tick
        assert_eq!(flags(), Some(9));
        tick.send(()).await.unwrap();
        passes.wait_for(|n| *n >= 2).await.unwrap();
        assert_eq!(flags(), Some(1));
        stop.send(true).unwrap();
        task.await.unwrap();
    });
}

#[test]
fn queries_are_parsed_at_load_and_not_by_requests_or_unchanged_passes() {
    run(|handle| async move {
        let mut rig = start(&handle, &standard_files(), "").await;
        let loaded = rig.loader.stats().queries_parsed;
        assert!(
            loaded > 0,
            "the flag file has rules, they were parsed at load"
        );
        let headers = format!(
            "X-API-Key: {}\r\nContent-Type: application/json\r\n",
            decode(TENANT)
        );
        for _ in 0..50 {
            let answer = rig.send(
                "POST",
                "/ofrep/v1/evaluate/flags",
                &headers,
                r#"{"context":{"targetingKey":"someone"}}"#,
            );
            assert_eq!(answer.status, 200);
        }
        assert_eq!(
            rig.loader.stats().queries_parsed,
            loaded,
            "requests parse nothing"
        );
        rig.loader.pass().await;
        assert_eq!(
            rig.loader.stats().queries_parsed,
            loaded,
            "an unchanged pass parses nothing"
        );
        write(
            &rig.dir,
            "flags-a.yaml",
            "only:\n  variations: {a: 1, b: 2}\n  defaultRule: {name: d, variation: a}\n  targeting:\n    - {name: r, query: 'k eq 1', variation: b}\n",
        );
        rig.loader.pass().await;
        assert_eq!(
            rig.loader.stats().queries_parsed,
            loaded + 1,
            "a changed file parses its own queries"
        );
        rig.stop().await;
    });
}

/// `pass.go`: a prefix listing skips a key that ends in `/` and a key whose name starts with a dot, for flag set files
/// and for flag files; a key that is named is read (`contains`).
#[test]
fn a_hidden_key_of_a_prefix_listing_is_not_read() {
    run(|handle| async move {
        struct Case {
            name: &'static str,
            files: [(&'static str, String); 2],
            want_tenant: usize,
        }
        let under_prefix = || tenant_set().replace("key: flags-a.yaml", "prefix: fl/");
        let cases = [
            Case {
                name: "a dot set file under the set prefix",
                files: [
                    ("flagsets/.tenant.yaml", tenant_set()),
                    ("flags-a.yaml", FLAGS_A.to_owned()),
                ],
                want_tenant: 0,
            },
            Case {
                name: "a dot flag file under a flag prefix",
                files: [
                    ("flagsets/tenant.yaml", under_prefix()),
                    ("fl/.hidden.yaml", FLAGS_A.to_owned()),
                ],
                want_tenant: 0,
            },
            Case {
                name: "a visible flag file under a flag prefix",
                files: [
                    ("flagsets/tenant.yaml", under_prefix()),
                    ("fl/shown.yaml", FLAGS_A.to_owned()),
                ],
                want_tenant: 9,
            },
        ];
        for case in cases {
            let rig = start(&handle, &case.files, "").await;
            assert_eq!(
                flags_of(&rig, TENANT).len(),
                case.want_tenant,
                "{}",
                case.name
            );
            rig.stop().await;
        }
    });
}

/// `pass_test.go`: "a flag set file over its limit" (1 MiB, the set is not served) and "a flag file over its limit"
/// (16 MiB, a 10 MiB file is served).
#[test]
fn set_files_and_flag_files_have_their_own_limits() {
    run(|handle| async move {
        const MIB: usize = 1 << 20;
        let cases = [
            ("a flag set file over its limit", 2 * MIB, 0, 0),
            ("a flag set file under its limit", MIB / 2, 0, 9),
            ("a flag file of 10 MiB is under its limit", 0, 10 * MIB, 9),
            ("a flag file over its limit", 0, 17 * MIB, 0),
        ];
        for (name, set_padding, flag_padding, want_flags) in cases {
            let set = format!("{}# {}\n", tenant_set(), "x".repeat(set_padding));
            let flags = format!("{FLAGS_A}# {}\n", "x".repeat(flag_padding));
            let files = [("flagsets/tenant.yaml", set), ("flags-a.yaml", flags)];
            let rig = start(&handle, &files, "").await;
            assert_eq!(flags_of(&rig, TENANT).len(), want_flags, "{name}");
            rig.stop().await;
        }
    });
}

/// `consumer_test.go` "a bad flag set name is invalid", and `flagspec.validateAPIKeys`: an invalid or reserved name and
/// an empty or repeated API key make the flag set file a problem of that file.
#[test]
fn invalid_names_and_api_keys_refuse_the_flag_set_file() {
    run(|handle| async move {
        let flags = "flags:\n  - key: flags-a.yaml\n";
        let key = decode("azE=");
        let cases = [
            (
                "a bad flag set name is invalid",
                "flagsets/tenant.yaml",
                format!("name: Bad_Name!\napiKeys: [{key}]\n"),
                0,
            ),
            (
                "the name default is reserved",
                "flagsets/tenant.yaml",
                format!("name: default\napiKeys: [{key}]\n"),
                0,
            ),
            (
                "a bad file stem without a name",
                "flagsets/Tenant_X.yaml",
                format!("apiKeys: [{key}]\n"),
                0,
            ),
            (
                "a duplicate API key",
                "flagsets/tenant.yaml",
                format!("apiKeys: [{key}, {key}]\n"),
                0,
            ),
            (
                "an empty API key",
                "flagsets/tenant.yaml",
                format!("apiKeys: [\"\", {key}]\n"),
                0,
            ),
            (
                "a valid file",
                "flagsets/tenant.yaml",
                format!("apiKeys: [{key}]\n"),
                9,
            ),
        ];
        for (name, file, head, want_flags) in cases {
            let files = [
                (file, format!("{head}{flags}")),
                ("flags-a.yaml", FLAGS_A.to_owned()),
            ];
            let rig = start(&handle, &files, "").await;
            let served = rig
                .registry
                .load()
                .resolve(&key)
                .map_or(0, |s| s.flags.len());
            assert_eq!(served, want_flags, "{name}");
            rig.stop().await;
        }
    });
}
