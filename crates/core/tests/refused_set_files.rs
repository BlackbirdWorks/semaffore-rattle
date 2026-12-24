//! Flag set files that are refused for what they name or how large they are, and what the log says of each.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use sr_core::state::{Registry, Status};
use support::{logger, run};

const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const GOOD: &str = "name: s\nflags:\n  - key: f.yaml\n";

/// The flag file and the flag set file `one/s.yaml`; the latter can be too large to be read.
struct Files {
    set: Mutex<String>,
    too_large: AtomicBool,
}

impl Files {
    fn files(&self) -> Vec<(&'static str, String)> {
        let set = self.set.lock().unwrap_or_else(PoisonError::into_inner);
        vec![("f.yaml", FLAG.to_owned()), ("one/s.yaml", set.clone())]
    }
}

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok(self
                .files()
                .into_iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| ObjectInfo {
                    key: key.to_owned(),
                    version: Version::new(format!(
                        "{text}{}",
                        self.too_large.load(Ordering::SeqCst)
                    )),
                    size: None,
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            if key == "one/s.yaml" && self.too_large.load(Ordering::SeqCst) {
                return Err(SourceError::TooLarge);
            }
            let (_, text) = self
                .files()
                .into_iter()
                .find(|(known, _)| *known == key)
                .ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(text.clone()),
                body: text.into_bytes(),
            })
        })
    }
}

fn listed(entry: &str, count: usize) -> String {
    let mut set = "name: s\nflags:\n".to_owned();
    for number in 0..count {
        let _ = writeln!(set, "  - {entry}: f{number}");
    }
    set
}

struct Case {
    name: &'static str,
    /// The flag set file of the second pass; the first one reads a good file when `served_before`.
    set: String,
    served_before: bool,
    too_large: bool,
    /// What a line of the log says.
    says: &'static str,
    served: usize,
}

#[test]
fn a_flag_set_file_that_is_refused_is_told_and_keeps_what_was_served() {
    let case = |name, set: &str, says| Case {
        name,
        set: set.to_owned(),
        served_before: false,
        too_large: false,
        says,
        served: 0,
    };
    let cases = vec![
        case(
            "a connection of a type the relay cannot use",
            "name: s\nflags:\n  - {connection: r, key: f.yaml}\n",
            r#"connection "r" has type "redis", which this relay cannot use"#,
        ),
        case(
            "a connection that gives no files",
            "name: s\nflags:\n  - {connection: q, key: f.yaml}\n",
            r#"connection "q" is not one that holds files"#,
        ),
        case(
            "too many entries",
            &listed("key", 1001),
            "the file lists more than 1000 flag files and segments files",
        ),
        case(
            "too many prefixes",
            &listed("prefix", 17),
            "the file has more than 16 prefix entries",
        ),
        case(
            "an entry with a key and a prefix",
            "name: s\nflags:\n  - {key: f.yaml, prefix: p/}\n",
            "flags: each entry sets exactly one of key and prefix",
        ),
        Case {
            name: "too large, never served",
            set: GOOD.to_owned(),
            served_before: false,
            too_large: true,
            says: "the object is over 1048576 bytes",
            served: 0,
        },
        Case {
            name: "too large, the last version stays",
            set: GOOD.to_owned(),
            served_before: true,
            too_large: true,
            says: "the object is over 1048576 bytes",
            served: 1,
        },
    ];
    run(|handle| async move {
        for case in cases {
            let files = Arc::new(Files {
                set: Mutex::new(GOOD.to_owned()),
                too_large: AtomicBool::new(false),
            });
            let (log, capture) = logger();
            let registry = Arc::new(Registry::new().with_logger(log));
            let source: Arc<dyn Source> = Arc::<Files>::clone(&files);
            let mut loader = Loader::new(
                &handle,
                LoaderConfig {
                    unusable: BTreeMap::from([("r".to_owned(), "redis".to_owned())]),
                    set_sources: vec![SetSource {
                        connection: "c".to_owned(),
                        prefix: Some("one/".to_owned()),
                        key: None,
                    }],
                    default_set: None,
                },
                BTreeMap::from([("c".to_owned(), source)]),
                Arc::clone(&registry),
                Arc::new(Status::new()),
            );
            if case.served_before {
                loader.pass().await;
                assert_eq!(registry.load().sets().count(), 1, "{}", case.name);
            }
            files
                .set
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone_from(&case.set);
            files.too_large.store(case.too_large, Ordering::SeqCst);
            loader.pass().await;
            loader.pass().await;
            let text = capture.text();
            assert!(text.contains(case.says), "{}: {text}", case.name);
            assert_eq!(registry.load().sets().count(), case.served, "{}", case.name);
        }
    });
}
