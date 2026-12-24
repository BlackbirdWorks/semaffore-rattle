//! What the probes and `/info` read: the readiness, the counts of reloads and saves, the admin keys that collide and
//! the public flag set made of several keyless ones.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod seg_support;
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use seg_support::MemoryStore;
use sr_config::{ApiKey, Flags};
use sr_core::ratelimit::{Limit, Monotonic};
use sr_core::report::{LoadReport, RequestLimit, Tally};
use sr_core::segments::{Store, Stores};
use sr_core::state::{
    CacheState, FlagSetState, IgnoredReloads, Readiness, Registry, RejectedReloads, Snapshot,
    Status,
};
use sr_eval::Queries;
use sr_time::Timestamp;
use support::logger;

fn published(status: &Status, generation: u64) {
    status.publish_report(LoadReport {
        tally: Tally {
            generation,
            ..Tally::default()
        },
        ..LoadReport::default()
    });
}

#[test]
fn a_reload_is_counted_with_the_generation_it_ended_at() {
    let status = Status::new();
    let at = |second| Timestamp::from_second(second).unwrap();
    assert_eq!(status.ignored_reloads(), IgnoredReloads::default());
    assert_eq!(status.rejected_reloads(), RejectedReloads::default());

    published(&status, 3);
    status.count_ignored_reload(at(10));
    status.count_ignored_reload(at(11));
    published(&status, 4);
    status.count_rejected_reload(at(12));

    let ignored = IgnoredReloads {
        count: 2,
        last: Some(at(11)),
        generation: 3,
    };
    assert_eq!(status.ignored_reloads(), ignored);
    let rejected = RejectedReloads {
        count: 1,
        last: Some(at(12)),
        generation: 4,
        ignored_before: 2,
    };
    assert_eq!(status.rejected_reloads(), rejected);
}

#[test]
fn the_cache_directory_tells_its_last_save() {
    let status = Status::new();
    let state = |enabled, saves, save_errors, last_failed| CacheState {
        enabled,
        saves,
        save_errors,
        last_failed,
    };
    assert_eq!(status.cache_state(), state(false, 0, 0, false));
    status.cache_in_use();
    status.saved(false);
    assert_eq!(status.cache_state(), state(true, 0, 1, true));
    status.saved(true);
    assert_eq!(status.cache_state(), state(true, 1, 1, false));
}

#[test]
fn the_request_limits_are_set_once_and_the_restart_settings_are_replaced() {
    let status = Status::new();
    assert!(status.request_limits().is_empty());
    let limit = |connection: &str| RequestLimit {
        connection: connection.to_owned(),
        max_per_second: 5,
        limit: Arc::new(Limit::new(5, Arc::new(Monotonic::start()))),
    };
    status.set_request_limits(vec![limit("first")]);
    status.set_request_limits(vec![limit("second")]);
    let named: Vec<&str> = status
        .request_limits()
        .iter()
        .map(|limit| limit.connection.as_str())
        .collect();
    assert_eq!(named, ["first"]);

    status.set_pending_restart(vec!["server.port"]);
    status.set_pending_restart(vec!["server.host"]);
    assert_eq!(*status.pending_restart(), ["server.host"]);
}

#[test]
fn the_readiness_names_what_holds_it_back() {
    struct Case {
        name: &'static str,
        /// `(unread, degraded, empty)` of the last pass, none before the first one.
        pass: Option<(bool, bool, bool)>,
        waiting: bool,
        stopping: bool,
        want: Readiness,
    }
    let case = |name, pass, waiting, stopping, want| Case {
        name,
        pass,
        waiting,
        stopping,
        want,
    };
    let starting = Readiness::NotReady("starting");
    let cases = [
        case("no pass", None, true, false, starting),
        case(
            "a source unread comes before the wait",
            Some((true, true, true)),
            true,
            false,
            Readiness::NotReady("flag-source-unread"),
        ),
        case(
            "waiting for a connection",
            Some((false, false, false)),
            true,
            false,
            Readiness::NotReady("waiting-for-connections"),
        ),
        case(
            "nothing served",
            Some((false, false, true)),
            false,
            false,
            Readiness::Ready("empty"),
        ),
        case(
            "a source failed later",
            Some((false, true, false)),
            false,
            false,
            Readiness::Ready("degraded"),
        ),
        case(
            "serving",
            Some((false, false, false)),
            false,
            false,
            Readiness::Ready("serving"),
        ),
        case(
            "shutting down",
            Some((false, false, false)),
            false,
            true,
            Readiness::NotReady("shutting-down"),
        ),
    ];
    for case in cases {
        let status = Status::new();
        if let Some((unread, degraded, empty)) = case.pass {
            status.pass_done(unread, degraded, empty);
        }
        status.waiting_for_connections(case.waiting);
        if case.stopping {
            status.shutting_down();
        }
        assert_eq!(status.readiness(), case.want, "{}", case.name);
    }
}

fn set(name: &str, keys: &[&str], yaml: &str, version: &str) -> FlagSetState {
    let flags: BTreeMap<_, _> = Flags::from_yaml(yaml).unwrap().0.into_iter().collect();
    let queries = Queries::for_flags(flags.values());
    FlagSetState::new(
        name.to_owned(),
        keys.iter()
            .map(|&key| ApiKey::from(key.to_owned()))
            .collect(),
        (flags, queries),
        version.to_owned(),
        Arc::default(),
    )
}

const ONE: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const TWO: &str = "f:\n  variations: {b: 2}\n  defaultRule: {variation: b}\ng:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";

#[test]
fn the_public_flag_set_takes_the_first_definition_of_a_key() {
    let snapshot = Snapshot::new(vec![
        set("first", &[], ONE, "v1"),
        set("second", &[], TWO, "v2"),
    ]);
    let public = snapshot.public().unwrap();
    let keys: Vec<&str> = public.flags.keys().map(String::as_str).collect();
    assert_eq!(keys, ["f", "g"]);
    assert_eq!(public.version, "v1v2");
    let first = snapshot.sets().next().unwrap();
    assert_eq!(public.flags.get("f"), first.flags.get("f"));
}

#[test]
fn an_admin_key_wins_over_a_flag_set_key_and_is_told_once() {
    let status = Arc::new(Status::new());
    let (log, capture) = logger();
    let admin = |key: &str| vec![ApiKey::from(key.to_owned())];
    let registry = Registry::guarded(Vec::new(), Arc::clone(&status)).with_logger(log);
    registry.store(Snapshot::new(vec![set("a", &["set-a"], ONE, "1")]));
    assert!(registry.load().resolve("set-a").is_some());
    let told = || {
        capture
            .text()
            .lines()
            .filter(|line| line.contains("an admin key is disabled"))
            .count()
    };
    for round in ["first", "the same again"] {
        registry.set_admin_keys(admin("set-a"));
        // a reload publishes again with the same collision
        registry.store(Snapshot::new(vec![set("a", &["set-a"], ONE, round)]));
        assert!(registry.load().resolve("set-a").is_none(), "{round}");
        assert_eq!(status.collisions().disabled_admin_keys, 1, "{round}");
        assert_eq!(status.collisions().lost_keys.get("a"), Some(&1), "{round}");
        assert_eq!(told(), 1, "{round}");
    }
    registry.set_admin_keys(Vec::new());
    assert!(registry.load().resolve("set-a").is_some());
    assert_eq!(status.collisions().disabled_admin_keys, 0);
}

#[test]
fn the_segment_stores_that_info_asks_are_set_once() {
    let status = Status::new();
    assert!(status.segment_stores().is_none());
    status.set_adapters(Stores::default(), None);
    let named = Stores(BTreeMap::from([(
        "later".to_owned(),
        Arc::new(MemoryStore::new()) as Arc<dyn Store>,
    )]));
    status.set_adapters(named, None);
    let held: Vec<&String> = status.segment_stores().unwrap().0.keys().collect();
    assert!(held.is_empty(), "{held:?}");
    assert!(status.exporter().is_none());
}
