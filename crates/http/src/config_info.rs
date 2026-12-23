//! The `config` object of `GET /info`: semaphore `model.ConfigInfo`, its field names, order and omission rules.
//!
//! What semaphore has and this relay does not (rounds it rejects, restarts that are pending, problems of a flag set
//! other than an admin key collision) is said as semaphore says it with that feature off.

use std::collections::{BTreeMap, BTreeSet};

use sr_core::report::{LoadReport, SegmentCounts, ServedObject, SetReport};
use sr_core::segments::{Bindings, DialState, SegmentStates, SnapshotState, VersionSource};
use sr_core::state::{Collisions, IgnoredReloads, SegmentsHandle, Snapshot, Status};
use sr_json::{Number, Writer};
use sr_time::Timestamp;

/// semaphore `maxUnresolvedNames`.
const MAX_UNRESOLVED_NAMES: usize = 5;

/// A round of the reload as `/info` tells it.
#[derive(Clone, Copy)]
struct Round {
    at: Option<Timestamp>,
    outcome: &'static str,
    code: &'static str,
    generation: u64,
}

impl Round {
    fn write(self, out: &mut Writer) {
        out.begin_object();
        time(out, "at", self.at);
        text(out, "outcome", self.outcome);
        text(out, "code", self.code);
        count(out, "generation", self.generation);
        out.end_object();
    }
}

fn text(out: &mut Writer, key: &str, value: &str) {
    out.key(key);
    out.string(value);
}

fn count(out: &mut Writer, key: &str, value: u64) {
    out.key(key);
    out.number(Number::from(value));
}

fn size(out: &mut Writer, key: &str, value: usize) {
    count(out, key, u64::try_from(value).unwrap_or(u64::MAX));
}

fn flag(out: &mut Writer, key: &str, value: bool) {
    out.key(key);
    out.bool(value);
}

fn time(out: &mut Writer, key: &str, value: Option<Timestamp>) {
    if let Some(value) = value {
        text(out, key, &value.to_string());
    }
}

/// The array `key` of `items`, each written by `write`.
fn list<T>(
    out: &mut Writer,
    key: &str,
    items: impl IntoIterator<Item = T>,
    mut write: impl FnMut(&mut Writer, T),
) {
    out.key(key);
    out.begin_array();
    for item in items {
        write(out, item);
    }
    out.end_array();
}

fn strings(out: &mut Writer, key: &str, items: &[String]) {
    list(out, key, items, |out, item| out.string(item));
}

/// The object as of `now`.
pub(crate) fn write(out: &mut Writer, status: &Status, served: &Snapshot, now: Timestamp) {
    let mut segments = SegmentInfo::of(status, served);
    let report = status.report();
    let tally = &report.tally;
    let cache = status.cache_state();
    let collisions = status.collisions();
    let ignored = status.ignored_reloads();
    let rejected = status.rejected_reloads();
    // semaphore drops the last rejection when a later round applies
    let last_rejected = rejected
        .last
        .filter(|_| rejected.generation >= tally.generation)
        .map(|at| {
            let round = Round {
                at: Some(at),
                outcome: "rejected",
                code: "invalid-bootstrap",
                generation: tally.generation,
            };
            (round, rejected.ignored_before)
        });

    out.begin_object();
    out.key("flagSources");
    flag_sources(out, &report);
    let limits = status.request_limits();
    if !limits.is_empty() {
        list(out, "requestLimits", limits, |out, limit| {
            out.begin_object();
            text(out, "connection", &limit.connection);
            count(out, "maxPerSecond", u64::from(limit.max_per_second));
            count(out, "refused", limit.limit.refused());
            out.end_object();
        });
    }
    out.key("reloads");
    out.begin_object();
    count(out, "applied", tally.generation);
    // semaphore counts the round of the bootstrap file, which changes nothing
    count(out, "ignored", ignored.count.saturating_add(1));
    count(out, "rejected", rejected.count);
    out.end_object();
    out.key("staleness");
    out.begin_object();
    time(out, "lastConfirmed", tally.last_pass);
    time(out, "lastSuccessfulReload", tally.last_applied);
    out.key("ageSeconds");
    out.f64(age(tally.last_pass, now));
    out.end_object();
    out.key("lastReload");
    last_round(&report, ignored, last_rejected.as_ref()).write(out);
    out.key("lastApplied");
    applied_round(&report).write(out);
    if let Some((round, _)) = last_rejected {
        out.key("lastRejected");
        round.write(out);
    }
    list(out, "flagSets", &report.sets, |out, set| {
        flag_set(out, set, &collisions, segments.sets.remove(&set.name));
    });
    list(out, "objects", &report.place.objects, object_state);
    segments.write_stores(out);
    exporters(out, status);
    segments.write_bindings(out);
    if !report.unknown.is_empty() {
        list(out, "unknownFields", &report.unknown, |out, unknown| {
            out.begin_object();
            text(out, "kind", unknown.kind);
            if !unknown.fields.is_empty() {
                strings(out, "fields", &unknown.fields);
            }
            size(out, "count", unknown.count);
            out.end_object();
        });
    }
    withdrawn(out, &tally.withdrawn);
    list(
        out,
        "pendingRestart",
        status.pending_restart().iter(),
        |out, name| out.string(name),
    );
    out.key("public");
    out.begin_object();
    strings(out, "sets", &report.public_sets);
    size(out, "flags", report.public_flags);
    flag(out, "present", !report.public_sets.is_empty());
    out.end_object();
    out.key("state");
    out.begin_object();
    let last_save_error = if cache.last_failed { "save failed" } else { "" };
    text(out, "lastSaveError", last_save_error);
    count(out, "saves", cache.saves);
    count(out, "saveErrors", cache.save_errors);
    count(out, "keptFlags", 0);
    flag(out, "enabled", cache.enabled);
    out.end_object();
    size(out, "disabledAdminKeys", collisions.disabled_admin_keys);
    count(out, "generation", tally.generation);
    count(out, "snapshot", tally.generation);
    out.end_object();
}

/// The seconds since the last complete pass, never negative.
fn age(last_pass: Option<Timestamp>, now: Timestamp) -> f64 {
    last_pass
        .and_then(|at| now.duration_since(at))
        .map_or(0.0, |age| age.as_secs_f64())
}

fn applied_round(report: &LoadReport) -> Round {
    let applied = report.tally.generation > 0;
    Round {
        at: report.tally.last_applied,
        outcome: if applied { "applied" } else { "" },
        code: if applied { "applied" } else { "" },
        generation: report.tally.generation,
    }
}

/// The latest round: a rejected one, an ignored one, or the last that applied. `rejected` is the last rejection that no
/// applied round followed, with the number of ignored rounds that came before it.
// by order of events, not of stamps: the clock may move back
fn last_round(
    report: &LoadReport,
    ignored: IgnoredReloads,
    rejected: Option<&(Round, u64)>,
) -> Round {
    match (rejected, ignored.last) {
        (Some((rejection, before)), _) if *before == ignored.count => *rejection,
        (_, Some(at)) if ignored.generation >= report.tally.generation => Round {
            at: Some(at),
            outcome: "ignored",
            code: "unchanged",
            generation: report.tally.generation,
        },
        (_, Some(_) | None) => applied_round(report),
    }
}

fn flag_sources(out: &mut Writer, report: &LoadReport) {
    let tally = &report.tally;
    let first = report.place.incomplete.first();
    out.begin_object();
    time(out, "lastPass", tally.last_pass);
    time(out, "lastErrorAt", first.and(tally.last_failure));
    text(out, "contentChecksum", &report.content_checksum);
    if let Some(place) = first {
        let error = format!(
            "polling: pass failed: cannot list {}: {}",
            place.source, place.code
        );
        text(out, "lastError", &error);
    }
    list(out, "objects", &report.place.objects, |out, object| {
        out.begin_object();
        text(out, "name", &object.name);
        text(out, "kind", object.kind.word());
        text(out, "connection", &object.connection);
        text(out, "key", &object.key);
        text(out, "checksum", &object.checksum);
        count(out, "size", object.size);
        out.end_object();
    });
    list(out, "invalid", &report.place.invalid, |out, file| {
        out.begin_object();
        text(out, "file", &file.file);
        text(out, "reason", &file.reason);
        flag(out, "keptPrevious", file.kept_previous);
        out.end_object();
    });
    if !report.place.incomplete.is_empty() {
        list(
            out,
            "incompleteSources",
            &report.place.incomplete,
            |out, place| {
                out.begin_object();
                text(out, "source", &place.source);
                text(out, "reason", place.code);
                text(out, "detail", "the last pass of the place failed");
                out.end_object();
            },
        );
    }
    count(out, "generation", tally.generation);
    count(out, "passes", tally.passes);
    count(out, "failures", tally.failures);
    count(out, "passesSeen", tally.passes);
    size(out, "flagSets", report.sets.len());
    // semaphore counts the flags of the flag files: one that two flag sets name counts once
    let flags = report
        .place
        .objects
        .iter()
        .filter(|object| object.kind.word() == "flags")
        .fold(0_usize, |sum, object| {
            sum.saturating_add(object.flags.saturating_add(object.rejected))
        });
    size(out, "flags", flags);
    out.end_object();
}

fn object_state(out: &mut Writer, object: &ServedObject) {
    out.begin_object();
    text(out, "name", &object.name);
    text(out, "kind", object.kind.word());
    text(out, "state", "ok");
    text(out, "checksumHeld", &object.checksum);
    text(out, "checksumListed", &object.checksum);
    size(out, "flags", object.flags);
    count(
        out,
        "rejected",
        u64::from(u32::try_from(object.rejected).unwrap_or(u32::MAX)),
    );
    count(out, "kept", 0);
    out.end_object();
}

/// semaphore `deriveRouting`: a flag set that lost a key to the admin keys is degraded and counts the keys it keeps.
fn flag_set(
    out: &mut Writer,
    set: &SetReport,
    collisions: &Collisions,
    states: Option<SegmentStates>,
) {
    let lost = collisions.lost_keys.get(&set.name).copied();
    out.begin_object();
    text(out, "name", &set.name);
    let degraded = lost.is_some() || set.rejected > 0;
    text(out, "state", if degraded { "degraded" } else { "ready" });
    list(out, "problems", lost, |out, _| {
        out.begin_object();
        text(out, "code", "admin-key-collision");
        out.end_object();
    });
    size(out, "flags", set.flags);
    size(
        out,
        "apiKeys",
        set.api_keys.saturating_sub(lost.unwrap_or_default()),
    );
    count(
        out,
        "rejected",
        u64::from(u32::try_from(set.rejected).unwrap_or(u32::MAX)),
    );
    if let Some(counts) = &set.segments {
        out.key("segments");
        segment_counts(out, counts, states.unwrap_or_default());
    }
    out.end_object();
}

fn segment_counts(out: &mut Writer, counts: &SegmentCounts, states: SegmentStates) {
    out.begin_object();
    if counts.dynamic > 0 {
        out.key("dynamicStates");
        out.begin_object();
        if !states.snapshots.is_empty() {
            list(out, "snapshots", states.snapshots, snapshot_version);
        }
        size(out, "valid", counts.dynamic.saturating_sub(counts.rejected));
        size(out, "rejected", counts.rejected);
        size(out, "storeError", states.store_error);
        size(out, "healthy", states.healthy);
        out.end_object();
    }
    if !counts.unresolved.is_empty() {
        let shown = counts.unresolved.iter().take(MAX_UNRESOLVED_NAMES);
        list(out, "unresolvedNames", shown, |out, name| out.string(name));
    }
    size(out, "static", counts.fixed);
    size(out, "dynamic", counts.dynamic);
    if !counts.unresolved.is_empty() {
        size(out, "unresolved", counts.unresolved.len());
    }
    out.end_object();
}

fn snapshot_version(out: &mut Writer, state: SnapshotState) {
    out.begin_object();
    text(out, "name", &state.name);
    match state.source {
        VersionSource::Unversioned => {}
        VersionSource::Key => text(out, "versionSource", "key"),
        VersionSource::Sdk { meta, stale } => {
            if meta.version.is_some() {
                text(out, "versionSource", "sdk");
            }
            out.key("sdk");
            out.begin_object();
            if let Some(updated_at) = &meta.updated_at {
                text(out, "updatedAt", updated_at);
            }
            if let Some(members) = meta.members {
                out.key("members");
                out.number(Number::from(members));
            }
            out.key("version");
            out.number(Number::from(meta.version.unwrap_or_default()));
            flag(out, "pending", meta.pending);
            flag(out, "stale", stale);
            out.end_object();
        }
    }
    out.end_object();
}

/// semaphore `addSegmentInfo`: the live state of the dynamic segments of the served flag sets.
struct SegmentInfo {
    sets: BTreeMap<String, SegmentStates>,
    stores: Vec<(String, &'static str, &'static str)>,
    bindings: Bindings,
}

impl SegmentInfo {
    fn of(status: &Status, served: &Snapshot) -> Self {
        let mut sets = BTreeMap::new();
        let mut used = BTreeSet::new();
        let mut bindings = Bindings::default();
        for set in served.sets() {
            let Some(SegmentsHandle(segments)) = &set.segments else {
                continue;
            };
            used.extend(segments.connections());
            bindings.add(segments);
            sets.insert(set.name.clone(), segments.info());
        }
        let stores = status
            .segment_stores()
            .into_iter()
            .flat_map(|stores| &stores.0)
            .map(|(name, store)| {
                let state = if used.contains(name.as_str()) {
                    match store.dial_state() {
                        DialState::Connecting => "connecting",
                        DialState::Connected => "connected",
                        DialState::Failed => "error",
                    }
                } else {
                    "idle"
                };
                (name.clone(), store.kind(), state)
            })
            .collect();
        Self {
            sets,
            stores,
            bindings,
        }
    }

    fn write_stores(&self, out: &mut Writer) {
        if self.stores.is_empty() {
            return;
        }
        list(
            out,
            "segmentStores",
            &self.stores,
            |out, (name, kind, state)| {
                out.begin_object();
                text(out, "name", name);
                text(out, "kind", kind);
                text(out, "state", state);
                out.end_object();
            },
        );
    }

    fn write_bindings(&self, out: &mut Writer) {
        if self.bindings.live() == 0 {
            return;
        }
        out.key("segmentBindings");
        out.begin_object();
        let snapshots = self.bindings.snapshots();
        if !snapshots.is_empty() {
            list(out, "snapshots", snapshots, |out, (connection, held)| {
                out.begin_object();
                text(out, "connection", connection);
                size(out, "loaded", held.loaded);
                size(out, "stale", held.stale);
                size(out, "missing", held.missing);
                size(out, "neverLoaded", held.never_loaded);
                size(out, "members", held.members);
                out.end_object();
            });
        }
        size(out, "live", self.bindings.live());
        out.end_object();
    }
}

fn exporters(out: &mut Writer, status: &Status) {
    let Some(flusher) = status.exporter() else {
        return;
    };
    let state = flusher.state();
    list(out, "exporters", [state], |out, state| {
        out.begin_object();
        text(out, "name", &state.name);
        text(out, "kind", state.kind);
        text(out, "state", "running");
        text(out, "lastError", state.last_error);
        count(out, "queued", state.queued);
        out.key("usageLost");
        out.number(Number::from(state.usage_lost));
        flag(out, "readOnly", state.read_only);
        out.end_object();
    });
}

/// The flag sets that left, by the generation that removed them and then by name.
fn withdrawn(out: &mut Writer, withdrawn: &BTreeMap<String, u64>) {
    let mut ordered: Vec<(u64, &str)> = withdrawn
        .iter()
        .map(|(name, generation)| (*generation, name.as_str()))
        .collect();
    ordered.sort_unstable();
    list(out, "withdrawn", ordered, |out, (generation, name)| {
        out.begin_object();
        text(out, "name", name);
        count(out, "generation", generation);
        out.end_object();
    });
}
