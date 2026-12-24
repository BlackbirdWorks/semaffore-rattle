//! The segment store in memory.
// TODO(sr-testhelpers): move
#![allow(dead_code, clippy::unwrap_used, clippy::arithmetic_side_effects)]

use sr_core::segments::{
    Command, InitError, MetaRead, ProbePlan, Reply, SpanNames, Store, StoreError, WatchRead,
};
use sr_core::source::BoxFuture;
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Default)]
pub struct MemoryStore {
    sets: Mutex<HashMap<String, HashSet<String, RandomState>>>,
    keys: Mutex<HashSet<String, RandomState>>,
    versions: Mutex<HashMap<String, String>>,
    metas: Mutex<HashMap<String, MetaRead>>,
    meta_calls: AtomicU64,
    watched: Mutex<Vec<(Vec<String>, Vec<String>)>>,
    down: AtomicBool,
    wrong_type: AtomicBool,
    refused: Mutex<HashSet<String, RandomState>>,
    calls: AtomicU64,
    set_reads: AtomicU64,
    commands: Mutex<Vec<Command>>,
    inits: Mutex<VecDeque<Option<Result<(), InitError>>>>,
    init_plans: Mutex<Vec<ProbePlan>>,
    declared: Mutex<Vec<ProbePlan>>,
    has_check: AtomicBool,
    meta_denied: AtomicBool,
    hangs: AtomicBool,
}

impl MemoryStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn script_init(&self, answers: impl IntoIterator<Item = Option<Result<(), InitError>>>) {
        self.has_check.store(true, Ordering::SeqCst);
        lock(&self.inits).extend(answers);
    }

    pub fn deny_meta_check(&self) {
        self.meta_denied.store(true, Ordering::SeqCst);
    }

    #[must_use]
    pub fn init_plans(&self) -> Vec<ProbePlan> {
        lock(&self.init_plans).clone()
    }

    #[must_use]
    pub fn declared_plans(&self) -> Vec<ProbePlan> {
        lock(&self.declared).clone()
    }

    pub fn put_set(&self, key: &str, members: &[&str]) {
        lock(&self.sets).insert(
            key.to_owned(),
            members.iter().map(|m| (*m).to_owned()).collect(),
        );
    }

    pub fn put_key(&self, key: &str) {
        lock(&self.keys).insert(key.to_owned());
    }

    pub fn put_version(&self, key: &str, value: &str) {
        lock(&self.versions).insert(key.to_owned(), value.to_owned());
    }

    pub fn put_meta(&self, key: &str, read: MetaRead) {
        lock(&self.metas).insert(key.to_owned(), read);
    }

    pub fn remove_meta(&self, key: &str) {
        lock(&self.metas).remove(key);
    }

    #[must_use]
    pub fn meta_calls(&self) -> u64 {
        self.meta_calls.load(Ordering::SeqCst)
    }

    pub fn remove_version(&self, key: &str) {
        lock(&self.versions).remove(key);
    }

    #[must_use]
    pub fn watched(&self) -> Vec<(Vec<String>, Vec<String>)> {
        lock(&self.watched).clone()
    }

    pub fn hang(&self) {
        self.hangs.store(true, Ordering::SeqCst);
    }

    pub fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    pub fn set_wrong_type(&self, wrong: bool) {
        self.wrong_type.store(wrong, Ordering::SeqCst);
    }

    pub fn refuse_key(&self, key: &str) {
        lock(&self.refused).insert(key.to_owned());
    }

    #[must_use]
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn set_reads(&self) -> u64 {
        self.set_reads.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn commands(&self) -> Vec<Command> {
        lock(&self.commands).clone()
    }
}

impl Store for MemoryStore {
    fn declare(&self, plan: &ProbePlan) {
        lock(&self.declared).push(plan.clone());
    }

    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn span_names(&self) -> Option<SpanNames> {
        Some(SpanNames {
            system: "valkey",
            members: "SMISMEMBER",
            exists: "EXISTS",
            wrapper: Some(["MULTI", "EXEC"]),
        })
    }

    fn checks_after_start(&self) -> bool {
        self.has_check.load(Ordering::SeqCst)
    }

    fn take_meta_denial(&self) -> bool {
        self.meta_denied.swap(false, Ordering::SeqCst)
    }

    fn init<'a>(&'a self, plan: &'a ProbePlan) -> BoxFuture<'a, Option<Result<(), InitError>>> {
        lock(&self.init_plans).push(plan.clone());
        let answer = lock(&self.inits).pop_front().unwrap_or(Some(Ok(())));
        Box::pin(async move { answer })
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            lock(&self.commands).extend(commands.iter().cloned());
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            let sets = lock(&self.sets);
            let keys = lock(&self.keys);
            let refused = lock(&self.refused);
            Ok(commands
                .iter()
                .map(|command| match command {
                    Command::Members { key, .. } | Command::Exists { key }
                        if refused.contains(key) =>
                    {
                        Err(StoreError::Protocol)
                    }
                    Command::Members { key, ids } => Ok(Reply::Flags(
                        ids.iter()
                            .map(|id| sets.get(key).is_some_and(|set| set.contains(id)))
                            .collect(),
                    )),
                    Command::Exists { key } => {
                        Ok(Reply::Exists(sets.contains_key(key) || keys.contains(key)))
                    }
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String, RandomState>>, StoreError>> {
        Box::pin(async move {
            self.set_reads.fetch_add(1, Ordering::SeqCst);
            if self.hangs.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            if self.wrong_type.load(Ordering::SeqCst) {
                return Err(StoreError::WrongType);
            }
            Ok(lock(&self.sets).get(key).cloned())
        })
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            Ok(Some(lock(&self.sets).get(key).map_or(0, HashSet::len)))
        })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            self.meta_calls.fetch_add(1, Ordering::SeqCst);
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            let metas = lock(&self.metas);
            Ok(keys
                .iter()
                .map(|key| metas.get(key).cloned().unwrap_or(MetaRead::Absent))
                .collect())
        })
    }

    fn watch<'a>(
        &'a self,
        versions: &'a [String],
        meta: &'a [String],
    ) -> BoxFuture<'a, Result<WatchRead, StoreError>> {
        Box::pin(async move {
            lock(&self.watched).push((versions.to_vec(), meta.to_vec()));
            if !meta.is_empty() {
                self.meta_calls.fetch_add(1, Ordering::SeqCst);
            }
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            let tokens = lock(&self.versions);
            let metas = lock(&self.metas);
            Ok(WatchRead {
                versions: versions
                    .iter()
                    .map(|key| Ok(tokens.get(key).cloned()))
                    .collect(),
                meta: meta
                    .iter()
                    .map(|key| metas.get(key).cloned().unwrap_or(MetaRead::Absent))
                    .collect(),
            })
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move { Ok(lock(&self.versions).get(key).cloned()) })
    }
}
