//! The ports of the core that the store serves.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use sr_core::poll::{Awaited, Check, Target};
use sr_core::segments::{
    Command, DialState, InitError, MetaRead, ProbePlan, Reply, SpanNames, Store, StoreError,
    WatchRead,
};
use sr_core::source::BoxFuture;
use sr_core::trace::Trace;
use sr_resp::Value;

use super::lookup::span_names;
use super::replies::{decode_meta, decode_version, token, META_FIELDS};
use super::send::{Batch, Mode, READ, READ_EACH};
use super::ValkeyStore;
use crate::connector::Phase;
use crate::errors::classify;

/// `COUNT` hint of each `SSCAN` page.
const SCAN_COUNT: &str = "1000";
/// Most pages of one scan: a store that keeps answering pages fails the scan.
const MAX_SCAN_PAGES: usize = 1 << 20;

/// The words of the `HMGET` of one metadata key.
fn meta_words(key: &str) -> Vec<String> {
    ["HMGET", key]
        .into_iter()
        .chain(META_FIELDS)
        .map(str::to_owned)
        .collect()
}

fn get_words(key: &str) -> Vec<String> {
    vec!["GET".to_owned(), key.to_owned()]
}

impl ValkeyStore {
    /// One send of a background read; a store that does not answer is noted.
    async fn read(&self, batch: &Batch, mode: Mode) -> Result<Vec<Value>, StoreError> {
        match self.reported(batch, self.io_timeout, mode).await {
            Ok(values) => {
                self.note(true);
                Ok(values)
            }
            Err(err) => {
                let err = classify(&err);
                if err == StoreError::Unavailable {
                    self.note(false);
                }
                Err(err)
            }
        }
    }

    /// The members of a set, read with `SSCAN` pages; `None` when the key does not exist.
    async fn scan_all(&self, key: &str) -> Result<Option<HashSet<String>>, StoreError> {
        // the core's port names the hasher of the default set
        let mut members = HashSet::with_hasher(sr_hashseed::state());
        let mut cursor = String::from("0");
        for _ in 0..MAX_SCAN_PAGES {
            let batch = Batch::of(&["SSCAN", key, &cursor, "COUNT", SCAN_COUNT]);
            let values = self.read(&batch, READ).await?;
            let Some(Value::Array(parts)) = values.into_iter().next() else {
                return Err(StoreError::Protocol);
            };
            let mut parts = parts.into_iter();
            let (Some(Value::Bulk(next)), Some(items)) = (parts.next(), parts.next()) else {
                return Err(StoreError::Protocol);
            };
            let next = String::from_utf8_lossy(&next).into_owned();
            let (Value::Array(items) | Value::Set(items)) = items else {
                return Err(StoreError::Protocol);
            };
            for item in items {
                if let Value::Bulk(bytes) = item {
                    members.insert(String::from_utf8_lossy(&bytes).into_owned());
                }
            }
            if next == "0" {
                // a set that exists is never empty in the store: nothing read means no such key
                return Ok((!members.is_empty()).then_some(members));
            }
            if next == cursor {
                return Err(StoreError::Protocol);
            }
            cursor = next;
        }
        Err(StoreError::Protocol)
    }
}

impl Awaited for ValkeyStore {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            // semaphore dials a connection that writes `startup` at once, before any flag set binds to it: the dial
            // ends the check and `Init` runs later, off the start
            if self.eager {
                self.dialed().await
            } else {
                self.probe().await
            }
        })
    }

    fn target(&self) -> Target {
        self.target.clone()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(Self::close(self))
    }
}

impl Store for ValkeyStore {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn dial_state(&self) -> DialState {
        match self.phases.now() {
            Phase::Dialing => DialState::Connecting,
            Phase::Down => DialState::Failed,
            Phase::Up => DialState::Connected,
        }
    }

    fn read_only(&self) -> bool {
        self.read_only_endpoint()
    }

    fn span_names(&self) -> Option<SpanNames> {
        Some(span_names(self.tx.enabled()))
    }

    fn reconnects(&self) -> u64 {
        self.revival.succeeded.load(Ordering::Acquire)
    }

    fn declare(&self, plan: &ProbePlan) {
        self.plan.store(Arc::new(Some(plan.clone())));
    }

    fn checks_after_start(&self) -> bool {
        true
    }

    fn init<'a>(&'a self, plan: &'a ProbePlan) -> BoxFuture<'a, Option<Result<(), InitError>>> {
        Box::pin(self.init_plan(plan))
    }

    fn take_meta_denial(&self) -> bool {
        self.meta_denied.swap(false, Ordering::Relaxed)
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move { self.traced_round_trip(commands, &Trace::off()).await })
    }

    fn round_trip_traced<'a>(
        &'a self,
        commands: &'a [Command],
        trace: &'a Trace,
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(self.traced_round_trip(commands, trace))
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(self.scan_all(key))
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            let values = self.read(&Batch::of(&["SCARD", key]), READ).await?;
            match values.into_iter().next() {
                Some(Value::Integer(n)) => usize::try_from(n)
                    .map(Some)
                    .map_err(|_| StoreError::Protocol),
                _ => Err(StoreError::Protocol),
            }
        })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            // one pipelined call (no transaction): one `HMGET` for each key, the error replies kept one by one
            let batch = Batch::plain(keys.iter().map(|key| meta_words(key)).collect());
            let values = self.read(&batch, READ_EACH).await?;
            if values.len() != keys.len() {
                return Err(StoreError::Protocol);
            }
            Ok(values.iter().map(decode_meta).collect())
        })
    }

    fn watch<'a>(
        &'a self,
        versions: &'a [String],
        meta: &'a [String],
    ) -> BoxFuture<'a, Result<WatchRead, StoreError>> {
        Box::pin(async move {
            let total = versions.len().saturating_add(meta.len());
            if total == 0 {
                return Ok(WatchRead {
                    versions: Vec::new(),
                    meta: Vec::new(),
                });
            }
            // one pipelined call (no transaction): a `GET` for each version key, then one `HMGET` for each metadata
            // key, the error replies kept one by one
            let gets = versions.iter().map(|key| get_words(key));
            let hashes = meta.iter().map(|key| meta_words(key));
            let batch = Batch::plain(gets.chain(hashes).collect());
            let values = self.read(&batch, READ_EACH).await?;
            if values.len() != total {
                return Err(StoreError::Protocol);
            }
            let (gets, hashes) = values.split_at(versions.len().min(values.len()));
            Ok(WatchRead {
                versions: gets.iter().map(decode_version).collect(),
                meta: hashes.iter().map(decode_meta).collect(),
            })
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            let values = self.read(&Batch::of(&["GET", key]), READ).await?;
            match values.into_iter().next() {
                Some(Value::Bulk(bytes)) => Ok(Some(token(&bytes))),
                Some(Value::Null) | None => Ok(None),
                Some(_) => Err(StoreError::Protocol),
            }
        })
    }
}
