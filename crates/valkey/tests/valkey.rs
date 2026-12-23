//! Rows against a real Valkey, run when `SR_VALKEY_ADDR` names one (`host:port` of a server the rows may write to).
//! semaffore starts a container of its own; the rest of its rows comes with the port of the harness.
#![allow(clippy::unwrap_used, clippy::panic)]

mod store_support;
mod support;

use std::sync::Arc;
use std::time::Duration;

use sr_core::segments::{Command, Reply, Store};
use sr_rt::{ThreadTimer, Timer};
use sr_valkey::GlideOptions;
use store_support::store_with;

const ADDRESS: &str = "SR_VALKEY_ADDR";

#[test]
fn a_declared_store_looks_up_both_layouts_on_a_real_server() {
    let Some(port) = std::env::var(ADDRESS)
        .ok()
        .and_then(|address| address.strip_prefix("127.0.0.1:")?.parse::<u16>().ok())
    else {
        eprintln!("skipped: set {ADDRESS}=127.0.0.1:<port> to run against a real Valkey");
        return;
    };
    support::run(|handle| async move {
        let timer: Arc<dyn Timer> = Arc::new(ThreadTimer::new().unwrap());
        for atomic in [", atomic: true", ", atomic: false"] {
            let extra = format!("{atomic}, lookupTimeout: 5s, timeouts: {{connect: 5s, io: 5s}}");
            let options = GlideOptions::default();
            let store = store_with(&handle, &timer, &[port], &extra, &options).await;
            assert!(store.wait_up(Duration::from_secs(30)).await, "{atomic}");
            let prefix = format!("sr-smoke:{}", std::process::id());
            let (set, member) = (format!("{prefix}:set"), format!("{prefix}:keys:alice"));
            let write = [
                vec!["SADD".to_owned(), set.clone(), "alice".to_owned()],
                vec!["SET".to_owned(), member.clone(), "1".to_owned()],
            ];
            assert_eq!(store.transaction(&write).await.unwrap(), vec![None, None]);
            let commands = [
                Command::Members {
                    key: set.clone(),
                    ids: vec!["alice".to_owned(), "nobody".to_owned()],
                },
                Command::Exists { key: set.clone() },
                Command::Exists {
                    key: member.clone(),
                },
                Command::Exists {
                    key: format!("{prefix}:keys:nobody"),
                },
            ];
            let got = store.round_trip(&commands).await.unwrap();
            let want = [
                Ok(Reply::Flags(vec![true, false])),
                Ok(Reply::Exists(true)),
                Ok(Reply::Exists(true)),
                Ok(Reply::Exists(false)),
            ];
            assert_eq!(got, want, "{atomic}");
            let members = store.members(&set).await.unwrap().unwrap();
            assert_eq!(
                members.into_iter().collect::<Vec<_>>(),
                ["alice"],
                "{atomic}"
            );
            assert_eq!(store.size(&set).await, Ok(Some(1)), "{atomic}");
            assert!(store.version(&member).await.unwrap().is_some(), "{atomic}");
            let remove = [vec!["DEL".to_owned(), set, member]];
            // two keys of one command are of one slot on a cluster only; this server is one node
            assert_eq!(store.transaction(&remove).await.unwrap(), vec![None]);
            store.close().await;
        }
    });
}
