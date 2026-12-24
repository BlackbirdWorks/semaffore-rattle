//! Which connection the reconnect after unanswered lookups gives up, and when. semaffore gives up none: its client
//! library does that by itself; here only a connection that stayed silent for a whole try is replaced.
#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod store_support;
mod support;

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use sr_core::segments::{DialState, Store, StoreError};
use sr_rt::{Handle, ManualTimer, Semaphore, Timer};
use sr_valkey::{GlideOptions, RetryWaiter, ValkeyStore};
use store_support::{members, store_with, Gate};
use support::{bulk, run, send, until, Act, Fake};

const LOOKUP: Duration = Duration::from_secs(1);

fn reply(words: &[String]) -> Act {
    match words[0].as_str() {
        "HELLO" => send("%1\r\n+proto\r\n:3\r\n"),
        "INFO" => send(&bulk("role:master\r\n")),
        "SMISMEMBER" => send("*1\r\n:1\r\n"),
        _ => send("+OK\r\n"),
    }
}

/// Holds the first of the two shared lookups back until the second has come, so that they are surely under way at once.
fn sharing(taken: &AtomicUsize, words: &[String]) -> Option<Act> {
    if words[0] != "SMISMEMBER" {
        return None;
    }
    match taken.fetch_add(1, Ordering::SeqCst) {
        0 => Some(Act::Mute),
        1 => Some(send("*1\r\n:1\r\n*1\r\n:1\r\n")),
        _ => None,
    }
}

/// Two lookups under way together: from then on a deadline fails only its caller, as in valkey-go.
async fn share(store: &ValkeyStore) {
    let commands = members("k");
    let (one, two) = sr_rt::join2(store.round_trip(&commands), store.round_trip(&commands)).await;
    one.unwrap();
    two.unwrap();
}

struct Row {
    clock: Arc<ManualTimer>,
    store: Arc<ValkeyStore>,
    revival: Arc<Gate>,
    /// The connections the server took and saw end up to the first lookup.
    accepted: usize,
    closed: usize,
}

async fn open(handle: &Handle, fake: &Fake, timeouts: &str) -> Row {
    let clock = Arc::new(ManualTimer::new());
    let timer: Arc<dyn Timer> = Arc::clone(&clock) as Arc<dyn Timer>;
    let revival = Gate::new();
    let options = GlideOptions {
        retry_waiter: Some(RetryWaiter(Arc::<Gate>::clone(&revival))),
        ..GlideOptions::default()
    };
    let extra = format!(", atomic: false, lookupTimeout: 1s, timeouts: {{{timeouts}}}");
    let ports = [fake.address.port()];
    let store = Arc::new(store_with(handle, &timer, &ports, &extra, &options).await);
    until("connected", || store.dial_state() == DialState::Connected).await;
    // the connections of the look for the primary are gone; one is left
    until("one connection", || {
        fake.log.closed() + 1 == fake.log.accepted()
    })
    .await;
    Row {
        clock,
        store,
        revival,
        accepted: fake.log.accepted(),
        closed: fake.log.closed(),
    }
}

impl Row {
    /// The connections taken and ended since the store connected.
    fn since(&self, fake: &Fake) -> (usize, usize) {
        (
            fake.log.accepted() - self.accepted,
            fake.log.closed() - self.closed,
        )
    }

    /// One lookup that the deadline of the call ends.
    async fn times_out(&self, handle: &Handle) {
        // follows valkey-go (owner decision 2026-12-23): only a connection that two calls have shared outlives a
        // deadline; `share` comes before this
        let before = self.clock.sleepers();
        let asked = Arc::clone(&self.store);
        let task = handle.spawn(async move { asked.round_trip(&members("k")).await });
        // the deadline of the call and the bound of its request
        until("the lookup waits", || self.clock.sleepers() >= before + 2).await;
        self.clock.advance(LOOKUP);
        assert_eq!(task.await.unwrap().unwrap_err(), StoreError::Timeout);
    }
}

/// Lookups that ran out of their own bound on a slow server start the reconnect, which must not take the connection
/// from the requests that are waiting on it.
#[test]
fn a_connection_that_answers_late_is_not_given_up() {
    run(|handle| async move {
        let held = Arc::new(Semaphore::new(0));
        let slow = Arc::clone(&held);
        let taken = AtomicUsize::new(0);
        let fake = Fake::start(&handle, move |_, words| {
            sharing(&taken, words).unwrap_or_else(|| match reply(words) {
                Act::Send(bytes) if words[0] == "SMISMEMBER" => Act::Wait(Arc::clone(&slow), bytes),
                other => other,
            })
        });
        let row = open(&handle, &fake, "connect: 120s, io: 60s").await;
        share(&row.store).await;
        row.times_out(&handle).await;
        row.times_out(&handle).await;
        held.add_permits(8);
        until("the reconnect ended or a connection was lost", || {
            row.store.reconnects() > 0 || row.since(&fake).1 > 0
        })
        .await;
        assert_eq!((row.store.reconnects(), row.since(&fake)), (1, (0, 0)));
        row.store.close().await;
        fake.stop().await;
    });
}

/// A connection that never answers is replaced once a try has waited out its bound, and not before: the request
/// timeout, or half the bound of the reconnect when that is shorter, so that a second try fits.
#[test]
fn a_silent_connection_is_given_up_when_the_try_has_waited_its_bound() {
    for (name, timeouts, bound) in [
        // follows valkey-go (owner decision 2026-12-23); was `io: 10s`, 10: the keepalive's `PING` waits `timeouts.io`
        // as well and is sent first, so the row takes the default request timeout, whose `PING` waits longer
        ("the request timeout", "connect: 120s", 1),
        ("half the reconnect bound", "connect: 10s, io: 60s", 5),
    ] {
        run(|handle| async move {
            // the first connection that is asked a lookup never answers one
            let muted = OnceLock::new();
            let shared = Arc::new(AtomicBool::new(false));
            let after_share = Arc::clone(&shared);
            let taken = AtomicUsize::new(0);
            let fake = Fake::start(&handle, move |number, words| {
                sharing(&taken, words).unwrap_or_else(|| match reply(words) {
                    Act::Send(_) if muted.get() == Some(&number) => Act::Mute,
                    Act::Send(_)
                        if after_share.load(Ordering::SeqCst)
                            && words[0] == "SMISMEMBER"
                            && *muted.get_or_init(|| number) == number =>
                    {
                        Act::Mute
                    }
                    other => other,
                })
            });
            let row = open(&handle, &fake, timeouts).await;
            share(&row.store).await;
            shared.store(true, Ordering::SeqCst);
            row.times_out(&handle).await;
            row.times_out(&handle).await;
            let sent = || {
                fake.log
                    .words()
                    .iter()
                    .filter(|c| c.starts_with("SMISMEMBER"))
                    .count()
            };
            until("the try was sent", || sent() == 5).await;
            row.clock
                .advance(Duration::from_secs(bound) - Duration::from_millis(1));
            assert_eq!(row.since(&fake).1, 0, "{name}: before the bound");
            row.clock.advance(Duration::from_millis(1));
            until("given up", || {
                row.since(&fake).1 == 1 && row.revival.waits() == 1
            })
            .await;
            // the wait before the next dial, in steps that together stay far under the bound of the reconnect
            let (yields, stepped) = (Cell::new(0_u32), Cell::new(0_u32));
            until("dialled again", || {
                yields.set(yields.get() + 1);
                if yields.get() % 500 == 0 && stepped.get() < 50 {
                    stepped.set(stepped.get() + 1);
                    row.clock.advance(Duration::from_millis(10));
                }
                row.since(&fake).0 == 1
            })
            .await;
            row.revival.tick();
            until("answered", || row.store.reconnects() == 1).await;
            assert_eq!(row.since(&fake), (1, 1), "{name}: after");
            row.store.close().await;
            fake.stop().await;
        });
    }
}
