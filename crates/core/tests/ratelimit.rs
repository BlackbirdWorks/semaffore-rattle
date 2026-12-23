//! The request limit of a connection (semaphore `objectstore/ratelimit`), on a clock of the test.
#![allow(clippy::unwrap_used)]

mod support;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sr_core::ratelimit::{Elapsed, Limit, Limited, Monotonic, REFUSED};
use sr_core::source::{BoxFuture, FolderPage, Object, ObjectInfo, Source, SourceError};
use sr_rt::ManualTimer;
use support::run;

#[derive(Clone, Default)]
struct TestClock(Arc<AtomicU64>);

impl Elapsed for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

/// A source that records what reaches it.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Seen {
    fn note(&self, what: String) {
        self.0.lock().unwrap().push(what);
    }
}

impl Source for Seen {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        self.note(format!("list {prefix}"));
        Box::pin(async { Ok(Vec::new()) })
    }

    fn lists_folders(&self) -> bool {
        true
    }

    fn list_folder<'a>(
        &'a self,
        folder: &'a str,
        _token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        self.note(format!("folder {folder}"));
        Box::pin(async { Ok(FolderPage::default()) })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.note(format!("read {key}"));
        Box::pin(async { Err(SourceError::NotFound) })
    }

    fn forget_listing(&self, place: &str) {
        self.note(format!("forget {place}"));
    }
}

#[test]
fn a_bucket_holds_one_second_of_requests_and_refills_with_time() {
    let clock = TestClock::default();
    let limit = Limit::new(2, Arc::new(clock.clone()));
    // (name, the time in ms, whether the request is let through)
    let rows = [
        ("first of the burst", 0, true),
        ("second of the burst", 0, true),
        ("the burst is used up", 0, false),
        ("not yet one more", 400, false),
        ("one more after half a second", 500, true),
        ("a clock that steps back adds nothing", 100, false),
        ("a long idle gives the burst and no more", 60_000, true),
        ("second of that burst", 60_000, true),
        ("third is over", 60_000, false),
    ];
    for (name, at, want) in rows {
        clock.0.store(at, Ordering::SeqCst);
        let got = limit.take();
        if want {
            assert_eq!(got, Ok(()), "{name}");
        } else {
            assert_eq!(got, Err(SourceError::Throttled), "{name}");
        }
    }
    assert_eq!(limit.refused(), 4);
    assert_eq!(limit.per_second(), 2);
    assert_eq!(format!("{limit:?}"), "Limit { per_second: 2.0, .. }");
    assert_eq!(REFUSED, "request rate limit reached");
}

#[test]
fn every_request_of_a_limited_source_takes_one_and_a_refused_one_is_not_made() {
    run(|_| async {
        let seen = Seen::default();
        let source = Limited::new(seen.clone(), 5, TestClock::default());
        assert!(source.list("a/").await.is_ok());
        assert_eq!(source.list_paged("b/").await, (Ok(Vec::new()), false));
        assert_eq!(source.list_bounded("c/", 3).await, (Ok(Vec::new()), false));
        assert_eq!(source.head("d").await, (Ok(Vec::new()), false));
        assert_eq!(
            source.list_folder("e/", None).await,
            Ok(FolderPage::default())
        );
        // the burst is used up: each way in says so and asks nothing
        assert_eq!(source.list("f/").await, Err(SourceError::Throttled));
        assert_eq!(
            source.list_paged("f/").await,
            (Err(SourceError::Throttled), false)
        );
        assert_eq!(
            source.list_bounded("f/", 3).await,
            (Err(SourceError::Throttled), false)
        );
        assert_eq!(source.head("f").await, (Err(SourceError::Throttled), false));
        assert_eq!(
            source.list_folder("f/", None).await,
            Err(SourceError::Throttled)
        );
        assert_eq!(source.read("f").await, Err(SourceError::Throttled));
        source.forget_listing("a/");
        assert!(source.lists_folders());
        assert_eq!(source.request_limit(), Some(5));
        assert_eq!(source.refused(), 6);
        assert_eq!(
            *seen.0.lock().unwrap(),
            [
                "list a/",
                "list b/",
                "list c/",
                "list d",
                "folder e/",
                "forget a/"
            ]
        );
    });
}

#[test]
fn a_read_within_the_limit_reaches_the_source() {
    run(|_| async {
        let seen = Seen::default();
        let limit = Arc::new(Limit::new(1, Arc::new(TestClock::default())));
        let source = Limited::behind(seen.clone(), Arc::clone(&limit));
        assert_eq!(source.read("k").await, Err(SourceError::NotFound));
        assert_eq!(*seen.0.lock().unwrap(), ["read k"]);
    });
}

/// A paged listing over the limit is refused without a request, and says that no page was answered.
#[test]
fn a_paged_listing_over_the_request_limit_is_refused_with_no_page() {
    run(|_| async {
        let seen = Seen::default();
        let source = Limited::new(seen.clone(), 1, TestClock::default());
        let (first, _) = source.list_paged("flagsets/").await;
        assert!(first.is_ok(), "within the limit: {first:?}");
        let (second, paged) = source.list_paged("flagsets/").await;
        assert!(
            matches!(second, Err(SourceError::Throttled)),
            "over the limit: {second:?}"
        );
        assert!(!paged, "over the limit: no page was answered");
        assert_eq!(seen.0.lock().unwrap().len(), 1, "over the limit");
        assert_eq!(source.refused(), 1, "over the limit");
    });
}

#[test]
fn the_real_clock_follows_the_timer_it_is_given() {
    let timer = Arc::new(ManualTimer::new());
    let clock = Monotonic::on(timer.clone());
    assert_eq!(clock.elapsed(), Duration::ZERO);
    timer.advance(Duration::from_secs(3));
    assert_eq!(clock.elapsed(), Duration::from_secs(3));
    let real = Monotonic::start();
    let first = real.elapsed();
    assert!(real.elapsed() >= first);
}
