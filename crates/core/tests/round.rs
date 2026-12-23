//! What a lane keeps between the passes of one round (semaphore `polling`: `partialList`, `carry`). The rows that
//! drive a whole round through the loader come with the loader.
#![allow(clippy::unwrap_used)]

use sr_core::round::{Long, Round};
use sr_core::source::{ObjectInfo, SourceError, Version};

fn info(key: &str, version: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new(version),
        size: None,
        modified: None,
    }
}

/// Go (`lane.note`): an object the store refuses is an answer about that object, so it does not end the round; a store
/// that failed does.
#[test]
fn only_a_failed_store_ends_the_round_and_a_refused_object_does_not() {
    struct Case {
        name: &'static str,
        error: SourceError,
        want: bool,
    }
    let cases = [
        Case {
            name: "the store refuses it",
            error: SourceError::Denied,
            want: false,
        },
        Case {
            name: "the store failed",
            error: SourceError::failed("down"),
            want: true,
        },
    ];
    for case in cases {
        let mut round = Round::default();
        round.note::<()>("c", "dir/", &Err(case.error));
        assert_eq!(round.hard(), case.want, "{}", case.name);
    }
}

#[test]
fn a_listing_is_kept_by_connection_and_place_and_covers_its_keys() {
    let mut round = Round::default();
    let found = [info("dir/a", "1"), info("dir/b", "1")];
    round.keep("c", "dir/", false, &found);
    round.keep("c", "dir/a", true, &found[..1]);
    assert_eq!(round.listing("c", "dir/", false), Some(found.to_vec()));
    assert_eq!(round.listing("c", "dir/", true), None);
    assert_eq!(round.listing("other", "dir/", false), None);
    assert_eq!(round.listing("c", "dir/a", true), Some(found[..1].to_vec()));
    assert_eq!(round.covering("c", "dir/b"), Some(found[1..].to_vec()));
    assert_eq!(round.covering("c", "dir/x"), Some(Vec::new()));
    assert_eq!(round.covering("c", "elsewhere"), None);

    round.read_at("c", "dir/a", &Version::new("2"));
    assert_eq!(
        round.listing("c", "dir/a", true),
        Some(vec![info("dir/a", "2")])
    );
    assert_eq!(
        round.listing("c", "dir/", false),
        Some(vec![info("dir/a", "2"), info("dir/b", "1")])
    );
}

#[test]
fn a_listing_over_its_bound_keeps_one_key_more_than_the_bound() {
    let mut round = Round::default();
    let found = [info("a", "1"), info("b", "1"), info("c", "1")];
    round.keep_over("c", "", 1, &found);
    assert_eq!(round.over("c", "", 1), Some(found[..2].to_vec()));
    assert_eq!(round.over("c", "", 2), None);
}

#[test]
fn an_answer_with_no_content_is_kept_and_a_failure_is_not() {
    let rows = [
        (SourceError::NotFound, Some(SourceError::NotFound)),
        (SourceError::Empty, Some(SourceError::Empty)),
        (SourceError::TooLarge, Some(SourceError::TooLarge)),
        (SourceError::Denied, Some(SourceError::Denied)),
        (SourceError::BadKey, None),
        (SourceError::RootUnavailable, None),
        (SourceError::Throttled, None),
        (SourceError::failed("x"), None),
    ];
    for (error, want) in rows {
        let mut round = Round::default();
        round.keep_answer("c", "k", &error);
        assert_eq!(round.answer("c", "k"), want, "{error}");
    }
}

#[test]
fn each_outcome_counts_as_answered_refused_or_hard() {
    // (outcome, refused, hard)
    let rows: [(Result<(), SourceError>, usize, bool); 8] = [
        (Ok(()), 0, false),
        (Err(SourceError::NotFound), 0, false),
        (Err(SourceError::Empty), 0, false),
        (Err(SourceError::TooLarge), 0, false),
        (Err(SourceError::Throttled), 1, false),
        (Err(SourceError::failed("x")), 0, true),
        (Err(SourceError::BadKey), 0, true),
        (Err(SourceError::RootUnavailable), 0, true),
    ];
    for (outcome, refused, hard) in rows {
        let mut round = Round::default();
        round.note("c", "k", &outcome);
        assert_eq!(
            (round.refused(), round.hard()),
            (refused, hard),
            "{outcome:?}"
        );
    }
}

/// One pass that paid something and had `keys` refused.
fn cut_pass(round: &mut Round, keys: &[&str]) -> Option<Long> {
    round.begin(None);
    round.note::<()>("c", "paid", &Ok(()));
    for key in keys {
        round.note::<()>("c", key, &Err(SourceError::Throttled));
    }
    round.end()
}

#[test]
fn a_long_round_is_told_once_after_its_third_cut_pass() {
    let mut round = Round::default();
    for pass in 1..=3 {
        assert_eq!(cut_pass(&mut round, &["a"]), None, "pass {pass}");
    }
    assert_eq!(
        cut_pass(&mut round, &["a", "b", "b"]),
        Some(Long {
            passes: 4,
            to_make: 2
        })
    );
    assert_eq!(cut_pass(&mut round, &["a"]), None, "told once");
    // a pass the limit does not cut ends the round
    assert_eq!(cut_pass(&mut round, &[]), None);
    for pass in 1..=3 {
        assert_eq!(cut_pass(&mut round, &["a"]), None, "new round, pass {pass}");
    }
    assert!(cut_pass(&mut round, &["a"]).is_some(), "told again");
}

#[test]
fn a_pass_that_paid_nothing_is_not_counted() {
    let mut round = Round::default();
    for _ in 0..10 {
        round.begin(None);
        round.note::<()>("c", "k", &Err(SourceError::Throttled));
        assert_eq!(round.end(), None);
    }
    // a page of a listing answered counts as paid
    for pass in 1..=4 {
        round.begin(None);
        round.paid_part();
        round.note::<()>("c", "k", &Err(SourceError::Throttled));
        assert_eq!(round.end().is_some(), pass == 4, "pass {pass}");
    }
}

#[test]
fn failures_last_a_pass_and_refusals_of_the_store_the_round() {
    let mut round = Round::default();
    round.begin(Some(1));
    round.fail("c", "a/", false, &SourceError::failed("x"));
    round.fail("c", "b/", false, &SourceError::Denied);
    round.fail("c", "t/", false, &SourceError::Throttled);
    round.refuse_folder("c", "f/");
    round.keep("c", "p/", false, &[]);
    assert!(round.listing_failed());
    assert!(round.folder_refused("c", "f/"));
    assert_eq!(
        round.failure("c", "a/", false),
        Some(SourceError::failed("x"))
    );

    round.begin(Some(1));
    assert_eq!(round.failure("c", "a/", false), None);
    assert_eq!(round.failure("c", "t/", false), None);
    assert_eq!(round.failure("c", "b/", false), Some(SourceError::Denied));
    assert!(round.folder_refused("c", "f/"));
    assert_eq!(round.listing("c", "p/", false), Some(Vec::new()));

    // a round kept for other places is not the round of these
    round.begin(Some(2));
    assert_eq!(round.failure("c", "b/", false), None);
    assert!(!round.folder_refused("c", "f/"));
    assert_eq!(round.listing("c", "p/", false), None);
    assert!(!round.listing_failed());

    round.fail("c", "t/", false, &SourceError::Throttled);
    assert!(
        !round.listing_failed(),
        "a refusal of the limit is no failure"
    );
}
