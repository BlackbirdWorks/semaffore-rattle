//! What the S3 source makes of the answers of a scripted server: semaffore's `answers.rs`, `held.rs` and `checksum.rs`,
//! and the rules the AWS SDK applied for it.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use common::{answer, server, World, STATIC};
use sr_core::ratelimit::{Elapsed, Limit, Monotonic};
use sr_core::source::{ObjectInfo, Source, SourceError, Version, MAX_OBJECT_BYTES};

fn object(length: u64, declared: Option<u64>) -> Vec<u8> {
    let header = declared.map_or_else(String::new, |n| format!("Content-Length: {n}\r\n"));
    let mut answer =
        format!("HTTP/1.1 200 X\r\nETag: \"e\"\r\n{header}Connection: close\r\n\r\n").into_bytes();
    answer.resize(
        answer.len() + usize::try_from(length).expect("length"),
        b'x',
    );
    answer
}

#[test]
fn an_object_is_read_up_to_the_size_limit_and_no_further() {
    let over = MAX_OBJECT_BYTES + 1;
    for (name, scripted, want) in [
        (
            "the header names the limit",
            object(MAX_OBJECT_BYTES, Some(MAX_OBJECT_BYTES)),
            Ok(MAX_OBJECT_BYTES),
        ),
        (
            "the header names one byte more, and no body follows",
            object(0, Some(over)),
            Err(SourceError::TooLarge),
        ),
        (
            "no header, a body of the limit",
            object(MAX_OBJECT_BYTES, None),
            Ok(MAX_OBJECT_BYTES),
        ),
        (
            "no header, a body of one byte more",
            object(over, None),
            Err(SourceError::TooLarge),
        ),
        (
            "the body ends before its declared length",
            object(3, Some(10)),
            Err(SourceError::failed("body")),
        ),
        ("no ETag", answer(200, "", "{}"), Ok(2)),
    ] {
        let world = World::new();
        let (endpoint, _requests) = server(vec![scripted]);
        let source = world.source(&endpoint, STATIC);
        let got = world.rt.block_on(source.read("f.json"));
        let got = got.map(|o| u64::try_from(o.body.len()).expect("length"));
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn without_an_etag_a_listing_and_a_read_of_the_same_bytes_have_the_same_version() {
    let listing =
        "<ListBucketResult><Contents><Key>f.json</Key><Size>2</Size></Contents></ListBucketResult>";
    let world = World::new();
    let (endpoint, _requests) = server(vec![answer(200, "", listing), answer(200, "", "{}")]);
    let source = world.source(&endpoint, STATIC);
    let listed = world.rt.block_on(source.list("f.json")).expect("list");
    let read = world.rt.block_on(source.read("f.json")).expect("read");
    assert_eq!(
        (listed[0].version.as_str(), read.version.as_str()),
        ("/2", "/2")
    );
}

#[test]
fn a_folder_page_gives_its_objects_and_the_token_of_the_next_page() {
    for (name, asked, next, want) in [
        (
            "a first page with a next one",
            None,
            "<NextContinuationToken>2</NextContinuationToken>",
            Some("2"),
        ),
        ("the last page", Some("2"), "", None),
        (
            "a page that names its own token again",
            Some("2"),
            "<NextContinuationToken>2</NextContinuationToken>",
            None,
        ),
    ] {
        let body = format!(
            "<ListBucketResult><Contents><Key>p/a</Key><ETag>\"e\"</ETag><Size>7</Size>\
             <LastModified>2030-01-02T03:04:05.900Z</LastModified></Contents>{next}</ListBucketResult>"
        );
        let world = World::new();
        let (endpoint, _requests) = server(vec![answer(200, "", &body)]);
        let store = world.source(&endpoint, STATIC);
        assert!(store.lists_folders(), "{name}");
        let page = world
            .rt
            .block_on(store.list_folder("p/", asked))
            .expect(name);
        let entry = ObjectInfo {
            key: "p/a".to_owned(),
            version: Version::new("e"),
            size: Some(7),
            modified: Some(UNIX_EPOCH + Duration::from_secs(1_893_553_445)),
        };
        assert_eq!(
            (page.entries, page.next.as_deref()),
            (vec![entry], want),
            "{name}"
        );
    }
}

#[test]
fn keys_are_asked_escaped_and_decoded_only_when_the_store_says_so() {
    for (name, encoding, want) in [
        ("escaped", "<EncodingType>url</EncodingType>", "p/a b+\u{1}"),
        ("as they are", "", "p/a+b%2B%01"),
    ] {
        let body = format!(
            "<ListBucketResult>{encoding}<Contents><Key>p/a+b%2B%01</Key></Contents></ListBucketResult>"
        );
        let world = World::new();
        let (endpoint, requests) = server(vec![answer(200, "", &body)]);
        let store = world.source(&endpoint, STATIC);
        let found = world.rt.block_on(store.list("p/")).expect(name);
        assert_eq!(found[0].key, want, "{name}");
        let request = requests.recv().expect(name);
        let line = request.lines().next().expect(name);
        assert_eq!(
            line, "GET /b/?encoding-type=url&list-type=2&max-keys=1000&prefix=p%2F HTTP/1.1",
            "{name}"
        );
    }
}

#[test]
fn a_paged_listing_says_whether_a_page_was_answered() {
    const PAGE: &str = "<ListBucketResult><IsTruncated>true</IsTruncated>\
        <NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    for (name, first, want) in [
        ("refused at the first page", 403, false),
        ("refused at the second page", 200, true),
    ] {
        let world = World::new();
        let (endpoint, _requests) = server(vec![answer(first, "", PAGE), answer(403, "", "")]);
        let store = world.source(&endpoint, STATIC);
        let (found, paged) = world.rt.block_on(store.list_paged("p/"));
        assert_eq!(
            (found.map(|f| f.len()), paged),
            (Err(SourceError::Denied), want),
            "{name}"
        );
    }
}

#[test]
fn error_answers_are_mapped_as_semaffore_maps_them() {
    let code =
        |status, code: &str| answer(status, "", &format!("<Error><Code>{code}</Code></Error>"));
    let failed = |word: &str| Err(SourceError::failed(word));
    for (name, list, scripted, want) in [
        (
            "read, missing",
            false,
            code(404, "NoSuchKey"),
            Err(SourceError::NotFound),
        ),
        (
            "read, no bucket",
            false,
            code(404, "NoSuchBucket"),
            Err(SourceError::Denied),
        ),
        (
            "list, no bucket",
            true,
            code(404, "NoSuchBucket"),
            Err(SourceError::Denied),
        ),
        (
            "list, not found",
            true,
            answer(404, "", ""),
            failed("bucket not found"),
        ),
        (
            "forbidden",
            false,
            code(403, "AccessDenied"),
            Err(SourceError::Denied),
        ),
        (
            "expired token",
            false,
            code(400, "ExpiredToken"),
            failed("service"),
        ),
        ("throttled", false, code(429, "x"), failed("service")),
        (
            "server error",
            true,
            code(500, "InternalError"),
            failed("service"),
        ),
        ("redirect", false, answer(301, "", ""), failed("service")),
        (
            "not a listing",
            true,
            answer(200, "", "not a listing"),
            failed("service"),
        ),
        (
            "another document",
            true,
            answer(200, "", "<a/>"),
            failed("service"),
        ),
    ] {
        let world = World::new();
        let (endpoint, _requests) = server(vec![scripted]);
        let store = world.source(
            &endpoint,
            &format!("    retry: {{maxAttempts: 1}}\n{STATIC}"),
        );
        let got = if list {
            world.rt.block_on(store.list("p/")).map(drop)
        } else {
            world.rt.block_on(store.read("f.json")).map(drop)
        };
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn no_answer_within_the_request_timeout_is_a_timeout() {
    let world = World::new();
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let endpoint = format!("http://{}", silent.local_addr().expect("address"));
    let settings =
        format!("    timeouts: {{request: 200ms}}\n    retry: {{maxAttempts: 1}}\n{STATIC}");
    let store = world.source(&endpoint, &settings);
    let timer = world.timer.clone();
    let mover = std::thread::spawn(move || {
        let (held, _) = silent.accept().expect("accept");
        timer.wait_for_sleepers(1);
        timer.advance(Duration::from_millis(200));
        // closed only after the answer is in: a close would be another failure
        (silent, held)
    });
    let got = world.rt.block_on(store.list("p/"));
    assert_eq!(got, Err(SourceError::failed("timeout")));
    mover.join().expect("mover");
}

#[test]
fn the_counters_tell_the_retries_of_an_operation_apart() {
    let error =
        |status, code: &str| answer(status, "", &format!("<Error><Code>{code}</Code></Error>"));
    for (name, settings, failures, want) in [
        ("answered at once", "", vec![], (Ok(()), 1)),
        ("answered at the second attempt", "", vec![error(500, "x")], (Ok(()), 2)),
        (
            "a throttle and a timeout of the service",
            "",
            vec![error(503, "SlowDown"), error(400, "RequestTimeout")],
            (Ok(()), 3),
        ),
        (
            "the adaptive mode, timeouts and backoff of the connection",
            "    client: {retryMode: adaptive}\n    requestChecksumCalculation: whenRequired\n    \
             timeouts: {connect: 100s, request: 100s}\n    retry: {maxAttempts: 2, maxBackoff: 1ms}\n",
            vec![error(500, "x")],
            (Ok(()), 2),
        ),
        (
            "three attempts at most",
            "",
            vec![error(502, "x"), error(504, "x"), error(500, "x")],
            (Err(SourceError::failed("service")), 3),
        ),
        (
            "a refusal is not retried",
            "",
            vec![error(403, "AccessDenied")],
            (Err(SourceError::Denied), 1),
        ),
    ] {
        let mut steps = failures;
        steps.push(answer(200, "ETag: \"e\"\r\n", "{}"));
        let world = World::new();
        let (endpoint, _requests) = server(steps);
        let store = world.source(&endpoint, &format!("{settings}{STATIC}"));
        let got = world.rt.block_on(store.read("f.json")).map(drop);
        let stats = store.stats();
        assert_eq!((got, stats.requests()), want, "{name}");
        assert_eq!(
            (stats.gets(), stats.lists(), stats.retries()),
            (1, 0, want.1 - 1),
            "{name}"
        );
    }
}

#[test]
fn the_response_checksum_setting_and_checksum_are_checked() {
    let with = |header: &str| answer(200, &format!("{header}\r\n"), "123456789");
    let bad = Err(SourceError::failed("body"));
    for (name, setting, scripted, asked, want) in [
        ("not set", "", with("X: y"), true, Ok(())),
        (
            "when required",
            "    responseChecksumValidation: whenRequired\n",
            with("x-amz-checksum-crc32: AAAAAA=="),
            false,
            Ok(()),
        ),
        (
            "crc32",
            "    responseChecksumValidation: whenSupported\n",
            with("x-amz-checksum-crc32: y/Q5Jg=="),
            true,
            Ok(()),
        ),
        (
            "crc32c",
            "",
            with("x-amz-checksum-crc32c: 4waSgw=="),
            true,
            Ok(()),
        ),
        (
            "crc64nvme",
            "",
            with("x-amz-checksum-crc64nvme: rosUhgp5mIg="),
            true,
            Ok(()),
        ),
        (
            "sha1",
            "",
            with("x-amz-checksum-sha1: 98O8HYCOBHMq32eZZczDTKeuNEE="),
            true,
            Ok(()),
        ),
        (
            "sha256",
            "",
            with("x-amz-checksum-sha256: FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU="),
            true,
            Ok(()),
        ),
        (
            "composite",
            "",
            with("x-amz-checksum-crc32: AAAAAA==-2"),
            true,
            Ok(()),
        ),
        (
            "wrong",
            "",
            with("x-amz-checksum-crc32: AAAAAA=="),
            true,
            bad,
        ),
    ] {
        let world = World::new();
        let (endpoint, requests) = server(vec![scripted]);
        let store = world.source(&endpoint, &format!("{setting}{STATIC}"));
        let got = world.rt.block_on(store.read("f.json")).map(drop);
        assert_eq!(got, want, "{name}");
        let request = requests.recv().expect(name).to_ascii_lowercase();
        assert_eq!(
            request.contains("x-amz-checksum-mode: enabled"),
            asked,
            "{name}"
        );
        assert!(!request.contains("if-none-match"), "{name}");
    }
}

/// Seconds that a test counts.
#[derive(Clone, Default)]
struct Seconds(Arc<AtomicU64>);

impl Elapsed for Seconds {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

#[test]
fn a_listing_that_was_cut_is_forgotten_with_its_place() {
    const FIRST: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/a</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    const LAST: &str = "<ListBucketResult></ListBucketResult>";
    for (name, forget, resumed) in [
        ("the place is still named", false, true),
        ("the place is named no more", true, false),
    ] {
        let world = World::new();
        let (endpoint, requests) = server(vec![answer(200, "", FIRST), answer(200, "", LAST)]);
        let seconds = Seconds::default();
        let limit = Arc::new(Limit::new(1, Arc::new(seconds.clone())));
        let source = world.source(&endpoint, STATIC).with_limit(limit);
        let cut = world.rt.block_on(source.list("p/")).err();
        assert_eq!(cut, Some(SourceError::Throttled), "{name}");
        if forget {
            source.forget_listing("p/");
        }
        seconds.0.fetch_add(1, Ordering::SeqCst);
        world.rt.block_on(source.list("p/")).expect(name);
        let asked: Vec<bool> = requests
            .iter()
            .map(|request| request.contains("continuation-token"))
            .collect();
        assert_eq!(asked, [false, resumed], "{name}");
    }
}

#[test]
fn a_bounded_listing_stops_once_it_holds_too_many() {
    let page =
        "<ListBucketResult><Contents><Key>p/b</Key></Contents><Contents><Key>p/a</Key></Contents>\
        <NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    let world = World::new();
    let (endpoint, requests) = server(vec![answer(200, "", page)]);
    let store = world.source(&endpoint, STATIC).with_page_size(2);
    let (found, paged) = world.rt.block_on(store.list_bounded("p/", 1));
    let keys: Vec<String> = found.expect("list").into_iter().map(|o| o.key).collect();
    assert_eq!(
        (keys, paged),
        (vec!["p/a".to_owned(), "p/b".to_owned()], true)
    );
    assert!(requests.recv().expect("request").contains("max-keys=2&"));
}

#[test]
fn a_source_names_its_bucket_and_its_request_limit_only() {
    for (name, limit) in [("no limit", None), ("five a second", Some(5))] {
        let world = World::new();
        let mut store = world.source("http://127.0.0.1:1", STATIC);
        if let Some(limit) = limit {
            store = store.with_limit(Arc::new(Limit::new(limit, Arc::new(Monotonic::start()))));
        }
        assert_eq!(
            (store.request_limit(), format!("{store:?}")),
            (limit, "S3Source { bucket: \"b\", .. }".to_owned()),
            "{name}"
        );
    }
}
