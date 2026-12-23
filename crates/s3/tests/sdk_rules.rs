//! What the AWS SDK for Rust does under semaffore, read from its source: the retried answers, the clock skew, the
//! address of a bucket and the listing request.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Instant;

use common::{answer, connection, server, World, STATIC};
use sr_core::source::{Source, SourceError};
use sr_http1::HeaderMap;
use sr_httpclient::{HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_s3::S3Source;

fn object() -> Vec<u8> {
    answer(200, "ETag: \"e\"\r\n", "{}")
}

fn refusal(status: u16, headers: &str, code: &str) -> Vec<u8> {
    answer(
        status,
        headers,
        &format!("<Error><Code>{code}</Code></Error>"),
    )
}

/// `aws-runtime` 1.12.0 `retries/classifiers.rs`, and `InternalError` of the S3 operations.
#[test]
fn the_answers_that_are_asked_again() {
    let cases: [(&str, u16, &str); 4] = [
        ("an expired token", 400, "ExpiredToken"),
        (
            "an expired token, the other word",
            400,
            "ExpiredTokenException",
        ),
        ("too many requests with any code", 429, "Other"),
        ("an internal error with any status", 400, "InternalError"),
    ];
    for (name, status, code) in cases {
        let world = World::new();
        let (endpoint, requests) = server(vec![refusal(status, "", code), object()]);
        let store = world.source(&endpoint, STATIC);
        let got = world.rt.block_on(store.read("f.json")).map(|o| o.body);
        assert_eq!(got, Ok(b"{}".to_vec()), "{name}");
        assert_eq!(requests.try_iter().count(), 2, "{name}");
    }
}

/// `CredentialAuthFailureInterceptor`: the keys the service calls expired are not used again.
#[test]
fn an_expired_token_loads_the_credentials_again() {
    let issued = || {
        answer(
            200,
            "",
            "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>\
             <AccessKeyId>issued</AccessKeyId><SecretAccessKey>word</SecretAccessKey>\
             <SessionToken>session</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>\
             </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>",
        )
    };
    let file = std::env::temp_dir().join(format!("sr-s3-expired-{}", std::process::id()));
    std::fs::write(&file, "identity").expect("token file");
    let world = World::new();
    let (endpoint, requests) = server(vec![
        issued(),
        refusal(400, "", "ExpiredToken"),
        issued(),
        object(),
    ]);
    let settings = format!(
        "    credentials:\n      type: webIdentity\n      roleArn: arn:aws:iam::000000000000:role/r\n      \
         tokenFile: {}\n      stsEndpoint: {endpoint}\n",
        file.display()
    );
    let store = world.source(&endpoint, &settings);
    let got = world.rt.block_on(store.read("f.json")).map(|o| o.body);
    assert_eq!(got, Ok(b"{}".to_vec()));
    assert_eq!(requests.try_iter().count(), 4);
    std::fs::remove_file(file).expect("remove");
}

const FUTURE: &str = "Date: Tue, 01 Jan 2030 12:00:00 GMT\r\n";

fn signed_on(request: &str) -> String {
    request
        .lines()
        .find_map(|line| line.strip_prefix("x-amz-date: "))
        .and_then(|date| date.get(..8))
        .expect("x-amz-date")
        .to_owned()
}

/// `service_clock_skew.rs`: a skew over four minutes is corrected for the retry and for what follows.
#[test]
fn a_skewed_clock_is_corrected_from_the_date_of_the_answer() {
    for code in [
        "RequestTimeTooSkewed",
        "SignatureDoesNotMatch",
        "InvalidSignatureException",
        "AuthFailure",
        "AccessDeniedException",
    ] {
        let world = World::new();
        let (endpoint, requests) = server(vec![refusal(403, FUTURE, code), object(), object()]);
        let store = world.source(&endpoint, STATIC);
        world.rt.block_on(async {
            assert!(store.read("f.json").await.is_ok(), "{code}");
            assert!(store.read("f.json").await.is_ok(), "{code}");
        });
        let dates: Vec<String> = requests.try_iter().map(|r| signed_on(&r)).collect();
        assert_eq!(dates.len(), 3, "{code}");
        assert_ne!(dates[0], "20300101", "{code}");
        assert_eq!(&dates[1..], ["20300101", "20300101"], "{code}");
    }
}

#[test]
fn a_skew_that_cannot_be_told_is_not_retried() {
    let cached = format!("{FUTURE}Age: 1\r\n");
    let cases: [(&str, &str, &str); 3] = [
        ("no date", "", "RequestTimeTooSkewed"),
        ("a cached answer", &cached, "RequestTimeTooSkewed"),
        ("another code", FUTURE, "AccessDenied"),
    ];
    for (name, headers, code) in cases {
        let world = World::new();
        let (endpoint, requests) = server(vec![refusal(403, headers, code), object()]);
        let store = world.source(&endpoint, STATIC);
        let got = world.rt.block_on(store.read("f.json"));
        assert!(got.is_err(), "{name}");
        assert_eq!(requests.try_iter().count(), 1, "{name}");
    }
}

/// Answers 404 and keeps the URL.
#[derive(Default)]
struct Keeps(Mutex<Vec<String>>);

impl HttpSend for Keeps {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        self.0
            .lock()
            .expect("urls")
            .push(format!("{:?}", request.url));
        Box::pin(async {
            Ok(HttpResponse {
                status: 404,
                headers: HeaderMap::new(),
                body: Vec::new(),
            })
        })
    }
}

/// `endpoint_lib/s3.rs` `is_virtual_hostable_s3_bucket`: over `http` every part between dots is a label of its own.
#[test]
fn the_bucket_goes_into_the_host_as_the_endpoint_rules_say() {
    let cases: [(&str, &str, &str, bool); 7] = [
        ("a label", "http", "my-bucket", true),
        ("dots over http", "http", "abc.def", true),
        ("a short part", "http", "a.bucket", false),
        ("a dash after a dot", "http", "abc.-def", false),
        ("a dash before a dot", "http", "abc-.def", false),
        ("dots over https", "https", "abc.def", false),
        ("an address as a name", "http", "192.168.1.100", false),
    ];
    for (name, scheme, bucket, in_host) in cases {
        let world = World::new();
        let mut block = connection(&format!("{scheme}://store.test"), STATIC);
        block.path_style = false;
        block.bucket = Some(bucket.to_owned());
        let kept = Arc::new(Keeps::default());
        let mut context = world.context(&block);
        context.http = Arc::<Keeps>::clone(&kept);
        let var = |_: &str| Some("any".to_owned());
        let handle = world.rt.handle();
        let store = world
            .rt
            .block_on(S3Source::connect("store", &block, &var, &handle, context))
            .expect(name);
        drop(world.rt.block_on(store.read("k")));
        let url = kept.0.lock().expect("urls").remove(0);
        assert_eq!(
            url.contains(&format!("{bucket}.store.test")),
            in_host,
            "{name}: {url}"
        );
    }
}

/// The SDK asks for no encoding, and its XML reader takes no reference to a character XML cannot carry.
#[test]
fn a_listing_asks_for_no_encoding() {
    let listing = |key: &str| {
        answer(
            200,
            "",
            &format!("<ListBucketResult><Contents><Key>{key}</Key><ETag>e</ETag></Contents></ListBucketResult>"),
        )
    };
    let world = World::new();
    let (endpoint, requests) = server(vec![listing("a%20b+c&#13;"), listing("a&#x1;b")]);
    let store = world.source(&endpoint, STATIC);
    world.rt.block_on(async {
        let keys: Vec<String> = store
            .list("")
            .await
            .expect("list")
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert_eq!(keys, ["a%20b+c\r"], "taken as it is");
        assert_eq!(
            store.list("").await.map(|found| found.len()),
            Err(SourceError::failed("service"))
        );
    });
    for request in requests.try_iter() {
        assert!(!request.contains("encoding-type"), "{request}");
    }
}
