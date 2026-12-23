//! What a connection block makes of a source: its errors, the address it asks and the credentials it signs with, and the
//! retry rules that need the request alone.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use common::{connection, World, STATIC};
use sr_awscreds::{Files, ReadFuture};
use sr_config::S3Connection;
use sr_core::source::{Source, SourceError};
use sr_http1::HeaderMap;
use sr_httpclient::{Cause, HttpError, HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_log::{Capture, Format, Level, Logger};
use sr_s3::{S3BuildError, S3Source};

/// Refuses every request with `status` and keeps the URL, or finds no server for status 0.
struct Refuses {
    status: u16,
    retry_after: Option<&'static str>,
    asked: Mutex<Vec<(String, Option<String>)>>,
}

impl HttpSend for Refuses {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        let authorization = request
            .headers
            .get("authorization")
            .map(|value| String::from_utf8_lossy(value).into_owned());
        self.asked
            .lock()
            .expect("asked")
            .push((format!("{:?}", request.url), authorization));
        Box::pin(async move {
            if self.status == 0 {
                return Err(HttpError::new(Cause::Dns));
            }
            let mut headers = HeaderMap::new();
            if let Some(wait) = self.retry_after {
                headers.append("x-amz-retry-after", wait).expect("header");
            }
            Ok(HttpResponse {
                status: self.status,
                headers,
                body: Vec::new(),
            })
        })
    }
}

fn refuses(status: u16, retry_after: Option<&'static str>) -> Arc<Refuses> {
    Arc::new(Refuses {
        status,
        retry_after,
        asked: Mutex::new(Vec::new()),
    })
}

fn over(world: &World, connection: &S3Connection, http: Arc<Refuses>) -> S3Source {
    let mut context = world.context(connection);
    context.http = http;
    let var = |_: &str| Some("any".to_owned());
    world
        .rt
        .block_on(S3Source::connect(
            "store",
            connection,
            &var,
            &world.rt.handle(),
            context,
        ))
        .expect("source")
}

#[test]
fn the_bucket_goes_into_the_host_where_the_sdk_puts_it() {
    for (name, endpoint, path_style, bucket, want) in [
        (
            "the region's host",
            None,
            false,
            "b-1",
            "https://b-1.s3.us-east-1.amazonaws.com",
        ),
        (
            "path style asked for",
            None,
            true,
            "b-1",
            "https://s3.us-east-1.amazonaws.com",
        ),
        (
            "dots under https",
            None,
            false,
            "a.bc",
            "https://s3.us-east-1.amazonaws.com",
        ),
        (
            "not a label",
            None,
            false,
            "A_b",
            "https://s3.us-east-1.amazonaws.com",
        ),
        (
            "an endpoint",
            Some("http://store:9000"),
            false,
            "abc.def",
            "http://abc.def.store:9000",
        ),
        (
            "a short part between dots",
            Some("http://store:9000"),
            false,
            "a.bc",
            "http://store:9000",
        ),
        (
            "an address",
            Some("http://127.0.0.1:9000"),
            false,
            "abc",
            "http://127.0.0.1:9000",
        ),
    ] {
        let world = World::new();
        let mut block = connection("http://unused", STATIC);
        block.endpoint = endpoint.map(str::to_owned);
        block.path_style = path_style;
        block.bucket = Some(bucket.to_owned());
        let http = refuses(403, None);
        let store = over(&world, &block, http.clone());
        let got = world.rt.block_on(store.read("k"));
        assert_eq!(got, Err(SourceError::Denied), "{name}");
        assert_eq!(
            http.asked.lock().expect("asked")[0].0,
            format!("Url({want})"),
            "{name}"
        );
    }
}

#[test]
fn a_dispatch_that_fails_is_retried_until_the_attempts_or_the_quota_run_out() {
    let world = World::new();
    let http = refuses(0, None);
    let store = over(&world, &connection("http://h", STATIC), http.clone());
    let mut sent = 0;
    // 500 units pay for 35 retries of 14
    for _ in 0..30 {
        let got = world.rt.block_on(store.read("k"));
        assert_eq!(got, Err(SourceError::failed("connect")));
        sent = store.stats().requests();
    }
    assert_eq!(sent, 30 + 35);
}

#[test]
fn a_wait_the_service_names_is_kept_within_five_seconds_of_the_own_one() {
    let world = World::new();
    let http = refuses(503, Some("60000"));
    let store = over(&world, &connection("http://h", STATIC), http);
    let timer = world.timer.clone();
    let mover = std::thread::spawn(move || {
        for _ in 0..2 {
            timer.wait_for_sleepers(1);
            timer.advance(std::time::Duration::from_secs(5));
        }
    });
    let got = world.rt.block_on(store.read("k"));
    assert_eq!(got, Err(SourceError::failed("service")));
    assert_eq!(store.stats().requests(), 3);
    mover.join().expect("mover");
}

#[test]
fn each_credentials_block_signs_or_fails_as_its_type_says() {
    let block = |text: &str| format!("    retry: {{maxAttempts: 1}}\n    credentials:\n{text}");
    for (name, credentials, signed_with) in [
        ("static with a token", block("      type: static\n      accessKeyId: {fromEnv: A}\n      secretAccessKey: {fromEnv: A}\n      sessionToken: {fromEnv: A}\n"), Some("Credential=any/")),
        // the service that would give the keys refuses: nothing is signed
        ("web identity", block("      type: webIdentity\n      roleArn: r\n      tokenFile: /nonexistent\n"), None),
        ("assume role", block("      type: assumeRole\n      roleArn: r\n      externalId: {fromEnv: A}\n"), None),
    ] {
        let world = World::new();
        let http = refuses(403, None);
        let store = over(&world, &connection("http://h", &credentials), http.clone());
        let got = world.rt.block_on(store.read("k"));
        let asked = http.asked.lock().expect("asked").clone();
        match signed_with {
            Some(id) => {
                assert_eq!(got, Err(SourceError::Denied), "{name}");
                let authorization = asked[0].1.as_deref().expect(name);
                assert!(authorization.contains(id), "{name}: {authorization}");
            }
            None => {
                assert_eq!(got, Err(SourceError::failed("connect")), "{name}");
                assert_eq!(store.stats().requests(), 0, "{name}");
            }
        }
    }
    // the default chain: whatever this machine has, a block of type chain and no block are taken
    for credentials in ["", "    credentials: {type: chain}\n"] {
        let world = World::new();
        assert!(world.connect(&connection("http://h", credentials)).is_ok());
    }
}

#[test]
fn a_connection_that_cannot_work_is_refused_with_its_name() {
    let unset = "    credentials:\n      type: static\n      accessKeyId: {fromFile: /nonexistent}\n      secretAccessKey: {fromEnv: A}\n";
    let name = || "store".to_owned();
    type Change = fn(&mut S3Connection);
    let none: Change = |_| {};
    let cases: [(&str, &str, Change, S3BuildError, &str); 8] = [
        (
            "no bucket",
            STATIC,
            |c| c.bucket = None,
            S3BuildError::NoBucket(name()),
            "has no bucket",
        ),
        (
            "a CA bundle",
            STATIC,
            |c| c.ca_bundle_file = Some("/x".to_owned()),
            S3BuildError::CaBundle(name()),
            "caBundleFile is not supported",
        ),
        (
            "a retry mode",
            "    client: {retryMode: eager}\n",
            none,
            S3BuildError::RetryMode(name()),
            "expected standard or adaptive",
        ),
        (
            "no URL",
            STATIC,
            |c| c.endpoint = Some("h".to_owned()),
            S3BuildError::Endpoint(name()),
            "not a URL",
        ),
        (
            "a missing secret file",
            unset,
            none,
            S3BuildError::SecretUnresolved {
                connection: name(),
                key: "accessKeyId",
            },
            "credentials.accessKeyId",
        ),
        (
            "static without keys",
            "    credentials: {type: static}\n",
            none,
            S3BuildError::Secret(name()),
            "a secret cannot be read",
        ),
        (
            "a role without its name",
            "    credentials: {type: assumeRole}\n",
            none,
            S3BuildError::Credentials(name()),
            "incomplete",
        ),
        (
            "a token file without a role",
            "    credentials: {type: webIdentity}\n",
            none,
            S3BuildError::Credentials(name()),
            "incomplete",
        ),
    ];
    for (row, settings, change, want, text) in cases {
        let world = World::new();
        // the loader refuses some of these, so the block is changed after it
        let mut block = connection("http://h", STATIC);
        let other = sr_config::Bootstrap::from_yaml(&format!(
            "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: r\n{settings}\
             flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n"
        ));
        if let Ok(loaded) = other {
            let Some(sr_config::Connection::S3(loaded)) = loaded.connections.get("store") else {
                panic!("no S3 connection");
            };
            block.credentials.clone_from(&loaded.credentials);
            block.client.clone_from(&loaded.client);
        } else {
            let credentials = block.credentials.as_mut().expect("credentials");
            credentials.kind = Some(match row {
                "a role without its name" => sr_config::CredentialsKind::AssumeRole,
                "a token file without a role" => sr_config::CredentialsKind::WebIdentity,
                _ => sr_config::CredentialsKind::Static,
            });
            credentials.access_key_id = None;
        }
        change(&mut block);
        let got = world.connect(&block).expect_err(row);
        assert!(got.to_string().contains(text), "{row}: {got}");
        assert_eq!(got, want, "{row}");
    }
}

/// Answers the statuses of a turn over and over while `good` lasts, then only 503.
struct Turns {
    turn: &'static [u16],
    good: usize,
    asked: AtomicUsize,
}

impl HttpSend for Turns {
    fn send(&self, _request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        let at = self.asked.fetch_add(1, Ordering::SeqCst);
        let status = if at < self.good {
            self.turn[at % self.turn.len()]
        } else {
            503
        };
        Box::pin(async move {
            Ok(HttpResponse {
                status,
                headers: HeaderMap::new(),
                body: Vec::new(),
            })
        })
    }
}

/// `strategy/standard.rs`: a success gives back what the last retry took, not all the operation took, and a quota
/// spent stops the retries with the answer of the last attempt.
#[test]
fn a_success_gives_back_only_what_the_last_retry_took() {
    for (name, turn, good, retries) in [
        // ten operations of two retries cost 14 each: 500 - 140 pays 25 retries
        ("two retries then success", &[503, 503, 200][..], 30, 25),
        ("one retry then success", &[503, 200][..], 20, 35),
    ] {
        let world = World::new();
        let http = Arc::new(Turns {
            turn,
            good,
            asked: AtomicUsize::new(0),
        });
        let mut context = world.context(&connection("http://h", STATIC));
        context.http = http.clone();
        let var = |_: &str| Some("any".to_owned());
        let store = world
            .rt
            .block_on(S3Source::connect(
                "store",
                &connection("http://h", STATIC),
                &var,
                &world.rt.handle(),
                context,
            ))
            .expect("source");
        for _ in 0..10 {
            assert!(world.rt.block_on(store.read("k")).is_ok(), "{name}");
        }
        let before = store.stats().requests();
        for _ in 0..30 {
            let got = world.rt.block_on(store.read("k"));
            assert_eq!(got, Err(SourceError::failed("service")), "{name}");
        }
        assert_eq!(store.stats().requests() - before, 30 + retries, "{name}");
    }
}

fn in_region(region: &str, bucket: &str) -> S3Connection {
    let mut made = connection("http://h", STATIC);
    made.endpoint = None;
    made.path_style = false;
    made.region = region.to_owned();
    made.bucket = Some(bucket.to_owned());
    made
}

#[test]
fn a_region_is_asked_at_the_host_of_its_partition() {
    for (region, suffix) in [
        ("us-gov-west-1", "amazonaws.com"),
        ("cn-northwest-1", "amazonaws.com.cn"),
        ("us-iso-east-1", "c2s.ic.gov"),
        ("us-isob-east-1", "sc2s.sgov.gov"),
        ("us-isof-south-1", "csp.hci.ic.gov"),
        ("eu-isoe-west-1", "cloud.adc-e.uk"),
        ("eusc-de-east-1", "amazonaws.eu"),
    ] {
        let world = World::new();
        let http = refuses(403, None);
        let store = over(&world, &in_region(region, "abc"), http.clone());
        assert!(world.rt.block_on(store.read("k")).is_err(), "{region}");
        let asked = http.asked.lock().expect("asked").clone();
        assert_eq!(
            asked[0].0,
            format!("Url(https://abc.s3.{region}.{suffix})"),
            "{region}"
        );
        // the request is signed for the region itself
        let authorization = asked[0].1.as_deref().expect(region);
        assert!(
            authorization.contains(&format!("/{region}/s3/")),
            "{region}: {authorization}"
        );
    }
}

#[test]
fn a_form_whose_address_would_be_wrong_is_refused_at_start() {
    for (name, region, bucket, form) in [
        (
            "an access point ARN",
            "us-east-1",
            "arn:aws:s3:us-east-1:1:accesspoint/a",
            "a bucket named by ARN",
        ),
        (
            "a directory bucket",
            "us-east-1",
            "abc--use1-az4--x-s3",
            "an S3 Express directory bucket (`--x-s3`)",
        ),
        (
            "the global pseudo region",
            "aws-global",
            "abc",
            "the region `aws-global`",
        ),
    ] {
        for endpoint in [None, Some("http://store:9000")] {
            let world = World::new();
            let mut made = in_region(region, bucket);
            made.endpoint = endpoint.map(str::to_owned);
            let error = world.connect(&made).expect_err(name);
            assert_eq!(
                error,
                S3BuildError::Unsupported {
                    connection: "store".to_owned(),
                    form,
                },
                "{name}"
            );
            assert_eq!(
                error.to_string(),
                format!("S3 connection `store`: {form} is not supported"),
                "{name}"
            );
        }
    }
}

/// STS hands out keys that have ended; the store refuses.
struct Stale;

impl HttpSend for Stale {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        let sts = request.url.host().starts_with("sts.");
        Box::pin(async move {
            let body =
                "<R><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>id</AccessKeyId>\
                        <SecretAccessKey>word</SecretAccessKey><SessionToken>session</SessionToken>\
                        <Expiration>2000-01-01T00:00:00Z</Expiration></Credentials>\
                        </AssumeRoleWithWebIdentityResult></R>";
            Ok(HttpResponse {
                status: if sts { 200 } else { 403 },
                headers: HeaderMap::new(),
                body: if sts { body.into() } else { Vec::new() },
            })
        })
    }
}

struct Token;

impl Files for Token {
    fn read(&self, _path: String) -> ReadFuture<'_> {
        Box::pin(async { Ok("identity".to_owned()) })
    }
}

#[test]
fn a_refresh_that_fails_is_told_to_the_logger_of_the_source() {
    let world = World::new();
    let made = connection(
        "http://h",
        "    credentials:\n      type: webIdentity\n      roleArn: r\n      tokenFile: /t\n",
    );
    let mut context = world.context(&made);
    context.http = Arc::new(Stale);
    context.files = Arc::new(Token);
    let lines = Capture::default();
    let var = |_: &str| None;
    let store = world
        .rt
        .block_on(S3Source::connect(
            "store",
            &made,
            &var,
            &world.rt.handle(),
            context,
        ))
        .expect("source")
        .with_log(&Logger::new(
            Format::Text,
            Level::Warn,
            Arc::new(lines.clone()),
        ));
    for _ in 0..2 {
        assert_eq!(world.rt.block_on(store.read("k")), Err(SourceError::Denied));
    }
    assert_eq!(lines.lines_with("credential refresh failed"), 1);
}
