#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

//! The calls of STS as the SDK makes them: what is retried and after which wait, clock skew, endpoints.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sr_awscreds::{
    AssumeRole, Context, Credentials, CredsError, Environment, Files, Provide, ReadFuture,
    WallClock, WebIdentity,
};
use sr_http1::HeaderMap;
use sr_httpclient::{HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_rt::{block_on, ManualTimer, Timer};
use sr_time::Timestamp;

const SIGNING_B64: &str = "c2lnbmluZy13b3Jk";

fn decoded() -> String {
    let bytes = sr_crypto::base64::Encoding::Standard
        .decode(SIGNING_B64)
        .expect("base64");
    String::from_utf8(bytes).expect("utf-8")
}

struct Vars(BTreeMap<String, String>);

impl Environment for Vars {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

/// A token file that the kubelet may rewrite.
#[derive(Default)]
struct Disk(Mutex<String>);

impl Files for Disk {
    fn read(&self, _path: String) -> ReadFuture<'_> {
        let text = self.0.lock().expect("disk").clone();
        Box::pin(async move { Ok(text) })
    }
}

/// Status, error code and the `Date` of an answer; status 200 gives keys.
type Answer = (u16, &'static str, Option<&'static str>);

const KEYS: Answer = (200, "", None);

#[derive(Default)]
struct Script {
    answers: Mutex<VecDeque<Answer>>,
    asked: Mutex<Vec<HttpRequest>>,
}

impl HttpSend for Script {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        self.asked.lock().expect("asked").push(request);
        let (status, code, date) = self
            .answers
            .lock()
            .expect("answers")
            .pop_front()
            .unwrap_or(KEYS);
        let body = if status == 200 {
            let parts = format!(
                "<Credentials><AccessKeyId>got</AccessKeyId><SecretAccessKey>{0}</SecretAccessKey>\
                 <SessionToken>{0}</SessionToken><Expiration>2026-01-01T01:00:00Z</Expiration></Credentials>",
                decoded()
            );
            format!(
                "<R><AssumeRoleResult>{parts}</AssumeRoleResult>\
                 <AssumeRoleWithWebIdentityResult>{parts}</AssumeRoleWithWebIdentityResult></R>"
            )
        } else {
            format!("<ErrorResponse><Error><Code>{code}</Code></Error></ErrorResponse>")
        };
        let mut headers = HeaderMap::new();
        if let Some(date) = date {
            headers.append("date", date).expect("header");
        }
        Box::pin(async move {
            Ok(HttpResponse {
                status,
                headers,
                body: body.into_bytes(),
            })
        })
    }
}

struct Clock(Arc<ManualTimer>, Instant);

impl WallClock for Clock {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(1_767_225_600)
            .expect("time")
            .checked_add(self.0.now() - self.1)
            .expect("time")
    }
}

struct World {
    timer: Arc<ManualTimer>,
    script: Arc<Script>,
    disk: Arc<Disk>,
    context: Context,
}

fn world(vars: &[(&str, &str)], answers: &[Answer], jitter: f64) -> World {
    let timer = Arc::new(ManualTimer::new());
    let script = Arc::new(Script::default());
    script.answers.lock().expect("answers").extend(answers);
    let disk = Arc::new(Disk(Mutex::new("first".to_owned())));
    let context = Context {
        env: Arc::new(Vars(
            vars.iter()
                .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
                .collect(),
        )),
        files: disk.clone(),
        http: script.clone(),
        timer: timer.clone(),
        clock: Arc::new(Clock(timer.clone(), timer.now())),
        jitter: Arc::new(move || jitter),
        region: "eu-west-1".to_owned(),
    };
    World {
        timer,
        script,
        disk,
        context,
    }
}

impl World {
    fn web(&self) -> WebIdentity {
        WebIdentity::new(
            self.context.clone(),
            "arn:role".to_owned(),
            "/token".to_owned(),
            None,
            None,
        )
    }

    fn assume(&self) -> AssumeRole {
        let base = Credentials::new("base", &decoded(), None, None).expect("keys");
        AssumeRole::new(
            self.context.clone(),
            Arc::new(sr_awscreds::Static(base)),
            "arn:role".to_owned(),
        )
    }

    fn asked(&self) -> usize {
        self.script.asked.lock().expect("asked").len()
    }

    fn header(&self, at: usize, name: &str) -> String {
        let asked = self.script.asked.lock().expect("asked");
        let value = asked[at].headers.get(name).expect("header");
        String::from_utf8_lossy(value).into_owned()
    }

    fn body(&self, at: usize) -> String {
        String::from_utf8_lossy(&self.script.asked.lock().expect("asked")[at].body.0).into_owned()
    }

    fn url(&self, at: usize) -> String {
        format!("{:?}", self.script.asked.lock().expect("asked")[at].url)
    }
}

fn load(provider: &dyn Provide) -> Result<(), CredsError> {
    block_on(provider.load()).map(|_| ())
}

#[test]
fn the_answers_of_sts_that_are_asked_again() {
    for (status, code, again) in [
        (500, "InternalFailure", true),
        (502, "x", true),
        (503, "ServiceUnavailable", true),
        (504, "x", true),
        (400, "IDPCommunicationError", true),
        (400, "ExpiredToken", true),
        (400, "Throttling", true),
        (400, "RequestLimitExceeded", true),
        (400, "RequestTimeout", true),
        (429, "x", true),
        (501, "x", false),
        (403, "AccessDenied", false),
        (400, "InvalidIdentityToken", false),
        (403, "SignatureDoesNotMatch", false),
    ] {
        for web in [true, false] {
            let world = world(&[], &[(status, code, None)], 0.0);
            let loaded = if web {
                load(&world.web())
            } else {
                load(&world.assume())
            };
            assert_eq!(loaded.is_ok(), again, "{status} {code} web={web}");
            assert_eq!(
                world.asked(),
                if again { 2 } else { 1 },
                "{status} {code} web={web}"
            );
        }
    }
}

#[test]
fn the_attempts_are_those_of_the_settings() {
    let busy = (503, "x", None);
    for (name, attempts, want) in [("default", None, 3), ("five", Some(5), 5)] {
        let world = world(&[], &[busy; 9], 0.0);
        let mut source = world.web();
        if let Some(attempts) = attempts {
            source = source.with_retry(attempts, Duration::from_secs(20));
        }
        assert!(load(&source).is_err(), "{name}");
        assert_eq!(world.asked(), want, "{name}");
    }
}

#[test]
fn the_first_wait_is_that_of_the_sdk() {
    // the share of 1.0 takes the whole of the longest wait
    for (name, answer, wait) in [
        ("transient", (503, "x", None), 50),
        ("throttled", (400, "Throttling", None), 1000),
    ] {
        let world = Arc::new(world(&[], &[answer], 1.0));
        let other = world.clone();
        let call = std::thread::spawn(move || load(&other.web()));
        world.timer.wait_for_sleepers(1);
        world.timer.advance(Duration::from_millis(wait - 1));
        assert_eq!(world.timer.sleepers(), 1, "{name}");
        world.timer.advance(Duration::from_millis(1));
        assert_eq!(world.timer.sleepers(), 0, "{name}: still waiting");
        assert_eq!(call.join().expect("call"), Ok(()), "{name}");
    }
}

#[test]
fn a_skewed_clock_is_corrected_from_the_date_of_the_answer() {
    let ahead = Some("Thu, 01 Jan 2026 00:10:00 GMT");
    let world = world(&[], &[(403, "SignatureDoesNotMatch", ahead)], 0.0);
    let source = world.assume();
    assert_eq!(load(&source), Ok(()));
    assert_eq!(world.header(0, "x-amz-date"), "20260101T000000Z");
    assert_eq!(world.header(1, "x-amz-date"), "20260101T001000Z");
    // and kept for the next call
    assert_eq!(load(&source), Ok(()));
    assert_eq!(world.header(2, "x-amz-date"), "20260101T001000Z");
}

#[test]
fn the_token_file_is_read_again_for_every_load() {
    let world = world(&[], &[], 0.0);
    let source = world.web();
    load(&source).expect("first");
    *world.disk.0.lock().expect("disk") = "rotated".to_owned();
    load(&source).expect("second");
    assert!(world.body(0).ends_with("WebIdentityToken=first"));
    assert!(world.body(1).ends_with("WebIdentityToken=rotated"));
}

#[test]
fn the_session_is_named_as_the_sdk_names_it_and_no_duration_is_asked() {
    let role = [
        ("AWS_WEB_IDENTITY_TOKEN_FILE", "/token"),
        ("AWS_ROLE_ARN", "arn:role"),
    ];
    for (name, named, want) in [
        ("given", Some("pod-7"), "RoleSessionName=pod-7&"),
        (
            "made",
            None,
            "RoleSessionName=web-identity-token-1767225600000&",
        ),
    ] {
        let mut vars = role.to_vec();
        if let Some(named) = named {
            vars.push(("AWS_ROLE_SESSION_NAME", named));
        }
        let world = world(&vars, &[], 0.0);
        load(&WebIdentity::from_environment(world.context.clone())).expect(name);
        assert!(world.body(0).contains(want), "{name}: {}", world.body(0));
        assert!(!world.body(0).contains("DurationSeconds"), "{name}");
    }
}

#[test]
fn the_token_service_is_that_of_the_region_of_its_partition() {
    for (region, want) in [
        ("us-east-1", "https://sts.us-east-1.amazonaws.com"),
        ("us-gov-west-1", "https://sts.us-gov-west-1.amazonaws.com"),
        ("cn-north-1", "https://sts.cn-north-1.amazonaws.com.cn"),
        ("us-iso-east-1", "https://sts.us-iso-east-1.c2s.ic.gov"),
        ("us-isob-east-1", "https://sts.us-isob-east-1.sc2s.sgov.gov"),
        (
            "us-isof-south-1",
            "https://sts.us-isof-south-1.csp.hci.ic.gov",
        ),
        (
            "eu-isoe-west-1",
            "https://sts.eu-isoe-west-1.cloud.adc-e.uk",
        ),
        ("eusc-de-east-1", "https://sts.eusc-de-east-1.amazonaws.eu"),
        ("aws-global", "https://sts.amazonaws.com"),
    ] {
        let mut world = world(&[], &[], 0.0);
        world.context.region = region.to_owned();
        load(&world.assume()).expect(region);
        assert_eq!(world.url(0), format!("Url({want})"), "{region}");
    }
}

#[test]
fn a_client_that_keeps_failing_runs_out_of_quota() {
    // 500 units: a retry costs 14, of a throttle 5
    for (name, answer, retries) in [
        ("transient", (503, "x", None), 35),
        ("throttled", (400, "Throttling", None), 60),
    ] {
        let world = world(&[], &[answer; 200], 0.0);
        let source = world.web();
        for _ in 0..30 {
            assert!(load(&source).is_err(), "{name}");
        }
        assert_eq!(world.asked(), 30 + retries, "{name}");
    }
}
