#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sr_awscreds::{
    default_chain, region, AssumeRole, Cached, Chain, Context, Credentials, CredsError,
    Environment, Files, Provide, ProvideFuture, RuntimeFiles, Static, SystemClock, WallClock,
    WebIdentity,
};
use sr_http1::HeaderMap;
use sr_httpclient::{Cause, HttpError, HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_rt::{block_on, ManualTimer, Timer};
use sr_sigv4::{sign, Payload, Request, Scope};
use sr_time::Timestamp;

/// Fake signing words, kept in base64 so that no scanner takes them for real ones.
const SIGNING_B64: &str = "c2lnbmluZy13b3Jk";
const SESSION_B64: &str = "c2Vzc2lvbi13b3Jk";

fn decoded(text: &str) -> String {
    let bytes = sr_crypto::base64::Encoding::Standard
        .decode(text)
        .expect("base64");
    String::from_utf8(bytes).expect("utf-8")
}

struct Vars(BTreeMap<String, String>);

impl Environment for Vars {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

struct Disk(BTreeMap<String, String>);

impl Files for Disk {
    fn read(&self, path: String) -> sr_awscreds::ReadFuture<'_> {
        let found = self.0.get(&path).cloned().ok_or(CredsError::TokenFile);
        Box::pin(async move { found })
    }
}

/// Answers in turn and keeps what was asked. `None` is a refused connection.
#[derive(Default)]
struct Script {
    answers: Mutex<VecDeque<Option<(u16, String)>>>,
    asked: Mutex<Vec<HttpRequest>>,
}

impl HttpSend for Script {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        self.asked.lock().expect("asked").push(request);
        let next = self.answers.lock().expect("answers").pop_front().flatten();
        Box::pin(async move {
            next.map(|(status, body)| HttpResponse {
                status,
                headers: HeaderMap::new(),
                body: body.into_bytes(),
            })
            .ok_or_else(|| HttpError::new(Cause::Dns))
        })
    }
}

/// 2026-01-01T00:00:00Z, moved by the manual timer.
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
    context: Context,
}

fn world(vars: &[(&str, &str)], answers: Vec<Option<(u16, String)>>) -> World {
    let timer = Arc::new(ManualTimer::new());
    let script = Arc::new(Script::default());
    script.answers.lock().expect("answers").extend(answers);
    let owned = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    };
    let context = Context {
        env: Arc::new(Vars(owned(vars))),
        files: Arc::new(Disk(owned(&[("/token", "a.b=c"), ("/auth", "from-file")]))),
        http: script.clone(),
        timer: timer.clone(),
        clock: Arc::new(Clock(timer.clone(), timer.now())),
        jitter: Arc::new(|| 0.0),
        region: "eu-west-1".to_owned(),
    };
    World {
        timer,
        script,
        context,
    }
}

impl World {
    /// Method, URL origin, path, body and the named headers of each request.
    fn asked(&self) -> Vec<String> {
        self.script
            .asked
            .lock()
            .expect("asked")
            .iter()
            .map(|request| {
                let mut line = format!(
                    "{} {:?} {}",
                    request.method.name(),
                    request.url,
                    request.url.target()
                );
                for name in [
                    "authorization",
                    "x-aws-ec2-metadata-token",
                    "x-aws-ec2-metadata-token-ttl-seconds",
                ] {
                    if let Some(value) = request.headers.get(name) {
                        let value = String::from_utf8_lossy(value);
                        // a signature is told by its first words
                        let value = value.split('/').next().expect("value");
                        line.push_str(&format!(" {name}={value}"));
                    }
                }
                if !request.body.0.is_empty() {
                    line.push(' ');
                    line.push_str(&String::from_utf8_lossy(&request.body.0));
                }
                line
            })
            .collect()
    }
}

/// The key id, the token and the expiry, read from what a signature with the keys says.
fn told(credentials: &Credentials) -> (String, Option<String>, Option<i64>) {
    let signed = sign(
        &credentials.keys,
        &Scope {
            region: "r",
            service: "s3",
        },
        Timestamp::from_second(0).expect("time"),
        &Request {
            method: "GET",
            path: "/",
            query: &[],
            headers: &[("host", "h")],
            payload: Payload::Unsigned,
        },
    )
    .expect("signed");
    let id = signed
        .authorization
        .split_once("Credential=")
        .and_then(|(_, rest)| rest.split('/').next())
        .expect("id")
        .to_owned();
    let token = signed
        .headers
        .into_iter()
        .find(|(name, _)| *name == "x-amz-security-token")
        .map(|(_, value)| value);
    (id, token, credentials.expires.map(Timestamp::unix_seconds))
}

type Told = Result<(String, Option<String>, Option<i64>), CredsError>;

fn load(provider: &dyn Provide) -> Told {
    block_on(provider.load()).map(|credentials| told(&credentials))
}

fn got(id: &str, token: bool, expires: Option<i64>) -> Told {
    Ok((id.to_owned(), token.then(|| decoded(SESSION_B64)), expires))
}

/// 2026-01-01T01:00:00Z
const EXPIRES: i64 = 1_767_229_200;

fn sts(action: &str, id: &str) -> Option<(u16, String)> {
    let body = format!(
        "<{action}Response><{action}Result><Credentials><AccessKeyId>{id}</AccessKeyId>\
         <SecretAccessKey>{}</SecretAccessKey><SessionToken>{}</SessionToken>\
         <Expiration>2026-01-01T01:00:00Z</Expiration></Credentials></{action}Result></{action}Response>",
        decoded(SIGNING_B64),
        decoded(SESSION_B64)
    );
    Some((200, body))
}

fn json(id: &str, expiration: &str) -> Option<(u16, String)> {
    let body = format!(
        "{{\"Code\":\"Success\",\"AccessKeyId\":\"{id}\",\"SecretAccessKey\":\"{}\",\"Token\":\"{}\",\
         \"Expiration\":\"{expiration}\"}}",
        decoded(SIGNING_B64),
        decoded(SESSION_B64)
    );
    Some((200, body))
}

fn ok(body: &str) -> Option<(u16, String)> {
    Some((200, body.to_owned()))
}

const WEB: &str =
    "POST Url(https://sts.eu-west-1.amazonaws.com) / Action=AssumeRoleWithWebIdentity&\
RoleArn=arn%3Arole&RoleSessionName=pod&Version=2011-06-15&WebIdentityToken=a.b%3Dc";

#[test]
fn each_source_of_the_default_chain_asks_as_the_sdk_does() {
    let signing = decoded(SIGNING_B64);
    let session = decoded(SESSION_B64);
    struct Case<'a> {
        name: &'static str,
        vars: Vec<(&'a str, &'a str)>,
        answers: Vec<Option<(u16, String)>>,
        want: Told,
        asked: Vec<&'a str>,
    }
    let irsa = [
        ("AWS_ROLE_ARN", "arn:role"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", "/token"),
        ("AWS_ROLE_SESSION_NAME", "pod"),
    ];
    let full = (
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "http://169.254.170.23/v1/credentials",
    );
    let metadata = [
        "PUT Url(http://169.254.169.254) /latest/api/token x-aws-ec2-metadata-token-ttl-seconds=21600",
        "GET Url(http://169.254.169.254) /latest/meta-data/iam/security-credentials/ x-aws-ec2-metadata-token=t",
        "GET Url(http://169.254.169.254) /latest/meta-data/iam/security-credentials/node x-aws-ec2-metadata-token=t",
    ];
    let cases = [
        Case {
            name: "environment comes first",
            vars: [
                &irsa[..],
                &[
                    ("AWS_ACCESS_KEY_ID", "env-id"),
                    ("AWS_SECRET_ACCESS_KEY", &signing),
                    ("AWS_SESSION_TOKEN", &session),
                ],
            ]
            .concat(),
            answers: vec![],
            want: got("env-id", true, None),
            asked: vec![],
        },
        Case {
            name: "half of the environment is none of it",
            vars: vec![
                ("AWS_ACCESS_KEY_ID", "env-id"),
                ("AWS_EC2_METADATA_DISABLED", "TRUE"),
            ],
            answers: vec![],
            want: Err(CredsError::NotConfigured),
            asked: vec![],
        },
        Case {
            name: "web identity before the container",
            vars: [&irsa[..], &[full]].concat(),
            answers: vec![sts("AssumeRoleWithWebIdentity", "web-id")],
            want: got("web-id", true, Some(EXPIRES)),
            asked: vec![WEB],
        },
        Case {
            name: "container with its token file",
            vars: vec![
                full,
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/auth"),
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "from-env"),
            ],
            answers: vec![json("pod-id", "2026-01-01T01:00:00Z")],
            want: got("pod-id", true, Some(EXPIRES)),
            asked: vec!["GET Url(http://169.254.170.23) /v1/credentials authorization=from-file"],
        },
        Case {
            name: "container by relative address",
            vars: vec![
                ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/x"),
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "from-env"),
            ],
            answers: vec![json("ecs-id", "2026-01-01T01:00:00Z")],
            want: got("ecs-id", true, Some(EXPIRES)),
            asked: vec!["GET Url(http://169.254.170.2) /v2/x authorization=from-env"],
        },
        Case {
            name: "container on a host that may not see the token",
            vars: vec![("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://example.com/")],
            answers: vec![],
            want: Err(CredsError::Endpoint),
            asked: vec![],
        },
        Case {
            name: "instance role",
            vars: vec![],
            answers: vec![
                ok("t"),
                ok("node\n"),
                json("node-id", "2026-01-01T01:00:00Z"),
            ],
            want: got("node-id", true, Some(EXPIRES)),
            asked: metadata.to_vec(),
        },
        Case {
            name: "instance keys that are past their time are used a while longer",
            vars: vec![],
            answers: vec![ok("t"), ok("node"), json("node-id", "2025-01-01T00:00:00Z")],
            want: got("node-id", true, Some(1_767_225_600 + 600)),
            asked: metadata.to_vec(),
        },
    ];
    for case in cases {
        let world = world(&case.vars, case.answers);
        assert_eq!(
            load(&default_chain(&world.context)),
            case.want,
            "{}",
            case.name
        );
        assert_eq!(world.asked(), case.asked, "{}", case.name);
    }
}

#[test]
fn failures_are_retried_when_sending_again_can_help() {
    let refusal = |status, code: &str| {
        Some((
            status,
            format!("<ErrorResponse><Error><Code>{code}</Code></Error></ErrorResponse>"),
        ))
    };
    let good = || sts("AssumeRoleWithWebIdentity", "web-id");
    let web = |id: &str| got(id, true, Some(EXPIRES));
    let denied = |status, code: &str| Err(CredsError::Refused(status, Some(code.to_owned())));
    for (name, answers, want, requests) in [
        (
            "5xx then keys",
            vec![refusal(503, "x"), good()],
            web("web-id"),
            2,
        ),
        (
            "throttled",
            vec![refusal(400, "Throttling"), good()],
            web("web-id"),
            2,
        ),
        (
            "unreachable",
            vec![None, None, None],
            Err(CredsError::Transport(Cause::Dns)),
            3,
        ),
        (
            "three 500s",
            vec![refusal(500, "a"), refusal(500, "a"), refusal(500, "Last")],
            denied(500, "Last"),
            3,
        ),
        (
            "refused for good",
            vec![refusal(403, "AccessDenied")],
            denied(403, "AccessDenied"),
            1,
        ),
        (
            "a code that is not a word",
            vec![refusal(400, "a b")],
            Err(CredsError::Refused(400, None)),
            1,
        ),
        ("not xml", vec![ok("<")], Err(CredsError::Answer), 1),
        (
            "no credentials",
            vec![ok("<a/>")],
            Err(CredsError::Answer),
            1,
        ),
    ] {
        let world = world(&[], answers);
        let source = WebIdentity::new(
            world.context.clone(),
            "arn:role".to_owned(),
            "/token".to_owned(),
            Some("pod".to_owned()),
            None,
        );
        assert_eq!(load(&source), want, "{name}");
        assert_eq!(world.asked().len(), requests, "{name}");
    }
}

#[test]
fn answers_of_the_metadata_services_that_hold_no_keys_are_refused() {
    for (name, body) in [
        ("not json", "x"),
        (
            "a failure code",
            r#"{"Code":"AssumeRoleUnauthorizedAccess"}"#,
        ),
        ("no keys", "{}"),
        (
            "bad time",
            r#"{"AccessKeyId":"a","SecretAccessKey":"b","Token":"c","Expiration":"soon"}"#,
        ),
    ] {
        let world = world(
            &[("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://[::1]:80/")],
            vec![ok(body)],
        );
        assert_eq!(
            load(&default_chain(&world.context)),
            Err(CredsError::Answer),
            "{name}"
        );
    }
}

#[test]
fn a_role_is_assumed_with_the_keys_of_the_base_and_an_endpoint_of_the_configuration() {
    let world = world(
        &[("AWS_ENDPOINT_URL_STS", "http://unused")],
        vec![sts("AssumeRole", "role-id")],
    );
    let base = Credentials::new("base-id", &decoded(SIGNING_B64), None, None).expect("keys");
    let source = AssumeRole::new(
        world.context.clone(),
        Arc::new(Static(base)),
        "arn:role".to_owned(),
    )
    .with(
        None,
        Some("outside".to_owned()),
        Some("http://127.0.0.1:9/sts".to_owned()),
    );
    assert_eq!(load(&source), got("role-id", true, Some(EXPIRES)));
    assert_eq!(
        world.asked(),
        ["POST Url(http://127.0.0.1:9) /sts authorization=AWS4-HMAC-SHA256 Credential=base-id \
          Action=AssumeRole&ExternalId=outside&RoleArn=arn%3Arole&RoleSessionName=semaffore&Version=2011-06-15"]
    );
}

/// Hands out keys that live for an hour, and counts how often it is asked.
struct Counting(AtomicUsize, Result<Option<i64>, CredsError>);

impl Provide for Counting {
    fn load(&self) -> ProvideFuture<'_> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            sr_rt::yield_now().await;
            let expires = self
                .1
                .clone()?
                .map(|s| Timestamp::from_second(s).expect("time"));
            Credentials::new("counted", &decoded(SIGNING_B64), None, expires)
        })
    }
}

#[test]
fn a_cache_loads_again_shortly_before_the_expiry() {
    // the SDK's buffer is 10 s, of which the random part takes off up to half
    for (name, expires, jitter, fresh_for) in [
        ("an hour", Some(EXPIRES), 0.0, 3590),
        ("an hour, most spread", Some(EXPIRES), 1.0, 3595),
        ("no expiry", None, 0.0, 890),
    ] {
        let mut world = world(&[], vec![]);
        world.context.jitter = Arc::new(move || jitter);
        let source = Arc::new(Counting(AtomicUsize::new(0), Ok(expires)));
        let cache = Cached::new(source.clone(), world.context.clone());
        let loads = || {
            load(&cache).expect(name);
            source.0.load(Ordering::SeqCst)
        };
        assert_eq!(loads(), 1, "{name}");
        world.timer.advance(Duration::from_secs(fresh_for - 1));
        assert_eq!(loads(), 1, "{name}");
        world.timer.advance(Duration::from_secs(1));
        assert_eq!(loads(), 2, "{name}");
    }
}

#[test]
fn callers_at_once_wait_for_one_load() {
    let world = world(&[], vec![]);
    let source = Arc::new(Counting(AtomicUsize::new(0), Ok(None)));
    let cache = Cached::new(source.clone(), world.context.clone());
    let all = block_on(sr_rt::join_all(
        (0..20).map(|_| cache.load()).collect::<Vec<_>>(),
    ));
    assert_eq!(all.iter().filter(|one| one.is_ok()).count(), 20);
    assert_eq!(source.0.load(Ordering::SeqCst), 1);
}

#[test]
fn a_failed_load_is_not_kept() {
    let world = world(&[], vec![]);
    let source = Arc::new(Counting(AtomicUsize::new(0), Err(CredsError::Answer)));
    let cache = Cached::new(source.clone(), world.context.clone());
    for _ in 0..2 {
        assert_eq!(load(&cache), Err(CredsError::Answer));
    }
    assert_eq!(source.0.load(Ordering::SeqCst), 2);
}

/// Never answers.
struct Stuck;

impl Provide for Stuck {
    fn load(&self) -> ProvideFuture<'_> {
        Box::pin(std::future::pending())
    }
}

#[test]
fn a_load_that_does_not_end_is_cut_off() {
    let world = world(&[], vec![]);
    let cache = Cached::new(Arc::new(Stuck), world.context.clone());
    let timer = world.timer.clone();
    let mover = std::thread::spawn(move || {
        timer.wait_for_sleepers(1);
        timer.advance(Duration::from_secs(5));
    });
    assert_eq!(load(&cache), Err(CredsError::Timeout));
    mover.join().expect("mover");
}

#[test]
fn the_machine_edges_read_files_time_and_region() {
    let runtime = sr_rt::Runtime::new(1).expect("runtime");
    let files = RuntimeFiles(runtime.handle());
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml").to_owned();
    let text = runtime.block_on(files.read(manifest)).expect("read");
    assert!(text.contains("sr-awscreds"));
    let missing = runtime.block_on(files.read("/nonexistent/x".to_owned()));
    assert_eq!(missing, Err(CredsError::TokenFile));
    assert!(SystemClock.now().unix_seconds() > 1_767_000_000);
    let second = [("AWS_DEFAULT_REGION", "b")];
    assert_eq!(
        region(world(&second, vec![]).context.env.as_ref()),
        Some("b".to_owned())
    );
    let both = [("AWS_REGION", "a"), ("AWS_DEFAULT_REGION", "b")];
    assert_eq!(
        region(world(&both, vec![]).context.env.as_ref()),
        Some("a".to_owned())
    );
    assert_eq!(
        load(&Chain::new(Vec::new())),
        Err(CredsError::NotConfigured)
    );
}

#[test]
fn nothing_printed_holds_a_key() {
    let signing = decoded(SIGNING_B64);
    let session = decoded(SESSION_B64);
    let credentials = Credentials::new("an-id", &signing, Some(&session), None).expect("keys");
    let world = world(&[], vec![]);
    let printed = format!(
        "{credentials:?} {:?} {:?}",
        Static(credentials.clone()),
        world.context
    );
    assert!(
        !printed.contains(&signing) && !printed.contains(&session),
        "{printed}"
    );
    for error in [
        CredsError::NotConfigured,
        CredsError::TokenFile,
        CredsError::Endpoint,
        CredsError::Request,
        CredsError::Transport(Cause::Dns),
        CredsError::Refused(403, Some("AccessDenied".to_owned())),
        CredsError::Refused(500, None),
        CredsError::Answer,
        CredsError::Timeout,
    ] {
        assert!(!error.to_string().is_empty());
    }
}
