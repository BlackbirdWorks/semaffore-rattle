//! The shared profile in the default chain (`aws-config` 1.15.0 `profile/credentials`) and the kept `IMDSv2` token
//! (`imds/client/token.rs`).
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sr_awscreds::{
    default_chain, unsupported_profile, Context, CredsError, Environment, Files, Imds, Provide,
    ReadFuture, SystemClock,
};
use sr_http1::HeaderMap;
use sr_httpclient::{Cause, HttpError, HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_rt::{block_on, ManualTimer};

struct Map(BTreeMap<String, String>);

impl Environment for Map {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

impl Files for Map {
    fn read(&self, path: String) -> ReadFuture<'_> {
        let found = self.0.get(&path).cloned().ok_or(CredsError::TokenFile);
        Box::pin(async move { found })
    }
}

/// Answers in turn and keeps the method and path asked; none left is a refused connection.
#[derive(Default)]
struct Script {
    answers: Mutex<VecDeque<(u16, &'static str)>>,
    asked: Mutex<Vec<String>>,
}

impl HttpSend for Script {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        self.asked.lock().expect("asked").push(format!(
            "{} {}",
            request.method.name(),
            request.url.target()
        ));
        let next = self.answers.lock().expect("answers").pop_front();
        Box::pin(async move {
            next.map(|(status, body)| HttpResponse {
                status,
                headers: HeaderMap::new(),
                body: body.as_bytes().to_vec(),
            })
            .ok_or_else(|| HttpError::new(Cause::Dns))
        })
    }
}

fn map(pairs: &[(&str, &str)]) -> Arc<Map> {
    Arc::new(Map(pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()))
}

fn context(
    vars: &[(&str, &str)],
    files: &[(&str, &str)],
    script: &Arc<Script>,
) -> (Context, Arc<ManualTimer>) {
    let timer = Arc::new(ManualTimer::new());
    let context = Context {
        env: map(vars),
        files: map(files),
        http: Arc::<Script>::clone(script),
        timer: timer.clone(),
        clock: Arc::new(SystemClock),
        jitter: Arc::new(|| 0.0),
        region: "eu-west-1".to_owned(),
    };
    (context, timer)
}

const HOME: (&str, &str) = ("HOME", "/home/u");
const CONFIG: &str = "/home/u/.aws/config";
const CREDENTIALS: &str = "/home/u/.aws/credentials";

#[test]
fn a_profile_that_gives_credentials_is_named() {
    type Pairs<'a> = &'a [(&'a str, &'a str)];
    let cases: [(&str, Pairs<'_>, Pairs<'_>, Option<&str>); 14] = [
        ("no files", &[HOME], &[], None),
        (
            "no home",
            &[],
            &[(CREDENTIALS, "[default]\nrole_arn = x\n")],
            None,
        ),
        (
            "a profile with a region only",
            &[HOME],
            &[(CONFIG, "[default]\nregion = eu-west-1\n")],
            None,
        ),
        (
            "static keys",
            &[HOME],
            &[(CREDENTIALS, "[default]\naws_access_key_id = a\n")],
            Some("aws_access_key_id"),
        ),
        (
            "a role",
            &[HOME],
            &[(CONFIG, "[default]\nrole_arn = x\nsource_profile = other\n")],
            Some("role_arn"),
        ),
        (
            "a process",
            &[HOME],
            &[(
                CONFIG,
                "[default]\n  # comment\ncredential_process=/bin/x\n",
            )],
            Some("credential_process"),
        ),
        (
            "sso",
            &[HOME],
            &[(CONFIG, "[default]\nsso_session = s\n")],
            Some("sso_session"),
        ),
        (
            "a console login",
            &[HOME],
            &[(CONFIG, "[default]\nlogin_session = s\n")],
            Some("login_session"),
        ),
        (
            "a named profile of the config file",
            &[HOME, ("AWS_PROFILE", "dev")],
            &[(
                CONFIG,
                "[default]\n[profile dev]\nweb_identity_token_file = /t\n",
            )],
            Some("web_identity_token_file"),
        ),
        (
            "another profile than the selected one",
            &[HOME, ("AWS_PROFILE", "dev")],
            &[(CONFIG, "[default]\nrole_arn = x\n[profile dev]\n")],
            None,
        ),
        (
            "a selected profile that is not there",
            &[HOME, ("AWS_PROFILE", "none")],
            &[(CONFIG, "[default]\nrole_arn = x\n")],
            None,
        ),
        (
            "files named by the environment",
            &[
                ("AWS_CONFIG_FILE", "/c"),
                ("AWS_SHARED_CREDENTIALS_FILE", "/k"),
            ],
            &[("/k", "[default]\ncredential_source = Environment\n")],
            Some("credential_source"),
        ),
        (
            "an indented line is a sub setting",
            &[HOME],
            &[(CONFIG, "[default]\ns3 =\n  role_arn = x\n")],
            None,
        ),
        (
            "environment keys come first",
            &[
                HOME,
                ("AWS_ACCESS_KEY_ID", "a"),
                ("AWS_SECRET_ACCESS_KEY", "b"),
            ],
            &[(CREDENTIALS, "[default]\naws_access_key_id = a\n")],
            None,
        ),
    ];
    for (name, vars, files, want) in cases {
        let script = Arc::new(Script::default());
        let (context, _) = context(vars, files, &script);
        assert_eq!(block_on(unsupported_profile(&context)), want, "{name}");
    }
}

#[test]
fn the_chain_stops_at_a_profile_it_cannot_use() {
    let script = Arc::new(Script::default());
    let (context, _) = context(
        &[HOME],
        &[(CONFIG, "[default]\ncredential_process = x\n")],
        &script,
    );
    let got = block_on(default_chain(&context).load()).map(drop);
    assert_eq!(got, Err(CredsError::Profile("credential_process")));
    assert_eq!(script.asked.lock().expect("asked").len(), 0);
}

const PUT: &str = "PUT /latest/api/token";
const ROLES: &str = "GET /latest/meta-data/iam/security-credentials/";
const ROLE: &str = "GET /latest/meta-data/iam/security-credentials/r";
const KEYS: &str = "{\"AccessKeyId\":\"id\",\"SecretAccessKey\":\"word\",\"Token\":\"t\",\
                    \"Expiration\":\"2099-01-01T00:00:00Z\"}";

#[test]
fn the_instance_token_is_kept_until_two_minutes_before_its_end() {
    let script = Arc::new(Script::default());
    script.answers.lock().expect("answers").extend([
        (200, "first"),
        (200, "r"),
        (200, KEYS),
        (200, "r"),
        (200, KEYS),
        (200, "second"),
        (200, "r"),
        (200, KEYS),
    ]);
    let (context, timer) = context(&[], &[], &script);
    let imds = Imds::new(context);
    block_on(imds.load()).expect("first");
    timer.advance(Duration::from_secs(21_600 - 121));
    block_on(imds.load()).expect("kept");
    timer.advance(Duration::from_secs(1));
    block_on(imds.load()).expect("renewed");
    assert_eq!(
        *script.asked.lock().expect("asked"),
        [PUT, ROLES, ROLE, ROLES, ROLE, PUT, ROLES, ROLE]
    );
}

#[test]
fn an_instance_token_that_is_refused_is_asked_again() {
    let script = Arc::new(Script::default());
    script.answers.lock().expect("answers").extend([
        (200, "first"),
        (401, ""),
        (200, "second"),
        (200, "r"),
        (200, KEYS),
    ]);
    let (context, _) = context(&[], &[], &script);
    block_on(Imds::new(context).load()).expect("loaded");
    assert_eq!(
        *script.asked.lock().expect("asked"),
        [PUT, ROLES, PUT, ROLES, ROLE]
    );
}

#[test]
fn every_failure_has_its_text() {
    let cases = [
        (CredsError::NotConfigured, "no credentials are configured"),
        (
            CredsError::Profile("role_arn"),
            "the shared profile gives credentials by `role_arn`, which is not supported",
        ),
        (CredsError::TokenFile, "the token file cannot be read"),
        (
            CredsError::Endpoint,
            "the credentials endpoint is not allowed",
        ),
        (
            CredsError::Request,
            "the credentials request cannot be built",
        ),
        (
            CredsError::Transport(Cause::Dns),
            "the credentials service cannot be reached",
        ),
        (
            CredsError::Refused(403, None),
            "the credentials service answered status 403",
        ),
        (
            CredsError::Refused(403, Some("AccessDenied".to_owned())),
            "the credentials service answered status 403 (AccessDenied)",
        ),
        (CredsError::Answer, "the answer holds no credentials"),
        (CredsError::Timeout, "loading the credentials timed out"),
    ];
    for (error, want) in cases {
        assert_eq!(error.to_string(), want);
    }
}
