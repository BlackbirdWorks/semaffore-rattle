#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

//! The rows of the SDK's `StaticStabilityCache`: refresh windows, static stability, terminal errors.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sr_awscreds::{
    Cached, Container, Context, CredsError, Environment, Files, Imds, Provide, ReadFuture,
    WallClock, WebIdentity,
};
use sr_http1::HeaderMap;
use sr_httpclient::{Cause, HttpError, HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_log::{Capture, Format, Level, Logger};
use sr_rt::{block_on, ManualTimer, Runtime, Timer};
use sr_time::Timestamp;

const SIGNING_B64: &str = "c2lnbmluZy13b3Jk";
const START: i64 = 1_767_225_600;
const WARNING: &str = "credential refresh failed";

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

struct Disk;

impl Files for Disk {
    fn read(&self, _path: String) -> ReadFuture<'_> {
        Box::pin(async { Ok("a.b.c".to_owned()) })
    }
}

#[derive(Clone)]
enum Answer {
    Keys(i64),
    Status(u16, &'static str),
    Down,
}

/// Answers each request for keys with the next answer, the last one for ever.
struct Agent {
    answers: Mutex<VecDeque<Answer>>,
    asked: AtomicUsize,
}

impl Agent {
    fn set(&self, answer: Answer) {
        *self.answers.lock().expect("answers") = VecDeque::from([answer]);
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }

    fn next(&self) -> Answer {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let mut answers = self.answers.lock().expect("answers");
        if answers.len() > 1 {
            answers.pop_front().expect("answer")
        } else {
            answers.front().cloned().expect("answer")
        }
    }
}

fn stamp(seconds: i64) -> String {
    Timestamp::from_second(seconds).expect("time").to_string()
}

impl HttpSend for Agent {
    fn send(&self, request: HttpRequest, _deadline: Instant) -> SendFuture<'_> {
        let target = request.url.target().to_owned();
        let sts = request.url.host().starts_with("sts.");
        // the token and the role name of the instance are not the thing under test
        let fixed = if target == "/latest/api/token" {
            Some("token")
        } else if target == "/latest/meta-data/iam/security-credentials/" {
            Some("role")
        } else {
            None
        };
        let answer = fixed.map_or_else(
            || match self.next() {
                Answer::Keys(until) if sts => Some((
                    200,
                    format!(
                        "<R><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>id</AccessKeyId>\
                         <SecretAccessKey>{0}</SecretAccessKey><SessionToken>{0}</SessionToken><Expiration>{1}\
                         </Expiration></Credentials></AssumeRoleWithWebIdentityResult></R>",
                        decoded(),
                        stamp(until)
                    ),
                )),
                Answer::Keys(until) => Some((
                    200,
                    format!(
                        "{{\"AccessKeyId\":\"id\",\"SecretAccessKey\":\"{0}\",\"Token\":\"{0}\",\
                         \"Expiration\":\"{1}\"}}",
                        decoded(),
                        stamp(until)
                    ),
                )),
                Answer::Status(status, code) => Some((
                    status,
                    format!("<ErrorResponse><Error><Code>{code}</Code></Error></ErrorResponse>"),
                )),
                Answer::Down => None,
            },
            |text| Some((200, text.to_owned())),
        );
        Box::pin(async move {
            sr_rt::yield_now().await;
            answer
                .map(|(status, body)| HttpResponse {
                    status,
                    headers: HeaderMap::new(),
                    body: body.into_bytes(),
                })
                .ok_or_else(|| HttpError::new(Cause::Dns))
        })
    }
}

struct Clock(Arc<ManualTimer>, Instant);

impl WallClock for Clock {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(START)
            .expect("time")
            .checked_add(self.0.now() - self.1)
            .expect("time")
    }
}

#[derive(Debug, Clone, Copy)]
enum Source {
    Imds,
    Container,
    Web,
}

struct World {
    timer: Arc<ManualTimer>,
    agent: Arc<Agent>,
    lines: Capture,
    cache: Cached,
}

impl World {
    fn new(source: Source, answer: Answer) -> Self {
        let timer = Arc::new(ManualTimer::new());
        let agent = Arc::new(Agent {
            answers: Mutex::new(VecDeque::from([answer])),
            asked: AtomicUsize::new(0),
        });
        let lines = Capture::default();
        let vars = [
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1/c"),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/token"),
            ("AWS_ROLE_ARN", "arn:role"),
        ];
        let context = Context {
            env: Arc::new(Vars(
                vars.iter()
                    .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
                    .collect(),
            )),
            files: Arc::new(Disk),
            http: agent.clone(),
            timer: timer.clone(),
            clock: Arc::new(Clock(timer.clone(), timer.now())),
            jitter: Arc::new(|| 0.0),
            region: "eu-west-1".to_owned(),
        };
        let provider: Arc<dyn Provide> = match source {
            Source::Imds => Arc::new(Imds::new(context.clone())),
            Source::Container => Arc::new(Container(context.clone())),
            Source::Web => Arc::new(WebIdentity::from_environment(context.clone())),
        };
        Self {
            timer,
            agent,
            lines: lines.clone(),
            cache: Cached::new(provider, context).with_log(&Logger::new(
                Format::Text,
                Level::Warn,
                Arc::new(lines.clone()),
            )),
        }
    }

    /// The expiry of what is served, or the failure.
    fn load(&self) -> Result<Option<i64>, CredsError> {
        // retries of a failing source wait on the timer; jitter 0 makes each wait zero
        block_on(self.cache.load()).map(|c| c.expires.map(Timestamp::unix_seconds))
    }

    fn to(&self, seconds: i64) {
        self.timer.advance(Duration::from_secs(
            u64::try_from(seconds).expect("forward"),
        ));
    }
}

const ALL: [Source; 3] = [Source::Imds, Source::Container, Source::Web];
const HOUR: i64 = START + 3600;

#[test]
fn keys_are_loaded_again_in_the_window_before_their_end() {
    // a lifetime under 90 minutes is refreshed 15 minutes early, under 20 minutes 5, over 90 minutes 60
    for (name, life, fresh_for) in [
        ("an hour", 3600, 2700),
        ("a quarter hour", 900, 600),
        ("six hours", 21_600, 18_000),
    ] {
        for source in ALL {
            let world = World::new(source, Answer::Keys(START + life));
            world.load().expect(name);
            world.to(fresh_for - 1);
            world.load().expect(name);
            assert_eq!(world.agent.asked(), 1, "{name} {source:?}");
            world.to(1);
            world.load().expect(name);
            assert_eq!(world.agent.asked(), 2, "{name} {source:?}");
        }
    }
}

#[test]
fn a_source_that_fails_leaves_the_cached_keys_in_use_past_their_end() {
    for (name, failure, sends) in [
        ("unreachable", Answer::Down, true),
        ("error status", Answer::Status(500, "x"), true),
        ("access denied", Answer::Status(403, "AccessDenied"), false),
    ] {
        for source in ALL {
            // STS denying is terminal: see the next test
            if !sends && matches!(source, Source::Web) {
                continue;
            }
            let world = World::new(source, Answer::Keys(HOUR));
            world.load().expect(name);
            world.agent.set(failure.clone());
            // advisory, with keys still valid
            world.to(2700);
            assert_eq!(world.load(), Ok(Some(HOUR)), "{name} {source:?}");
            assert_eq!(world.lines.lines_with(WARNING), 1, "{name} {source:?}");
            let asked = world.agent.asked();
            // inside the backoff of 60 s nothing is asked and nothing is said
            world.to(59);
            assert_eq!(world.load(), Ok(Some(HOUR)), "{name} {source:?}");
            assert_eq!(world.agent.asked(), asked, "{name} {source:?}");
            assert_eq!(world.lines.lines_with(WARNING), 1, "{name} {source:?}");
            // long past the end
            world.to(7200);
            assert_eq!(world.load(), Ok(Some(HOUR)), "{name} {source:?}");
            assert!(world.agent.asked() > asked, "{name} {source:?}");
            assert_eq!(world.lines.lines_with(WARNING), 2, "{name} {source:?}");
            // and back
            world.agent.set(Answer::Keys(START + 90_000));
            world.to(60);
            assert_eq!(world.load(), Ok(Some(START + 90_000)), "{name} {source:?}");
        }
    }
}

#[test]
fn a_refusal_of_the_token_service_is_raised_and_kept_for_a_second() {
    for code in ["AccessDenied", "InvalidIdentityToken", "IDPRejectedClaim"] {
        let world = World::new(Source::Web, Answer::Keys(HOUR));
        world.load().expect(code);
        world.agent.set(Answer::Status(403, code));
        world.to(2700);
        let denied = Err(CredsError::Refused(403, Some(code.to_owned())));
        assert_eq!(world.load(), denied, "{code}");
        assert_eq!(world.load(), denied, "{code}");
        assert_eq!(world.agent.asked(), 2, "{code}");
        world.to(1);
        assert_eq!(world.load(), denied, "{code}");
        assert_eq!(world.agent.asked(), 3, "{code}");
    }
}

#[test]
fn an_instance_that_hands_out_expired_keys_is_taken_at_its_word_once() {
    let world = World::new(Source::Imds, Answer::Keys(START - 1));
    assert_eq!(world.load(), Ok(Some(START - 1)));
    assert_eq!(world.load(), Ok(Some(START - 1)));
    assert_eq!(world.agent.asked(), 2);
    assert_eq!(world.load(), Ok(Some(START - 1)));
    assert_eq!(world.agent.asked(), 2);
    assert_eq!(world.lines.lines_with(WARNING), 1);
}

#[test]
fn rejected_keys_are_loaded_again_and_kept_while_the_source_is_down() {
    let world = World::new(Source::Container, Answer::Keys(HOUR));
    let used = block_on(world.cache.load()).expect("keys");
    world.agent.set(Answer::Down);
    world.cache.invalidate(&used);
    assert_eq!(world.load(), Ok(Some(HOUR)));
    assert_eq!(world.lines.lines_with(WARNING), 1);
    // the same key id again is no new key
    world.agent.set(Answer::Keys(START + 90_000));
    world.to(60);
    assert_eq!(world.load(), Ok(Some(HOUR)));
}

#[test]
fn a_thousand_callers_during_a_refresh_make_one_call() {
    let runtime = Runtime::new(4).expect("runtime");
    let world = Arc::new(World::new(Source::Container, Answer::Keys(HOUR)));
    world.load().expect("first");
    // past the point from which callers wait
    world.to(3550);
    world.agent.set(Answer::Keys(START + 90_000));
    let calls: Vec<_> = (0..1000)
        .map(|_| {
            let world = world.clone();
            runtime.spawn(async move { world.cache.load().await.map(|c| c.expires) })
        })
        .collect();
    runtime.block_on(async {
        for call in calls {
            call.await.expect("joined").expect("keys");
        }
    });
    assert_eq!(world.agent.asked(), 2);
    assert_eq!(runtime.alive_tasks(), 0);
    assert_eq!(runtime.handle().registered_fds(), 0);
}

/// Never answers.
struct Stuck(AtomicUsize);

impl Provide for Stuck {
    fn load(&self) -> sr_awscreds::ProvideFuture<'_> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::pending())
    }
}

#[test]
fn a_caller_that_leaves_drops_the_load_and_leaves_no_task() {
    let runtime = Runtime::new(2).expect("runtime");
    let world = World::new(Source::Container, Answer::Keys(HOUR));
    let context = Context {
        env: Arc::new(Vars(BTreeMap::new())),
        files: Arc::new(Disk),
        http: world.agent.clone(),
        timer: world.timer.clone(),
        clock: Arc::new(Clock(world.timer.clone(), world.timer.now())),
        jitter: Arc::new(|| 0.0),
        region: String::new(),
    };
    let source = Arc::new(Stuck(AtomicUsize::new(0)));
    let cache = Arc::new(Cached::new(source.clone(), context));
    for round in 1..=2 {
        let task = runtime.spawn({
            let cache = cache.clone();
            async move { cache.load().await.map(|c| c.expires) }
        });
        world.timer.wait_for_sleepers(1);
        task.abort();
        assert!(runtime.block_on(task).is_err());
        assert_eq!(source.0.load(Ordering::SeqCst), round);
    }
    assert_eq!(runtime.alive_tasks(), 0);
    assert_eq!(runtime.handle().registered_fds(), 0);
}
