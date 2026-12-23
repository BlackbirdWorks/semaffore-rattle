//! A scripted `HttpSend` and a clock whose sleeps end at once and are recorded.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sr_httpclient::{Cause, HttpError, HttpRequest, HttpResponse, HttpSend, SendFuture};
use sr_rt::{BoxFuture, Timer};

pub enum Reply {
    Status(u16, Option<String>),
    Fails(Cause),
}

pub struct Skip {
    at: Mutex<Instant>,
    slept: Mutex<Vec<Duration>>,
}

impl Default for Skip {
    fn default() -> Self {
        Self {
            at: Mutex::new(Instant::now()),
            slept: Mutex::default(),
        }
    }
}

impl Skip {
    pub fn slept(&self) -> Vec<Duration> {
        self.slept.lock().unwrap().clone()
    }

    pub fn advance(&self, by: Duration) {
        *self.at.lock().unwrap() += by;
    }
}

impl Timer for Skip {
    fn now(&self) -> Instant {
        *self.at.lock().unwrap()
    }

    fn sleep_until(&self, deadline: Instant) -> BoxFuture<()> {
        let mut at = self.at.lock().unwrap();
        self.slept.lock().unwrap().push(deadline - *at);
        *at = deadline;
        Box::pin(std::future::ready(()))
    }
}

/// What one request looked like.
pub struct Seen {
    pub target: String,
    pub authority: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub within: Duration,
}

#[derive(Default)]
pub struct Script {
    pub replies: Mutex<VecDeque<Reply>>,
    pub seen: Mutex<Vec<Seen>>,
    pub timer: Arc<Skip>,
    /// How long each attempt takes on the clock.
    pub takes: Duration,
}

impl Script {
    pub fn new(replies: Vec<Reply>, takes: Duration) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            takes,
            ..Self::default()
        })
    }
}

impl HttpSend for Script {
    fn send(&self, request: HttpRequest, deadline: Instant) -> SendFuture<'_> {
        self.seen.lock().unwrap().push(Seen {
            target: request.url.target().to_owned(),
            authority: request.url.authority(),
            headers: request
                .headers
                .iter()
                .map(|(n, v)| (n.to_owned(), String::from_utf8_lossy(v).into_owned()))
                .collect(),
            body: request.body.0.clone(),
            within: deadline - self.timer.now(),
        });
        self.timer.advance(self.takes);
        let answer = match self.replies.lock().unwrap().pop_front().unwrap() {
            Reply::Status(status, retry_after) => {
                let mut response = HttpResponse {
                    status,
                    headers: Default::default(),
                    body: Vec::new(),
                };
                if let Some(value) = retry_after {
                    response.headers.append("retry-after", &value).unwrap();
                }
                Ok(response)
            }
            Reply::Fails(cause) => Err(HttpError::new(cause)),
        };
        Box::pin(std::future::ready(answer))
    }
}
