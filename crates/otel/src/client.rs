//! OTLP/HTTP protobuf export as `opentelemetry-otlp` 0.33.1 sends it: the same headers, and its retry policy (three
//! retries of a network error, 429, 502, 503 and 504, from 100 ms doubling to 1.6 s with up to 100 ms of jitter, a
//! `Retry-After` of at most 30 s, all within the export timeout).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use sr_httpclient::{HttpRequest, HttpSend, Method};
use sr_otlp::common::Resource;
use sr_otlp::env::Headers;
use sr_rt::{sleep, Timer};
use sr_time::Timestamp;

use crate::export::{encode, ExportFailed, ExportFuture, SpanData, SpanExport};
use crate::export_state::Observed;
use crate::userinfo::Target;

const USER_AGENT: &str = "OTel-OTLP-Exporter-Rust/0.33.1";
const MAX_RETRIES: u32 = 3;
const FIRST_DELAY: Duration = Duration::from_millis(100);
const MAX_DELAY: Duration = Duration::from_millis(1600);
const MAX_THROTTLE: Duration = Duration::from_secs(30);
const MAX_REQUEST: usize = 64 * 1024 * 1024;
const MAX_ANSWER: u64 = 4 * 1024 * 1024;

/// Where one signal is posted, and how.
pub(crate) struct Endpoint {
    /// `None`: the address cannot be requested, so every export fails.
    pub(crate) target: Option<Target>,
    pub(crate) headers: Headers,
    pub(crate) timeout: Duration,
}

pub(crate) struct Client {
    pub(crate) http: Arc<dyn HttpSend>,
    pub(crate) endpoint: Endpoint,
    pub(crate) timer: Arc<dyn Timer>,
    pub(crate) observed: Arc<Observed>,
}

enum Retry {
    No,
    Backoff,
    After(Duration),
}

impl Client {
    fn request(&self, body: &[u8]) -> Option<HttpRequest> {
        let target = self.endpoint.target.as_ref()?;
        let mut headers = BTreeMap::from([
            ("accept".to_owned(), "*/*".to_owned()),
            (
                "content-type".to_owned(),
                "application/x-protobuf".to_owned(),
            ),
            ("user-agent".to_owned(), USER_AGENT.to_owned()),
        ]);
        for (name, value) in self.endpoint.headers.iter() {
            headers.insert(name.to_ascii_lowercase(), value.to_owned());
        }
        let mut request = HttpRequest::new(Method::Post, target.url().clone(), MAX_ANSWER);
        for (name, value) in &headers {
            // a name or value that is no header is left out, as the SDK leaves it out
            let _refused = request.headers.append(name, value).is_err();
        }
        request.body.0 = body.to_vec();
        Some(request)
    }

    async fn attempt(&self, body: &[u8]) -> Result<(), Retry> {
        let Some(request) = self.request(body) else {
            return Err(Retry::No);
        };
        let now = self.timer.now();
        let deadline = now.checked_add(self.endpoint.timeout).unwrap_or(now);
        match self.http.send(request, deadline).await {
            Ok(response) => {
                self.observed.answered(response.status);
                let after = response
                    .headers
                    .get("retry-after")
                    .and_then(|v| std::str::from_utf8(v).ok())
                    .and_then(|v| retry_after(v, SystemTime::now()));
                match (response.status, after) {
                    (200..=299, _) => Ok(()),
                    (429 | 503, Some(after)) => Err(Retry::After(after.min(MAX_THROTTLE))),
                    (429 | 502 | 503 | 504, _) => Err(Retry::Backoff),
                    _ => Err(Retry::No),
                }
            }
            Err(error) => {
                self.observed.failed(&error);
                Err(Retry::Backoff)
            }
        }
    }

    pub(crate) async fn post(&self, body: Vec<u8>) -> Result<(), ExportFailed> {
        if body.len() > MAX_REQUEST {
            return Err(ExportFailed);
        }
        let started = self.timer.now();
        let (mut delay, mut cap) = (FIRST_DELAY, MAX_DELAY);
        let mut retries = 0;
        loop {
            let Err(retry) = self.attempt(&body).await else {
                return Ok(());
            };
            let elapsed = self.timer.now().saturating_duration_since(started);
            if retries >= MAX_RETRIES || elapsed >= self.endpoint.timeout {
                return Err(ExportFailed);
            }
            match retry {
                Retry::No => return Err(ExportFailed),
                Retry::Backoff => {}
                Retry::After(server) => {
                    if server > cap {
                        cap = MAX_THROTTLE;
                    }
                    delay = delay.max(server);
                }
            }
            retries = u32::saturating_add(retries, 1);
            let wait = delay.saturating_add(jitter()).min(cap);
            if wait >= self.endpoint.timeout.saturating_sub(elapsed) {
                return Err(ExportFailed);
            }
            sleep(&*self.timer, wait).await;
            delay = delay.saturating_mul(2).min(cap);
        }
    }
}

/// `Retry-After` as the SDK reads it: whole seconds, or an HTTP date in one of its three forms (the delay until then,
/// nothing for one that has passed).
fn retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    if let Ok(seconds) = value.trim().parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let at = http_date(value)?;
    let now = Timestamp::from_system_time(now).ok()?;
    let left = at.duration_since(now).unwrap_or_default();
    Some(Duration::from_secs(left.as_secs()))
}

/// The instant of an IMF-fixdate, an RFC 850 date or an `asctime` date whose weekday is the right one (`httpdate`).
fn http_date(text: &str) -> Option<Timestamp> {
    let words: Vec<&str> = text.split(' ').filter(|w| !w.is_empty()).collect();
    let (weekday, fixdate) = match words.as_slice() {
        [weekday, _, _, _, _, "GMT"] => (weekday.strip_suffix(',')?, text.to_owned()),
        [weekday, date, time, "GMT"] => {
            let weekday = weekday.strip_suffix(',')?;
            let mut parts = date.split('-');
            let (day, month, year) = (parts.next()?, parts.next()?, parts.next()?);
            if parts.next().is_some() || year.len() != 2 {
                return None;
            }
            let century = if year.parse::<u8>().ok()? < 70 {
                "20"
            } else {
                "19"
            };
            let short = weekday.get(..3)?;
            let fixdate = format!("{short}, {day} {month} {century}{year} {time} GMT");
            (weekday, fixdate)
        }
        [weekday, month, day, time, year] => {
            let pad = if day.len() == 1 { "0" } else { "" };
            (
                *weekday,
                format!("{weekday}, {pad}{day} {month} {year} {time} GMT"),
            )
        }
        _ => return None,
    };
    let at = Timestamp::parse_http_date(&fixdate).ok()?;
    let days = at.unix_nanos().div_euclid(86_400 * 1_000_000_000);
    // day 0 of Unix time was a Thursday
    let index = usize::try_from(days.saturating_add(3).rem_euclid(7)).ok()?;
    let name = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ]
    .get(index)?;
    (weekday == *name || Some(weekday) == name.get(..3)).then_some(at)
}

fn jitter() -> Duration {
    let mut byte = [0];
    let drawn = sr_sys::random(&mut byte).map_or(0, |()| u64::from(byte[0]));
    Duration::from_millis(drawn % 101)
}

pub(crate) struct OtlpSpanExporter {
    pub(crate) client: Client,
    pub(crate) resource: Resource,
}

impl SpanExport for OtlpSpanExporter {
    fn export(&self, batch: Vec<SpanData>) -> ExportFuture<'_> {
        Box::pin(async move { self.client.post(encode(&self.resource, &batch)).await })
    }
}
