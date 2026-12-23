//! One HTTP/1.1 connection, with the deadlines of `net/http` (`Guarded` and `within` of semaffore's `listen.rs`).

use std::future::{pending, Future};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use sr_core::source::BoxFuture;
use sr_http1::{
    BodyLength, Event, HeaderMap, Limits as Caps, RequestHead, RequestParser, Response as Writer,
    Version as Wire,
};
use sr_log::Value;
use sr_rt::{race2, race3, Notify, Race2, Race3};
use sr_time::Timestamp;

use crate::listen::Conn;
use crate::service::{Body, BodyError, Head, Request, Response, Version};

/// The largest head: Go reads `MaxHeaderBytes` (1 MiB) and 4 KiB of slop before it answers 431.
const MAX_HEADER_BUF: usize = (1 << 20) + 4096;
const READ_CHUNK: usize = 8 * 1024;
/// Pipelined bytes kept while a request is answered; more wait in the kernel.
const MAX_AHEAD: usize = 64 * 1024;

/// Bytes read and not yet parsed.
#[derive(Default)]
struct Input {
    bytes: Vec<u8>,
    at: usize,
}

impl Input {
    fn rest(&self) -> &[u8] {
        self.bytes.get(self.at..).unwrap_or_default()
    }

    fn used(&mut self, count: usize) {
        self.at = self.at.saturating_add(count);
        if self.at >= self.bytes.len() {
            self.bytes.clear();
            self.at = 0;
        }
    }

    fn put(&mut self, more: &[u8]) {
        self.bytes.drain(..self.at.min(self.bytes.len()));
        self.at = 0;
        self.bytes.extend_from_slice(more);
    }
}

/// What the parser gave.
enum Step {
    Head(Box<RequestHead>),
    Data(Vec<u8>),
    End,
    More,
    Failed(Option<u16>),
}

fn step(parser: &mut RequestParser, input: &mut Input) -> Step {
    let (used, step) = match parser.feed(input.rest()) {
        Ok((used, event)) => (
            used,
            match event {
                Some(Event::Head(head)) => Step::Head(Box::new(head)),
                Some(Event::Data(data)) => Step::Data(data.to_vec()),
                Some(Event::End(_)) => Step::End,
                None => Step::More,
            },
        ),
        Err(error) => (0, Step::Failed(error.status())),
    };
    input.used(used);
    step
}

struct Incoming<'a> {
    conn: &'a Conn,
    parser: &'a mut RequestParser,
    input: &'a mut Input,
    wants_continue: bool,
    done: bool,
    failed: bool,
    ended: &'a Notify,
}

impl Incoming<'_> {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BodyError> {
        loop {
            if self.done {
                return Ok(None);
            }
            if self.failed {
                return Err(BodyError);
            }
            match step(self.parser, self.input) {
                Step::Data(data) => return Ok(Some(data)),
                Step::End => {
                    self.done = true;
                    self.ended.notify_one();
                }
                Step::More => self.fill().await,
                Step::Head(_) | Step::Failed(_) => self.failed = true,
            }
        }
    }

    async fn fill(&mut self) {
        if std::mem::take(&mut self.wants_continue) {
            let mut interim = Vec::new();
            sr_http1::write_continue(&mut interim);
            self.failed = self.conn.io.write_all(&interim).await.is_err();
        }
        let mut room = vec![0; READ_CHUNK];
        match self.conn.io.read(&mut room).await {
            Ok(0) | Err(_) => self.failed = true,
            Ok(length) => self.input.put(room.get(..length).unwrap_or_default()),
        }
    }
}

impl Body for Incoming<'_> {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        Box::pin(self.next())
    }
}

/// When the next head has to have come.
#[derive(Clone, Copy)]
enum Waiting {
    /// Between two requests, until the first byte.
    Idle(Instant),
    /// The headers, from the first byte (from the accept for the first request).
    Header { from: Instant, deadline: Instant },
}

impl Waiting {
    const fn deadline(self) -> Instant {
        match self {
            Self::Idle(deadline) | Self::Header { deadline, .. } => deadline,
        }
    }
}

fn after(now: Instant, wait: Duration) -> Instant {
    now.checked_add(wait).unwrap_or(now)
}

struct Reader {
    parser: RequestParser,
    input: Input,
    /// A request was answered: the connection is idle in the eyes of `hyper`, and a drain closes it.
    answered: bool,
}

impl Conn {
    pub(crate) async fn serve_h1(&self, seen: Vec<u8>, accepted: Instant) {
        let mut reader = Reader {
            parser: RequestParser::new(Caps::new(MAX_HEADER_BUF, u64::MAX)),
            input: Input::default(),
            answered: false,
        };
        reader.input.put(&seen);
        let mut waiting = Waiting::Header {
            from: accepted,
            deadline: after(accepted, self.limits.read_header),
        };
        while let Some((head, from)) = self.next_head(&mut reader, waiting).await {
            if !self.answer(&mut reader, &head, from).await {
                break;
            }
            reader.parser.reset();
            reader.answered = true;
            waiting = Waiting::Idle(after(self.timer.now(), self.limits.idle));
        }
        // bounded: a peer that does not read must not hold the close
        let _ = sr_rt::timeout(
            self.timer.as_ref(),
            self.limits.read_header,
            self.io.close(),
        )
        .await;
    }

    /// The next head and when its first byte came, none when the connection is to be closed.
    async fn next_head(
        &self,
        reader: &mut Reader,
        mut waiting: Waiting,
    ) -> Option<(Box<RequestHead>, Option<Instant>)> {
        let mut drained = self.drained.clone();
        loop {
            match step(&mut reader.parser, &mut reader.input) {
                Step::Head(head) => {
                    let from = match waiting {
                        Waiting::Header { from, .. } => Some(from),
                        Waiting::Idle(_) => None,
                    };
                    return Some((head, from));
                }
                Step::Failed(status) => {
                    self.refuse(status).await;
                    return None;
                }
                Step::Data(_) | Step::End => return None,
                Step::More => {}
            }
            let mut room = vec![0; READ_CHUNK];
            let stopped = async {
                if !reader.answered || drained.wait_for(|stop| *stop).await.is_err() {
                    pending::<()>().await;
                }
            };
            let read = race3(
                stopped,
                self.io.read(&mut room),
                self.timer.sleep_until(waiting.deadline()),
            )
            .await;
            let Race3::Second(Ok(length @ 1..)) = read else {
                return None;
            };
            reader.input.put(room.get(..length).unwrap_or_default());
            if let Waiting::Idle(_) = waiting {
                let now = self.timer.now();
                waiting = Waiting::Header {
                    from: now,
                    deadline: after(now, self.limits.read_header),
                };
                self.stats.resume();
            }
        }
    }

    /// Runs one request. True when the connection takes another.
    async fn answer(&self, reader: &mut Reader, head: &RequestHead, from: Option<Instant>) -> bool {
        let _running = self.stats.request();
        let started = self.timer.now();
        let spent = from.map_or(Duration::ZERO, |from| {
            started.saturating_duration_since(from)
        });
        let read_until = after(started, self.limits.read.saturating_sub(spent));
        let write_until = self.limits.write.map(|limit| after(started, limit));
        let ended = Notify::new();
        let mut body = Incoming {
            conn: self,
            parser: &mut reader.parser,
            input: &mut reader.input,
            wants_continue: head.expect_continue(),
            done: false,
            failed: false,
            ended: &ended,
        };
        // a request with no body has ended before anyone asks
        if head.framing() == sr_http1::Framing::Empty {
            body.done = matches!(step(body.parser, body.input), Step::End);
            ended.notify_one();
        }
        let complete = body.done;
        let done = std::sync::atomic::AtomicBool::new(complete);
        let mut ahead = Vec::new();
        let answered = {
            let request = Request {
                head: Head {
                    method: head.method().to_owned(),
                    target: head.target().to_owned(),
                    version: match head.version() {
                        Wire::Http10 => Version::Http10,
                        Wire::Http11 => Version::Http11,
                    },
                    authority: None,
                    headers: head.headers().clone(),
                    peer: self.peer,
                    no_delay: self.no_delay,
                },
                body: &mut Tracked {
                    inner: &mut body,
                    done: &done,
                },
            };
            let cut = race3(
                self.read_limit(read_until, &done),
                self.write_limit(write_until),
                self.gone(&ended, &done, &mut ahead),
            );
            match race2(self.service.call(request), cut).await {
                Race2::First(response) => Some(response),
                Race2::Second(_) => None,
            }
        };
        let Some(response) = answered else {
            return false;
        };
        let keep = head.keep_alive()
            && !*self.drained.borrow()
            && !response.headers.has_token("connection", "close");
        // as `hyper`: what is left of the body is not waited for
        while !body.done && !body.failed {
            match step(body.parser, body.input) {
                Step::Data(_) => {}
                Step::End => body.done = true,
                Step::Head(_) | Step::Failed(_) | Step::More => break,
            }
        }
        let complete = body.done;
        let out = self.encode(&response, head, keep);
        let Some(out) = out else {
            return false;
        };
        let sent = race2(self.io.write_all(&out), self.write_limit(write_until)).await;
        reader.input.put(&ahead);
        matches!(sent, Race2::First(Ok(()))) && keep && complete
    }

    async fn read_limit(&self, until: Instant, done: &std::sync::atomic::AtomicBool) {
        self.timer.sleep_until(until).await;
        if done.load(std::sync::atomic::Ordering::Acquire) {
            pending::<()>().await;
        }
    }

    fn write_limit(&self, until: Option<Instant>) -> impl Future<Output = ()> {
        let sleeping = until.map(|until| self.timer.sleep_until(until));
        async move {
            match sleeping {
                Some(sleeping) => sleeping.await,
                None => pending().await,
            }
        }
    }

    /// Ends when the client leaves while its request, read to the end, is answered. What it sends meanwhile is kept.
    async fn gone(
        &self,
        ended: &Notify,
        done: &std::sync::atomic::AtomicBool,
        ahead: &mut Vec<u8>,
    ) {
        while !done.load(std::sync::atomic::Ordering::Acquire) {
            ended.notified().await;
        }
        let mut room = vec![0; READ_CHUNK];
        while ahead.len() < MAX_AHEAD {
            match self.io.read(&mut room).await {
                Ok(0) | Err(_) => return,
                Ok(length) => ahead.extend_from_slice(room.get(..length).unwrap_or_default()),
            }
        }
        pending::<()>().await;
    }

    fn encode(&self, response: &Response, head: &RequestHead, keep: bool) -> Option<Vec<u8>> {
        let length = BodyLength::Known(u64::try_from(response.body.len()).ok()?);
        let date = http_date();
        let mut out = Vec::new();
        let is_head = head.method() == "HEAD";
        // a route names the place of the length among its headers; the writer makes the line itself
        let place = response
            .headers
            .iter()
            .position(|(name, _)| name.eq_ignore_ascii_case("content-length"));
        let mut rest = HeaderMap::new();
        if place.is_some() {
            for (name, value) in response.headers.iter() {
                if !name.eq_ignore_ascii_case("content-length") {
                    let _ = rest.append(name, value);
                }
            }
        }
        let headers = if place.is_some() {
            &rest
        } else {
            &response.headers
        };
        let written = Writer::new(response.status, headers, length)
            .to_request(head.version(), is_head)
            .keep_alive(keep)
            .date(&date)
            .write(&mut out);
        let ended = written.and_then(|mut body| {
            if let Some(place) = place {
                move_length(&mut out, place);
                if is_head && response.body.is_empty() {
                    name_empty_length(&mut out, response.status, place);
                }
            }
            if !is_head {
                body.data(&mut out, &response.body)?;
                body.finish(&mut out)?;
            }
            Ok(())
        });
        match ended {
            Ok(()) => Some(out),
            Err(error) => {
                self.log.debug(
                    "a connection ended with an error",
                    &[("error", Value::display(error))],
                );
                None
            }
        }
    }

    /// The answer to what is no request; `hyper` writes none for some faults.
    async fn refuse(&self, status: Option<u16>) {
        let Some(status) = status else {
            return;
        };
        let headers = HeaderMap::new();
        let date = http_date();
        let mut out = Vec::new();
        let written = Writer::new(status, &headers, BodyLength::Known(0))
            .keep_alive(false)
            .date(&date)
            .write(&mut out);
        if written.is_ok() {
            let _ = sr_rt::timeout(
                self.timer.as_ref(),
                self.limits.read_header,
                self.io.write_all(&out),
            )
            .await;
        }
    }
}

/// The body as the service sees it; says when it was read to the end.
struct Tracked<'a, 'b> {
    inner: &'a mut Incoming<'b>,
    done: &'a std::sync::atomic::AtomicBool,
}

impl Body for Tracked<'_, '_> {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        Box::pin(async move {
            let chunk = self.inner.next().await;
            if self.inner.done {
                self.done.store(true, std::sync::atomic::Ordering::Release);
                self.inner.ended.notify_one();
            }
            chunk
        })
    }
}

pub(crate) type SharedService = Arc<dyn crate::service::Service>;

pub(crate) fn http_date() -> String {
    Timestamp::from_system_time(SystemTime::now())
        .map(Timestamp::http_date)
        .unwrap_or_default()
}

/// Move the `content-length` line of a written head behind the first `place` header lines.
fn move_length(head: &mut [u8], place: usize) {
    // the offsets of the lines: the status line first, then one a header, then the empty line
    let starts: Vec<usize> = std::iter::once(0)
        .chain(
            head.windows(2)
                .enumerate()
                .filter(|(_, pair)| *pair == b"\r\n")
                .map(|(at, _)| at.saturating_add(2)),
        )
        .collect();
    let found = starts.iter().enumerate().skip(1).find(|(_, &at)| {
        head.get(at..)
            .is_some_and(|line| line.starts_with(b"content-length:"))
    });
    let Some((index, &from)) = found else {
        return;
    };
    let Some(&end) = starts.get(index.saturating_add(1)) else {
        return;
    };
    let Some(&to) = starts.get(place.saturating_add(1)) else {
        return;
    };
    if let Some(span) = head.get_mut(to.min(from)..end) {
        if to < from {
            span.rotate_right(end.saturating_sub(from));
        }
    }
}

/// The writer names no length of 0 for a `HEAD` request, where a route that names its place has it.
fn name_empty_length(head: &mut Vec<u8>, status: u16, place: usize) {
    const LINE: &[u8] = b"content-length: 0\r\n";
    let has = head.windows(LINE.len()).any(|part| part == LINE);
    if has || status == 204 || status == 304 {
        return;
    }
    // behind the status line and the headers ahead of the length
    let at = head
        .windows(2)
        .enumerate()
        .filter(|(_, pair)| *pair == b"\r\n")
        .nth(place)
        .map(|(at, _)| at.saturating_add(2));
    if let Some(at) = at {
        head.splice(at..at, LINE.iter().copied());
    }
}
