//! One HTTP/2 connection over `sr-h2`, with the settings and bounds of semaffore's `hyper` server and the timers of `net/http`. One task
//! reads, writes and keeps the deadlines; each request runs in a task of its own that the connection owns and joins.

use std::collections::BTreeMap;
use std::future::{pending, Future};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sr_core::source::BoxFuture;
use sr_h2::{Connection, Event, Reason, RequestHead, SendError, MAX_CONCURRENT_STREAMS};
use sr_http1::HeaderMap;
use sr_log::Value;
use sr_rt::{race2, race3, AbortHandle, JoinSet, Notify, Race2, Race3};

use crate::h1::http_date;
use crate::listen::{Conn, Counted};
use crate::service::{Body, BodyError, Head, Request, Response, Version};

/// How long an idle connection stays after its `GOAWAY`.
const GOAWAY_TIMEOUT: Duration = Duration::from_secs(1);
/// `prefaceTimeout` and `firstSettingsTimeout` of the `http2` server of Go.
const PREFACE_TIMEOUT: Duration = Duration::from_secs(10);
const FIRST_SETTINGS_TIMEOUT: Duration = Duration::from_secs(2);
/// `DefaultMaxHeaderValueCount` of `net/http`.
const MAX_HEADER_VALUES: usize = 500;
const TOO_MANY_HEADERS: &str = "<h1>HTTP Error 431</h1><p>Request Header Field(s) Too Large</p>";
const READ_CHUNK: usize = 16 * 1024;
/// Request tasks not yet joined. A reset stream frees its place before its task is gone, so no more is read while
/// this many are left.
const MAX_TASKS: usize = 2 * MAX_CONCURRENT_STREAMS;

/// The part of a request body that arrived and that the service has not taken. Its size is bounded by the receive
/// window: the window opens again only for what was taken.
#[derive(Default)]
struct Inbox {
    bytes: Vec<u8>,
    ended: bool,
    /// The read limit passed before the body ended.
    failed: bool,
    released: usize,
    /// The client waits for `100 Continue`, not yet sent.
    expects: bool,
    /// The service has asked for the body.
    asked: bool,
}

struct Queue {
    inbox: Mutex<Inbox>,
    arrived: Notify,
}

impl Queue {
    fn with<R>(&self, work: impl FnOnce(&mut Inbox) -> R) -> R {
        work(&mut self.inbox.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

struct Incoming {
    queue: Arc<Queue>,
    /// Told when bytes were taken, so that the window is given back.
    taken: Arc<Notify>,
}

impl Body for Incoming {
    fn chunk(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, BodyError>> {
        Box::pin(async move {
            // the first read of an awaited body tells the connection to ask for it
            let ask = self
                .queue
                .with(|inbox| inbox.expects && !std::mem::replace(&mut inbox.asked, true));
            if ask {
                self.taken.notify_one();
            }
            loop {
                let found = self.queue.with(|inbox| {
                    if inbox.bytes.is_empty() {
                        if inbox.ended {
                            return Some(Ok(None));
                        }
                        return inbox.failed.then_some(Err(BodyError));
                    }
                    inbox.released = inbox.released.saturating_add(inbox.bytes.len());
                    Some(Ok(Some(std::mem::take(&mut inbox.bytes))))
                });
                if let Some(chunk) = found {
                    self.taken.notify_one();
                    return chunk;
                }
                self.queue.arrived.notified().await;
            }
        })
    }
}

/// How far the answer of a stream is.
enum Answer {
    /// The service runs.
    Running(AbortHandle),
    /// Body octets wait for a window.
    Sending { body: Vec<u8>, at: usize },
    /// All is handed to the connection, which has not written the end yet.
    Ending,
}

struct Stream {
    answer: Answer,
    /// None once nobody reads the body.
    queue: Option<Arc<Queue>>,
    /// The request has not ended.
    receiving: bool,
    head_only: bool,
    /// The write limit.
    until: Option<Instant>,
    /// The read limit: the end of the time to send the whole request.
    body_until: Option<Instant>,
    _request: Counted,
}

/// What the client still owes before the connection is in use.
enum Greeting {
    Preface { until: Instant },
    Settings { until: Instant },
    Done,
}

/// The protocol state and the streams of one connection.
struct Driver<'a> {
    conn: &'a Conn,
    h2: Connection,
    streams: BTreeMap<u32, Stream>,
    tasks: JoinSet<(u32, Response)>,
    taken: Arc<Notify>,
    greeting: Greeting,
    /// Since when there is no request; none while there is one.
    quiet_since: Option<Instant>,
    /// The idle limit passed and the `GOAWAY` is out.
    going: bool,
}

fn after(now: Instant, wait: Duration) -> Instant {
    now.checked_add(wait).unwrap_or(now)
}

/// Whether the request has more header values than `net/http` takes. Go counts the pseudo headers with them, and the
/// names a `trailer` header announces against a second limit of the same size.
fn too_many_values(head: &RequestHead) -> bool {
    let mut fields = 3_usize.saturating_add(usize::from(head.authority().is_some()));
    let mut announced = 0_usize;
    for (name, value) in head.headers().iter() {
        if name.eq_ignore_ascii_case("trailer") {
            announced = announced.saturating_add(value.split(|&byte| byte == b',').count());
        } else {
            fields = fields.saturating_add(1);
        }
    }
    fields > MAX_HEADER_VALUES || announced > MAX_HEADER_VALUES
}

/// Whether an `expect` field lists `100-continue`, as `net/http` reads it: other expectations are ignored over HTTP/2.
fn expects_continue(head: &RequestHead) -> bool {
    head.headers()
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("expect"))
        .any(|(_, value)| {
            value
                .split(|&byte| matches!(byte, b' ' | b',' | b'\t'))
                .any(|token| token.eq_ignore_ascii_case(b"100-continue"))
        })
}

/// The headers with a length as semaffore's server gives one: a route names its own among its headers, and otherwise one
/// is added, last, only for a body that is sent. As the `http2` server of Go, none for a status that has no body nor for a
/// `HEAD` answer of which nothing is known.
fn sized(mut headers: HeaderMap, status: u16, head_only: bool, body: &[u8]) -> HeaderMap {
    if !matches!(status, 100..=199 | 204 | 304) && !(head_only && body.is_empty()) {
        if !headers.contains("content-length") && !body.is_empty() {
            // digits are always taken
            let _ = headers.append("content-length", body.len().to_string());
        }
        return headers;
    }
    headers.remove("content-length");
    headers
}

fn headers_refused() -> Response {
    let mut headers = HeaderMap::new();
    // a fixed name and value are always taken
    let _ = headers.append("content-type", "text/html; charset=utf-8");
    Response {
        status: 431,
        headers,
        body: TOO_MANY_HEADERS.into(),
    }
}

impl Driver<'_> {
    /// Gives the connection what was read and takes its events.
    fn feed(&mut self, input: &mut Vec<u8>, now: Instant) {
        while !input.is_empty() && self.tasks.len() < MAX_TASKS {
            let fed = self.h2.feed(input);
            while let Some(event) = self.h2.poll_event() {
                self.event(event, now);
            }
            match fed {
                Ok(0) => return,
                Ok(used) => drop(input.drain(..used.min(input.len()))),
                Err(error) => {
                    self.ended_with(&error);
                    input.clear();
                }
            }
        }
    }

    fn ended_with(&self, error: &dyn std::fmt::Display) {
        self.conn.log.debug(
            "a connection ended with an error",
            &[("error", Value::display(error))],
        );
    }

    fn event(&mut self, event: Event, now: Instant) {
        match event {
            Event::Request {
                stream,
                head,
                end_stream,
            } => self.request(stream, &head, end_stream, now),
            Event::Data {
                stream,
                data,
                end_stream,
            } => self.received(stream, &data, end_stream),
            Event::Trailers { stream, .. } => self.received(stream, &[], true),
            Event::Reset { stream, .. } => self.remove(stream),
        }
    }

    fn request(&mut self, id: u32, head: &RequestHead, end_stream: bool, now: Instant) {
        let queue = Arc::new(Queue {
            inbox: Mutex::new(Inbox {
                ended: end_stream,
                expects: expects_continue(head),
                ..Inbox::default()
            }),
            arrived: Notify::new(),
        });
        let refused = too_many_values(head);
        let until = self.conn.limits.write.map(|limit| after(now, limit));
        let request = self.conn.stats.request();
        let answer = if refused {
            Answer::Ending
        } else {
            Answer::Running(self.spawn(id, head, Arc::clone(&queue)))
        };
        self.streams.insert(
            id,
            Stream {
                answer,
                queue: Some(queue),
                receiving: !end_stream,
                head_only: head.method() == "HEAD",
                until,
                body_until: (!end_stream).then(|| after(now, self.conn.limits.read)),
                _request: request,
            },
        );
        if refused {
            self.respond(id, headers_refused());
        }
    }

    fn spawn(&mut self, id: u32, head: &RequestHead, queue: Arc<Queue>) -> AbortHandle {
        let head = Head {
            method: head.method().to_owned(),
            target: head.path().to_owned(),
            version: Version::H2,
            authority: head.authority().map(str::to_owned),
            headers: head.headers().clone(),
            peer: self.conn.peer,
            no_delay: self.conn.no_delay,
        };
        let service = Arc::clone(&self.conn.service);
        let mut body = Incoming {
            queue,
            taken: Arc::clone(&self.taken),
        };
        let task = self.conn.stats.task();
        self.tasks.spawn(async move {
            let _task = task;
            let request = Request {
                head,
                body: &mut body,
            };
            (id, service.call(request).await)
        })
    }

    fn received(&mut self, id: u32, data: &[u8], end: bool) {
        let stream = self.streams.get_mut(&id);
        let queue = stream.and_then(|stream| {
            stream.receiving &= !end;
            stream.queue.as_ref()
        });
        let Some(queue) = queue else {
            self.h2.release_capacity(id, data.len());
            return;
        };
        queue.with(|inbox| {
            inbox.bytes.extend_from_slice(data);
            inbox.ended |= end;
        });
        queue.arrived.notify_one();
    }

    /// Hands the head of an answer to the connection; the body follows as the windows allow.
    fn respond(&mut self, id: u32, response: Response) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        let mut headers = response.headers;
        // the service gives no date, and the value is always taken; `hyper` puts it ahead of a length it adds itself
        let _ = headers.append("date", http_date());
        let headers = sized(headers, response.status, stream.head_only, &response.body);
        let done = stream.head_only || response.body.is_empty();
        stream.answer = if done {
            Answer::Ending
        } else {
            Answer::Sending {
                body: response.body,
                at: 0,
            }
        };
        stream.queue = None;
        let unfinished = stream.receiving;
        if let Err(error) = self.h2.send_response(id, response.status, &headers, done) {
            self.ended_with(&error);
            self.remove(id);
            return;
        }
        if unfinished {
            self.h2.abandon_request(id);
        }
    }

    fn remove(&mut self, id: u32) {
        let Some(stream) = self.streams.remove(&id) else {
            return;
        };
        if let Answer::Running(task) = stream.answer {
            task.abort();
        }
        // the idle time counts from the end of the last request, not from when the loop next looks
        self.quiet_since = self.streams.is_empty().then(|| self.conn.timer.now());
    }

    fn drop_streams(&mut self) {
        while let Some(&id) = self.streams.keys().next() {
            self.remove(id);
        }
    }

    /// Fails the bodies that did not end within the read limit, as `net/http` closes them: the service gets the error
    /// and its answer ends the stream.
    fn expire_bodies(&mut self, now: Instant) {
        for stream in self.streams.values_mut() {
            let due = stream.receiving && stream.body_until.is_some_and(|until| now >= until);
            if !due {
                continue;
            }
            stream.body_until = None;
            if let Some(queue) = stream.queue.take() {
                queue.with(|inbox| inbox.failed = true);
                queue.arrived.notify_one();
            }
        }
    }

    /// Resets the streams that are past their write limit: a handler still running is an internal error, as in `hyper`.
    fn expire(&mut self, now: Instant) {
        self.expire_bodies(now);
        let due: Vec<(u32, Reason)> = self
            .streams
            .iter()
            .filter(|(_, stream)| stream.until.is_some_and(|until| now >= until))
            .map(|(&id, stream)| match stream.answer {
                Answer::Running(_) => (id, Reason::INTERNAL_ERROR),
                Answer::Sending { .. } | Answer::Ending => (id, Reason::CANCEL),
            })
            .collect();
        for (id, reason) in due {
            self.h2.reset(id, reason);
            self.remove(id);
        }
    }

    /// Asks for the bodies that the services wait for and gives back the window of what they took.
    fn release(&mut self) {
        for (&id, stream) in &self.streams {
            if let Some(queue) = &stream.queue {
                let (ask, taken) = queue.with(|inbox| {
                    let ask = inbox.asked && std::mem::take(&mut inbox.expects);
                    (ask, std::mem::take(&mut inbox.released))
                });
                if ask {
                    self.h2.send_continue(id);
                }
                if taken > 0 {
                    self.h2.release_capacity(id, taken);
                }
            }
        }
    }

    /// Hands as much of the waiting answers to the connection as their windows take.
    fn send(&mut self) {
        for (&id, stream) in &mut self.streams {
            let Answer::Sending { body, at } = &mut stream.answer else {
                continue;
            };
            let rest = body.get(*at..).unwrap_or_default();
            // a stream that is gone is told by its reset event or found by the sweep
            let Ok(taken) = self.h2.send_data(id, rest, true) else {
                stream.answer = Answer::Ending;
                continue;
            };
            *at = at.saturating_add(taken);
            if *at >= body.len() {
                stream.answer = Answer::Ending;
            }
        }
    }

    /// Takes out the streams whose end is written: until then their requests are in flight and under the write limit.
    fn sweep(&mut self) {
        let empty = HeaderMap::new();
        let over: Vec<u32> = self
            .streams
            .iter()
            .filter(|(_, stream)| matches!(stream.answer, Answer::Ending))
            .map(|(&id, _)| id)
            .filter(|&id| {
                // TODO(sr-h2): move; the end is queued already, so this only asks whether the stream is still there
                matches!(self.h2.send_trailers(id, &empty), Err(SendError::Closed))
            })
            .collect();
        for id in over {
            self.remove(id);
        }
    }

    /// Whether the client is past the time to greet.
    fn late(&mut self, now: Instant) -> bool {
        if let Greeting::Preface { until } = self.greeting {
            if !self.h2.preface_received() {
                return now >= until;
            }
            self.greeting = Greeting::Settings {
                until: after(now, FIRST_SETTINGS_TIMEOUT),
            };
        }
        if let Greeting::Settings { until } = self.greeting {
            if self.h2.frames_received() == 0 {
                return now >= until;
            }
            self.greeting = Greeting::Done;
        }
        false
    }

    /// The idle limit; no ping is sent, as `net/http` sends none unless told to. True when the connection is to be closed at once.
    fn clock(&mut self, now: Instant) -> bool {
        if self.streams.is_empty() {
            let since = *self.quiet_since.get_or_insert(now);
            if self.going {
                return now >= after(since, GOAWAY_TIMEOUT);
            }
            if now >= after(since, self.conn.limits.idle) {
                self.h2.shutdown();
                self.going = true;
                self.quiet_since = Some(now);
            }
        } else {
            self.quiet_since = None;
        }
        false
    }

    /// The next instant at which something is due.
    fn deadline(&self) -> Option<Instant> {
        let idle = self.quiet_since.map(|since| {
            let wait = if self.going {
                GOAWAY_TIMEOUT
            } else {
                self.conn.limits.idle
            };
            after(since, wait)
        });
        let greeting = match self.greeting {
            Greeting::Preface { until } | Greeting::Settings { until } => Some(until),
            Greeting::Done => None,
        };
        let writes = self.streams.values().filter_map(|stream| stream.until);
        let bodies = self
            .streams
            .values()
            .filter(|stream| stream.receiving)
            .filter_map(|stream| stream.body_until);
        writes.chain(bodies).chain(idle).chain(greeting).min()
    }
}

/// What a connection waits for.
enum Step {
    Stop,
    Wrote(io::Result<()>),
    Read(io::Result<Vec<u8>>),
    Joined(Option<(u32, Response)>),
    Taken,
    Due,
}

/// The future in the place, or none ever.
async fn maybe<F: Future + Unpin>(place: Option<&mut F>) -> F::Output {
    match place {
        Some(future) => future.await,
        None => pending().await,
    }
}

async fn joined(tasks: &mut JoinSet<(u32, Response)>) -> Option<(u32, Response)> {
    if tasks.is_empty() {
        pending::<()>().await;
    }
    // a task that was aborted has no answer
    tasks.join_next().await.and_then(Result::ok)
}

type Pending<'a, T> = Option<Pin<Box<dyn Future<Output = T> + Send + 'a>>>;

impl Conn {
    pub(crate) async fn serve_h2(&self, seen: Vec<u8>, accepted: Instant) {
        let mut driver = Driver {
            conn: self,
            h2: Connection::new(),
            streams: BTreeMap::new(),
            tasks: JoinSet::new(&self.handle),
            taken: Arc::new(Notify::new()),
            greeting: Greeting::Preface {
                until: after(self.timer.now(), PREFACE_TIMEOUT),
            },
            quiet_since: Some(accepted),
            going: false,
        };
        self.drive(&mut driver, seen).await;
        driver.drop_streams();
        // nothing of a connection outlives it
        while driver.tasks.join_next().await.is_some() {}
        // bounded: a peer that does not read must not hold the close
        let _ = sr_rt::timeout(
            self.timer.as_ref(),
            self.limits.read_header,
            self.io.close(),
        )
        .await;
    }

    async fn drive(&self, driver: &mut Driver<'_>, mut input: Vec<u8>) {
        let mut drained = self.drained.clone();
        let mut stop: Pending<'_, ()> = Some(Box::pin(async move {
            if drained.wait_for(|stop| *stop).await.is_err() {
                pending::<()>().await;
            }
        }));
        let mut reading: Pending<'_, io::Result<Vec<u8>>> = None;
        let mut writing: Pending<'_, io::Result<()>> = None;
        let mut sleeping: Option<(Instant, Pending<'_, ()>)> = None;
        // the end of the time to write what is left of a connection that is over
        let mut closing: Option<Instant> = None;
        loop {
            let now = self.timer.now();
            driver.expire(now);
            driver.feed(&mut input, now);
            driver.release();
            driver.send();
            if driver.late(now) {
                driver.ended_with(&"no greeting in time");
                return;
            }
            if driver.clock(now) {
                return;
            }
            if writing.is_none() {
                let mut out = Vec::new();
                if driver.h2.poll_write(&mut out) {
                    writing = Some(Box::pin(async move { self.io.write_all(&out).await }));
                }
            }
            driver.sweep();
            let closed = driver.h2.is_closed();
            if closed {
                if writing.is_none() {
                    return;
                }
                driver.drop_streams();
                let until = *closing.get_or_insert(after(now, self.limits.read_header));
                if now >= until {
                    return;
                }
            } else if reading.is_none() && input.is_empty() {
                reading = Some(Box::pin(async move {
                    let mut room = vec![0; READ_CHUNK];
                    let length = self.io.read(&mut room).await?;
                    room.truncate(length);
                    Ok(room)
                }));
            }
            let due = closing.or_else(|| driver.deadline());
            if sleeping.as_ref().map(|(at, _)| *at) != due {
                sleeping = due.map(|at| {
                    let sleep: Pending<'_, ()> = Some(Box::pin(self.timer.sleep_until(at)));
                    (at, sleep)
                });
            }
            let timer = sleeping.as_mut().and_then(|(_, sleep)| sleep.as_mut());
            let io = race3(
                maybe(stop.as_mut()),
                maybe(writing.as_mut()),
                maybe(reading.as_mut().filter(|_| !closed)),
            );
            let rest = race3(
                joined(&mut driver.tasks),
                driver.taken.notified(),
                maybe(timer),
            );
            let step = match race2(io, rest).await {
                Race2::First(Race3::First(())) => Step::Stop,
                Race2::First(Race3::Second(wrote)) => Step::Wrote(wrote),
                Race2::First(Race3::Third(read)) => Step::Read(read),
                Race2::Second(Race3::First(done)) => Step::Joined(done),
                Race2::Second(Race3::Second(())) => Step::Taken,
                Race2::Second(Race3::Third(())) => Step::Due,
            };
            match step {
                Step::Stop => {
                    stop = None;
                    driver.h2.shutdown();
                }
                Step::Wrote(wrote) => {
                    writing = None;
                    if let Err(error) = wrote {
                        driver.ended_with(&error);
                        return;
                    }
                }
                Step::Read(read) => {
                    reading = None;
                    match read {
                        Ok(bytes) if !bytes.is_empty() => {
                            input = bytes;
                        }
                        Ok(_) => return,
                        Err(error) => {
                            driver.ended_with(&error);
                            return;
                        }
                    }
                }
                Step::Joined(Some((id, response))) => driver.respond(id, response),
                Step::Due => sleeping = None,
                Step::Joined(None) | Step::Taken => {}
            }
        }
    }
}
