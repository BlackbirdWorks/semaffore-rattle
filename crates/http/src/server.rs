//! The HTTP server of the main port: the OFREP routes, the health and the probes, and the headers every answer carries.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sr_core::ratelimit::Elapsed;
use sr_core::refresh::ConfigCheck;
use sr_core::source::BoxFuture;
use sr_core::state::{Readiness, Registry, Snapshot, Status};
use sr_core::trace::Trace;
use sr_core::usage::UsageLedger;
use sr_eval::Clock;
use sr_http1::HeaderMap;
use sr_json::{Map, Style, Writer};

use crate::auth::{Admitted, Refusal};
use crate::config_info;
use crate::cors;
use crate::ofrep;
use crate::otel_info::OpenTelemetryInfo;
use crate::pretag::TagMemo;
use crate::service::{Head, Request, Response, Service, Version};
use crate::spanattr::SpanEntries;
use crate::tls::CertRegistry;

/// Default largest request body of an evaluation (semaphore `helper.DefaultEvaluationMaxBodyBytes`).
pub const DEFAULT_MAX_BODY_BYTES: u64 = 64 * 1024;

/// The wait of `/readyz` for the first dial of the segment stores (semaphore `segments.waitForStores`).
///
/// Only the stores that the served flag sets need are waited for. The wait ends for good once no store is waited for,
/// or the bound of the start has passed.
pub struct StoreWait {
    /// The clock and the time of it at which the wait ends; none when there is no wait.
    until: Option<(Arc<dyn Elapsed>, Duration)>,
    over: AtomicBool,
}

impl fmt::Debug for StoreWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreWait")
            .field("over", &self.over)
            .finish_non_exhaustive()
    }
}

impl StoreWait {
    /// A wait of at most `limit`, the start bound (`startTimeout`), from the present time of `clock`.
    #[must_use]
    pub fn new(limit: Duration, clock: Arc<dyn Elapsed>) -> Self {
        let until = clock.elapsed().saturating_add(limit);
        Self {
            until: Some((clock, until)),
            over: AtomicBool::new(false),
        }
    }

    /// No wait.
    #[must_use]
    pub fn off() -> Self {
        Self {
            until: None,
            over: AtomicBool::new(true),
        }
    }

    fn holds(&self, snapshot: &Snapshot) -> bool {
        if self.over.load(Ordering::Acquire) {
            return false;
        }
        let public = snapshot.public();
        let in_time = self
            .until
            .as_ref()
            .is_some_and(|(clock, until)| clock.elapsed() < *until);
        let waited = in_time
            && snapshot.sets().chain(public.iter()).any(|set| {
                set.segments
                    .iter()
                    .chain(set.flag_segments.values())
                    .any(|handle| handle.0.awaiting_first_dial())
            });
        if !waited {
            self.over.store(true, Ordering::Release);
        }
        waited
    }
}

/// The route template of the evaluation of one flag.
pub const EVALUATE_ONE: &str = "/ofrep/v1/evaluate/flags/{flagKey}";
/// The route template of the bulk evaluation.
pub const EVALUATE_BULK: &str = "/ofrep/v1/evaluate/flags";

/// The settings of the server.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Largest request body of an evaluation (`server.evaluation.maxBodySize`).
    pub max_body_bytes: u64,
    /// Whether a client may move the clock of its evaluation (`server.allowContextDateTime`, default on).
    pub allow_context_date_time: bool,
    /// Whether the version headers are sent (`server.versionHeader`, default on).
    pub version_header: bool,
    /// The version the headers carry.
    pub version: String,
    /// Keeps `semaphore_cacheable` and `semaphore_defaultRule` out of the metadata (`evaluation.disableSemaphoreMetadata`).
    pub disable_semaphore_metadata: bool,
    /// The configured `evaluation.contextEnrichment` with `evaluation.environment` under `env`: merged into the
    /// attributes of every evaluation context, winning over a request attribute of the same name (Go
    /// `flagdef.NewEnrichedContext`).
    pub context_enrichment: Map,
    /// Where the answers are counted for the usage exporters; none when no exporter is configured.
    pub usage: Option<Arc<UsageLedger>>,
    /// The check that a bulk evaluation behind the relay asks for (`server.configSync`); none: no request waits.
    pub config_check: Option<Arc<dyn ConfigCheck>>,
    /// What `/info` says of the certificate of each TLS listener; empty when no listener serves TLS.
    pub certificates: Arc<CertRegistry>,
    /// What `/info` says of OpenTelemetry; none: the field is left out.
    pub open_telemetry: Option<Arc<OpenTelemetryInfo>>,
    /// What `observability.tracing.spanAttributes` adds to the evaluation spans.
    pub span_entries: Arc<SpanEntries>,
    /// Whether `/readyz` still waits for the segment stores.
    pub store_wait: Arc<StoreWait>,
    /// The tags of the bulk answers that need no evaluation to be answered 304.
    pub tag_memo: Arc<TagMemo>,
}

/// The version this binary reports (`--version`, the version header). A release build sets `SEMAFFORE_VERSION` from the
/// tag (without the `v`); every other build reports the workspace version of semaffore, which this is a port of.
pub const VERSION: &str = match option_env!("SEMAFFORE_VERSION") {
    Some(version) => version,
    None => "0.1.0",
};

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            allow_context_date_time: true,
            version_header: true,
            version: format!("v{VERSION}"),
            disable_semaphore_metadata: false,
            context_enrichment: Map::new(),
            usage: None,
            config_check: None,
            certificates: Arc::new(CertRegistry::default()),
            open_telemetry: None,
            span_entries: Arc::new(SpanEntries::default()),
            store_wait: Arc::new(StoreWait::off()),
            tag_memo: Arc::new(TagMemo::default()),
        }
    }
}

/// What every handler shares.
#[derive(Clone)]
pub struct AppState {
    /// The flag state.
    pub registry: Arc<Registry>,
    /// The readiness facts.
    pub status: Arc<Status>,
    /// The clock of the evaluations; the engine never reads the wall clock.
    pub clock: Arc<dyn Clock + Send + Sync>,
    /// The settings.
    pub settings: Arc<Settings>,
}

/// Where a listener puts `content-length` among the headers: the routes name the place, as `axum` sets it ahead of the
/// headers of the port.
const LENGTH: &str = "content-length";

const HEALTH_PATHS: [&str; 4] = ["/health", "/livez", "/readyz", "/startupz"];
const VARY: &str = "Authorization, X-API-Key, Origin";
const VARY_ORIGIN: &str = "Origin";
const PRIVATE: &str = "private, no-store";
const VERSION_HEADERS: [&str; 2] = ["x-semaphore-version", "x-gofeatureflag-version"];

/// What the main port puts on every answer, built once.
struct Shared {
    version: Option<String>,
}

impl Shared {
    fn of(state: &AppState) -> Self {
        let settings = &state.settings;
        Self {
            version: settings
                .version_header
                .then(|| settings.version.clone())
                .filter(|version| {
                    version
                        .bytes()
                        .all(|b| b == b'\t' || (b >= b' ' && b != 0x7F))
                }),
        }
    }

    fn version_headers(&self, headers: &mut HeaderMap) {
        push(headers, "x-content-type-options", "nosniff");
        if let Some(version) = &self.version {
            for name in VERSION_HEADERS {
                push(headers, name, version);
            }
        }
    }

    /// The headers of every answer of the main port, put on `response`.
    fn finish(
        &self,
        response: &mut Response,
        cors: &cors::Request,
        health: bool,
        unread_body: bool,
    ) {
        let refused = response.status == 401;
        let headers = &mut response.headers;
        // semaphore `CloseUnreadBody`: a 401 does not read the body, so the connection is closed, not drained
        if refused && unread_body {
            push(headers, "connection", "close");
        }
        self.version_headers(headers);
        // `Vary: Origin` is on every answer of the policy, with or without an `Origin` (a cache must not serve the
        // answer made without a grant to a page that sent one); the probes need no key, so they vary on it alone
        push(headers, "vary", if health { VARY_ORIGIN } else { VARY });
        if matches!(cors, cors::Request::Preflight(_)) {
            // beside the first line, where a map of headers keeps the lines of one name
            cors::vary_preflight(headers);
        }
        if !health {
            // semaphore's authentication is always on (`AuthenticationEnabled` of its flag set adapter is true),
            // so no answer of a keyed route may be kept by a shared cache, whatever the flag sets are
            push(headers, "cache-control", PRIVATE);
        }
        if matches!(cors, cors::Request::Simple) {
            cors::grant(headers);
        }
    }
}

/// The values are constants or the checked version, so none is refused.
fn push(headers: &mut HeaderMap, name: &str, value: &str) {
    let _ = headers.append(name, value);
}

/// The place of `content-length`: after what the route has set.
fn set_length(response: &mut Response) {
    if response.status == 204 {
        return;
    }
    let length = response.body.len().to_string();
    push(&mut response.headers, LENGTH, &length);
}

/// Whether an HTTP/1 request announces a body. HTTP/2 has no `Connection` header: its stream is reset.
fn has_body(head: &Head) -> bool {
    head.version != Version::H2
        && (head.headers.contains("transfer-encoding")
            || head
                .headers
                .get(LENGTH)
                .is_some_and(|length| length != b"0"))
}

/// The service of the main port: the routes, the headers of every answer around them.
pub struct MainService {
    state: AppState,
    shared: Shared,
}

/// The service of the main port.
#[must_use]
pub fn router(state: AppState) -> MainService {
    if let Some(ledger) = &state.settings.usage {
        state.registry.count_into(Arc::clone(ledger));
    }
    let shared = Shared::of(&state);
    MainService { state, shared }
}

impl MainService {
    /// The key check of a request of an evaluation route, made here, ahead of the router, because a caller without a
    /// key may send any number of these. What an accepted request's check found goes with that request to its handler.
    fn admit(&self, head: &Head, path: &str) -> Result<Option<Admitted>, Refusal> {
        if head.method != "POST" || !is_evaluation_path(path) {
            return Ok(None);
        }
        Admitted::check(self.state.registry.load(), &head.headers).map(Some)
    }

    /// The answer of every route that reads no body.
    fn answer(&self, request: &Request<'_>) -> Response {
        let method = request.head.method.as_str();
        let get = method == "GET" || method == "HEAD";
        match MainRoute::of(ofrep::split_target(&request.head.target).0) {
            Some(MainRoute::Health) if get => health(),
            Some(MainRoute::Livez) if get => livez(&self.state),
            Some(MainRoute::Readyz) if get => readyz(&self.state),
            Some(MainRoute::Startupz) if get => startupz(&self.state),
            Some(
                MainRoute::EvaluateOne
                | MainRoute::EvaluateBulk
                | MainRoute::Health
                | MainRoute::Livez
                | MainRoute::Readyz
                | MainRoute::Startupz,
            )
            | None => fallback(method),
        }
    }

    /// [`Service::call`] under the span of a request.
    pub(crate) fn call_traced<'a>(
        &'a self,
        trace: Option<Trace>,
        request: Request<'a>,
    ) -> BoxFuture<'a, Response> {
        let head = &request.head;
        let path = ofrep::split_target(&head.target).0;
        let health = HEALTH_PATHS.contains(&path);
        // CORS (semaphore `browserPolicy`): a request without `Origin` costs one header lookup and nothing else
        let cors = cors::of(&head.headers, &head.method);
        let unread_body = has_body(head);
        let answered = match &cors {
            cors::Request::Preflight(answer) => Err(answer.respond()),
            cors::Request::None | cors::Request::Simple => {
                self.admit(head, path).map_err(ofrep::refused)
            }
        };
        let around = Around {
            cors,
            health,
            unread_body,
        };
        match answered {
            Ok(admitted) => self.route(admitted, trace, request, around),
            Err(response) => self.refused(response, around),
        }
    }

    // One future per route, chosen before it is boxed: Rattle's proof of one future that awaits both evaluations does
    // not check. A request is boxed once, whatever its route.
    fn route<'a>(
        &'a self,
        admitted: Option<Admitted>,
        trace: Option<Trace>,
        request: Request<'a>,
        around: Around,
    ) -> BoxFuture<'a, Response> {
        match evaluation_of(&request.head) {
            Some(MainRoute::EvaluateOne) => {
                Box::pin(self.evaluate_one(admitted, trace, request, around))
            }
            Some(MainRoute::EvaluateBulk) => {
                Box::pin(self.evaluate_bulk(admitted, trace, request, around))
            }
            Some(
                MainRoute::Health | MainRoute::Livez | MainRoute::Readyz | MainRoute::Startupz,
            )
            | None => Box::pin(async move {
                let response = self.answer(&request);
                self.routed(response, &around)
            }),
        }
    }

    async fn evaluate_one(
        &self,
        admitted: Option<Admitted>,
        trace: Option<Trace>,
        request: Request<'_>,
        around: Around,
    ) -> Response {
        let response = ofrep::evaluate_one_admitted(&self.state, admitted, trace, request).await;
        self.routed(response, &around)
    }

    async fn evaluate_bulk(
        &self,
        admitted: Option<Admitted>,
        trace: Option<Trace>,
        request: Request<'_>,
        around: Around,
    ) -> Response {
        let response = ofrep::evaluate_bulk_admitted(&self.state, admitted, trace, request).await;
        self.routed(response, &around)
    }

    /// The answer of a request that the router never sees.
    fn refused<'a>(&'a self, mut response: Response, around: Around) -> BoxFuture<'a, Response> {
        around.finish(&self.shared, &mut response);
        Box::pin(async move { response })
    }

    /// An answer of the router, with its length and the headers of the port.
    fn routed(&self, mut response: Response, around: &Around) -> Response {
        set_length(&mut response);
        around.finish(&self.shared, &mut response);
        response
    }
}

/// What the headers of an answer need to know of its request.
struct Around {
    cors: cors::Request,
    health: bool,
    unread_body: bool,
}

impl Around {
    fn finish(&self, shared: &Shared, response: &mut Response) {
        shared.finish(response, &self.cors, self.health, self.unread_body);
    }
}

impl Service for MainService {
    fn call<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Response> {
        self.call_traced(None, request)
    }
}

/// The answer of a JSON text.
fn json(status: u16, body: Vec<u8>) -> Response {
    let mut headers = HeaderMap::new();
    push(&mut headers, "content-type", "application/json");
    Response {
        status,
        headers,
        body,
    }
}

/// Go `writeProbe` writes the encoder output as it is: no newline, fields in declaration order.
fn probe(status: u16, live: Option<bool>, state: Option<&str>, reason: Option<&str>) -> Response {
    let mut out = Writer::new(Style::Compact);
    out.begin_object();
    if let Some(state) = state {
        out.key("state");
        out.string(state);
    }
    if let Some(reason) = reason {
        out.key("reason");
        out.string(reason);
    }
    match live {
        Some(live) => {
            out.key("live");
            out.bool(live);
        }
        None => {
            out.key("ready");
            out.bool(status == 200);
        }
    }
    out.end_object();
    let mut response = json(status, out.finish());
    push(&mut response.headers, "cache-control", "no-store");
    response
}

fn health() -> Response {
    json(200, b"{\"initialized\":true}\n".to_vec())
}

fn livez(state: &AppState) -> Response {
    if state.status.is_waiting() {
        return probe(503, Some(false), None, Some("waiting-for-connections"));
    }
    probe(200, Some(true), None, None)
}

fn readyz(state: &AppState) -> Response {
    let readiness = match state.status.readiness() {
        Readiness::Ready(_) if state.settings.store_wait.holds(&state.registry.load()) => {
            Readiness::NotReady("waiting-for-segment-stores")
        }
        other @ (Readiness::Ready(_) | Readiness::NotReady(_)) => other,
    };
    match readiness {
        Readiness::Ready(word) => probe(200, None, Some(word), None),
        Readiness::NotReady(reason) => probe(503, None, None, Some(reason)),
    }
}

fn startupz(state: &AppState) -> Response {
    if state.status.started() {
        probe(200, None, None, None)
    } else {
        let reason = if state.status.is_waiting() {
            "waiting-for-connections"
        } else {
            "starting"
        };
        probe(503, None, None, Some(reason))
    }
}

fn fallback(method: &str) -> Response {
    // semaphore sends a 404 to a HEAD request with no `Content-Type` and no body
    if method == "HEAD" {
        return Response {
            status: 404,
            ..Response::default()
        };
    }
    ofrep::not_found()
}

/// The route of a request that evaluates: an evaluation path asked with `POST`.
fn evaluation_of(head: &Head) -> Option<MainRoute> {
    let route = MainRoute::of(ofrep::split_target(&head.target).0);
    route.filter(|_| head.method == "POST")
}

/// Whether `path` is one of [`EVALUATE_BULK`] and [`EVALUATE_ONE`], as the router matches them. Every evaluation pays
/// this check, so it does not walk the templates as [`route_template`] does.
fn is_evaluation_path(path: &str) -> bool {
    path.strip_prefix(EVALUATE_BULK).is_some_and(|rest| {
        rest.is_empty()
            || rest
                .strip_prefix('/')
                .is_some_and(|key| !key.is_empty() && !key.contains('/'))
    })
}

/// A route of the main port. [`router`] serves the routes of [`MainRoute::ALL`] and no other.
///
/// ```
/// use sr_http::server::{EVALUATE_BULK, MainRoute};
///
/// assert_eq!(MainRoute::EvaluateBulk.path(), EVALUATE_BULK);
/// assert!(MainRoute::ALL.contains(&MainRoute::EvaluateBulk));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MainRoute {
    /// The evaluation of one flag.
    EvaluateOne,
    /// The evaluation of the flags of a flag set.
    EvaluateBulk,
    /// The health answer.
    Health,
    /// The liveness probe.
    Livez,
    /// The readiness probe.
    Readyz,
    /// The startup probe.
    Startupz,
}

impl MainRoute {
    /// Every route of the main port.
    pub const ALL: [Self; 6] = [
        Self::EvaluateOne,
        Self::EvaluateBulk,
        Self::Health,
        Self::Livez,
        Self::Readyz,
        Self::Startupz,
    ];

    /// The path the router matches.
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::EvaluateOne => EVALUATE_ONE,
            Self::EvaluateBulk => EVALUATE_BULK,
            Self::Health => "/health",
            Self::Livez => "/livez",
            Self::Readyz => "/readyz",
            Self::Startupz => "/startupz",
        }
    }

    /// The route a path names, whatever the method.
    fn of(path: &str) -> Option<Self> {
        match path {
            EVALUATE_BULK => Some(Self::EvaluateBulk),
            "/health" => Some(Self::Health),
            "/livez" => Some(Self::Livez),
            "/readyz" => Some(Self::Readyz),
            "/startupz" => Some(Self::Startupz),
            _ => is_evaluation_path(path).then_some(Self::EvaluateOne),
        }
    }
}

/// The route template that answers a method and a path (none: the fallback answers).
#[must_use]
pub fn route_template(method: &str, path: &str) -> Option<&'static str> {
    let matches = |template: &str| {
        let mut want = template.split('/');
        let mut have = path.split('/');
        loop {
            match (want.next(), have.next()) {
                (None, None) => return true,
                (Some(w), Some(h)) if w.starts_with('{') => {
                    if h.is_empty() {
                        return false;
                    }
                }
                (Some(w), Some(h)) if w == h => {}
                _ => return false,
            }
        }
    };
    [EVALUATE_ONE, EVALUATE_BULK]
        .into_iter()
        .find(|template| method == "POST" && matches(template))
}

const REFUSED_CROSS_SITE: &str = "{\"message\":\"Cross-site requests are refused: open this address directly in the browser (not from a link of another site) or call it with curl\"}\n";

/// Whether the browser marks the request as sent by a page of another site (semaphore `RefuseCrossSite`).
fn cross_site(headers: &HeaderMap) -> bool {
    headers
        .get_all("sec-fetch-site")
        .filter(|value| {
            value
                .iter()
                .all(|&b| b == b'\t' || (b' '..0x7F).contains(&b))
        })
        .flat_map(|line| line.split(|&b| b == b','))
        .any(|item| item.trim_ascii().eq_ignore_ascii_case(b"cross-site"))
}

/// The zero time semaphore sends for `cacheRefresh` when no flag set has loaded.
const NEVER: &str = "0001-01-01T00:00:00Z";

/// `GET /info`: semaphore `model.InfoResponse`. Unlike the probes it sends no `Cache-Control`, as semaphore does not.
fn info(state: &AppState) -> Response {
    let snapshot = state.registry.load();
    let modified = snapshot.modified();
    let mut out = Writer::new(Style::Compact);
    out.begin_object();
    out.key("cacheRefresh");
    match modified.values().max() {
        Some(at) => out.string(&at.to_string()),
        None => out.string(NEVER),
    }
    if !modified.is_empty() {
        out.key("flagsets");
        out.begin_object();
        for (name, at) in modified {
            out.key(name);
            out.string(&at.to_string());
        }
        out.end_object();
    }
    out.key("config");
    config_info::write(&mut out, &state.status, &snapshot, state.clock.now());
    if let Some(open_telemetry) = &state.settings.open_telemetry {
        out.key("openTelemetry");
        open_telemetry.write(&mut out);
    }
    let listeners = state.settings.certificates.snapshot();
    if !listeners.is_empty() {
        out.key("listeners");
        out.begin_array();
        for listener in &listeners {
            listener.write(&mut out);
        }
        out.end_array();
    }
    out.end_object();
    let mut body = out.finish();
    body.push(b'\n');
    json(200, body)
}

/// The service of the ops port: the probes and `/info`, no key, no CORS, cross-site requests refused.
pub struct OpsService {
    state: AppState,
    shared: Shared,
}

/// The router of the ops port.
#[must_use]
pub fn ops_router(state: AppState) -> OpsService {
    let shared = Shared::of(&state);
    OpsService { state, shared }
}

impl OpsService {
    fn route(&self, head: &Head) -> Response {
        if cross_site(&head.headers) {
            return json(403, REFUSED_CROSS_SITE.as_bytes().to_vec());
        }
        let method = head.method.as_str();
        let get = method == "GET" || method == "HEAD";
        match ofrep::split_target(&head.target).0 {
            "/info" if get => info(&self.state),
            "/health" if get => health(),
            "/livez" if get => livez(&self.state),
            "/readyz" if get => readyz(&self.state),
            "/startupz" if get => startupz(&self.state),
            _ => fallback(method),
        }
    }
}

impl Service for OpsService {
    fn call<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Response> {
        let mut response = self.route(&request.head);
        set_length(&mut response);
        self.shared.version_headers(&mut response.headers);
        Box::pin(std::future::ready(response))
    }
}
