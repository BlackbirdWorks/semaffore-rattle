//! The OFREP evaluation handlers: port of semaphore `internal/relay/handler/ofrep` (`evaluate.go`, `reason.go`,
//! `metadata.go`, `decode.go`).

use std::collections::BTreeSet;
use std::sync::Arc;

use sr_core::evaluation;
use sr_core::state::{FlagSetState, Snapshot};
use sr_core::trace::{Attr, Child, SpanKind, Trace};
use sr_eval::{Context, ErrorCode, Outcome, Reason};
use sr_http1::{percent_decode, HeaderMap};
use sr_json::{Map, Number, Style, Value, Writer};

use crate::auth::{authenticate, Admitted, Refusal};
use crate::configsync;
use crate::etag;
use crate::pretag::Key;
use crate::request::{decode_context, utf8_lossy_per_byte};
use crate::server::{AppState, EVALUATE_BULK};
use crate::service::{Body, Head, Request, Response};

const JSON: &str = "application/json";
const CONTENT_TYPE: &str = "content-type";
const ETAG: &str = "etag";
const CACHEABLE: &str = "semaphore_cacheable";
const LEGACY_CACHEABLE: &str = "gofeatureflag_cacheable";
const RULE_NAME: &str = "evaluatedRuleName";
const DEFAULT_RULE: &str = "semaphore_defaultRule";
const SEGMENT_STATUS: &str = "semaphore_segmentStatus";
const MAX_CONVERT_DEPTH: u8 = 16;
/// The room the buffer of a bulk answer starts with for each flag: a usual item with a little metadata.
const BULK_ITEM_BYTES: usize = 192;

/// What the relay adds to the metadata of a flag, in the order of the names.
const ADDED: [&str; 5] = [
    RULE_NAME,
    LEGACY_CACHEABLE,
    CACHEABLE,
    DEFAULT_RULE,
    SEGMENT_STATUS,
];

#[derive(Clone, Copy)]
enum Added<'a> {
    Set,
    Text(&'a str),
}

impl Added<'_> {
    fn write(self, out: &mut Writer) {
        match self {
            Self::Set => out.bool(true),
            Self::Text(text) => out.string(text),
        }
    }
}

/// The `metadata` object of an answer: the scalar entries of the flag, borrowed, and the entries of the relay, which
/// replace a flag entry of the same name. Both are written in the order of the names, as one map would hold them.
struct Metadata<'a> {
    /// `None` for a failed evaluation.
    held: Option<&'a Map>,
    /// The entries of the relay, by the place of their name in [`ADDED`].
    added: [Option<Added<'a>>; 5],
}

impl Metadata<'_> {
    fn held(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.held
            .into_iter()
            .flatten()
            .filter(|(_, v)| matches!(v, Value::Bool(_) | Value::String(_) | Value::Number(_)))
            .map(|(name, value)| (name.as_str(), value))
    }

    fn is_empty(&self) -> bool {
        self.added.iter().all(Option::is_none) && self.held().next().is_none()
    }

    /// The `metadata` member, left out when it has no entry.
    fn write(&self, out: &mut Writer) {
        if self.is_empty() {
            return;
        }
        out.key("metadata");
        out.begin_object();
        let mut added = ADDED
            .into_iter()
            .zip(self.added)
            .filter_map(|(name, value)| Some((name, value?)))
            .peekable();
        for (name, value) in self.held() {
            while let Some((before, entry)) = added.next_if(|(other, _)| *other < name) {
                out.key(before);
                entry.write(out);
            }
            if added.peek().is_none_or(|(other, _)| *other != name) {
                out.key(name);
                out.value(value);
            }
        }
        for (name, entry) in added {
            out.key(name);
            entry.write(out);
        }
        out.end_object();
    }
}

fn text_member(out: &mut Writer, name: &str, value: &str) {
    out.key(name);
    out.string(value);
}

/// A JSON object of text members in the order given.
fn object(members: &[(&str, &str)]) -> Vec<u8> {
    let mut out = Writer::new(Style::Go);
    out.begin_object();
    for (name, value) in members {
        text_member(&mut out, name, value);
    }
    out.end_object();
    out.finish()
}

/// The answer of an encoded body, which gets the newline of Go's encoder.
fn json_body(status: u16, mut bytes: Vec<u8>) -> Response {
    bytes.push(b'\n');
    let mut response = Response {
        status,
        headers: HeaderMap::new(),
        body: bytes,
    };
    push(&mut response.headers, CONTENT_TYPE, JSON);
    response
}

/// The values are constants or an entity tag of digits and hex, so none is refused.
fn push(headers: &mut HeaderMap, name: &str, value: &str) {
    let _ = headers.append(name, value);
}

/// The 401 answer.
#[must_use]
pub fn refused(refusal: Refusal) -> Response {
    let mut headers = HeaderMap::new();
    push(&mut headers, CONTENT_TYPE, JSON);
    Response {
        status: 401,
        headers,
        body: refusal.body().as_bytes().to_vec(),
    }
}

/// The 404 answer of a path that is no route.
#[must_use]
pub fn not_found() -> Response {
    json_body(404, object(&[("message", "Not Found")]))
}

fn invalid_context(details: &str) -> Response {
    json_body(
        400,
        object(&[
            ("errorCode", "INVALID_CONTEXT"),
            ("errorDetails", details),
            ("reason", "ERROR"),
        ]),
    )
}

/// The error body of a single evaluation.
fn evaluate_error(code: &str, details: &str, key: &str) -> Response {
    json_body(
        400,
        object(&[
            ("errorCode", code),
            ("errorDetails", details),
            ("reason", "ERROR"),
            ("key", key),
        ]),
    )
}

/// Why a request could not be read.
enum ReadError {
    Unsupported,
    TooLarge(u64),
    Bad,
}

impl ReadError {
    fn details(&self) -> String {
        match self {
            Self::Unsupported => "code=415, message=Unsupported Media Type".to_owned(),
            Self::TooLarge(limit) => format!("the request body is too large: the limit is {limit}"),
            Self::Bad => "code=400, message=Bad Request".to_owned(),
        }
    }
}

/// The value of a header that holds visible ASCII, spaces and tabs only.
fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let value = headers.get(name)?;
    value
        .iter()
        .all(|&b| b == b'\t' || (b' '..0x7F).contains(&b))
        .then(|| std::str::from_utf8(value).ok())
        .flatten()
}

/// Go `helper.IsJSON`: the text before the first `;`, trimmed, equals `application/json` exactly: no case folding and
/// no `+json` suffix.
fn is_json(headers: &HeaderMap) -> bool {
    header_text(headers, CONTENT_TYPE)
        .is_some_and(|v| v.split(';').next().unwrap_or_default().trim() == JSON)
}

async fn read_context(
    headers: &HeaderMap,
    body: &mut dyn Body,
    limit: u64,
) -> Result<Option<Map>, ReadError> {
    let declared = header_text(headers, "content-length").and_then(|v| v.parse::<u64>().ok());
    if declared == Some(0) {
        return Ok(None);
    }
    if declared.is_some_and(|d| d > limit) {
        return Err(ReadError::TooLarge(limit));
    }
    if !is_json(headers) {
        return Err(ReadError::Unsupported);
    }
    let max = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut bytes = Vec::new();
    while let Some(part) = body.chunk().await.map_err(|_| ReadError::Bad)? {
        if part.len() > max.saturating_sub(bytes.len()) {
            return Err(ReadError::TooLarge(limit));
        }
        bytes.extend_from_slice(&part);
    }
    if bytes.is_empty() {
        return Ok(None);
    }
    // a body `null` decodes to an empty request in Go: the context is missing, which is not a bad body
    decode_context(&bytes).map_err(|_| ReadError::Bad)
}

fn whole_numbers(value: &mut Value, depth: u8) {
    match value {
        Value::Number(n) if n.is_f64() => {
            let float = n.as_f64();
            let whole = Some(float)
                .filter(|f| f.fract() == 0.0 && f.abs() < 9.0e15)
                .and_then(|f| format!("{f:.0}").parse::<i64>().ok());
            if let Some(i) = whole {
                *value = Value::Number(Number::from(i));
            }
        }
        Value::Object(map) if depth < MAX_CONVERT_DEPTH => {
            for inner in map.values_mut() {
                whole_numbers(inner, depth.saturating_add(1));
            }
        }
        Value::Array(list) if depth < MAX_CONVERT_DEPTH => {
            for inner in list {
                whole_numbers(inner, depth.saturating_add(1));
            }
        }
        Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::String(_)
        | Value::Object(_)
        | Value::Array(_) => {}
    }
}

fn strip_date(allow: bool, context: &mut Map) {
    if allow {
        return;
    }
    for name in ["semaphore", "gofeatureflag"] {
        if let Some(Value::Object(reserved)) = context.get_mut(name) {
            reserved.remove("currentDateTime");
        }
    }
}

fn eval_context(mut context: Map, enrichment: &Map) -> Context {
    let key = match context.remove("targetingKey") {
        Some(Value::String(key)) => key,
        _ => String::new(),
    };
    for value in context.values_mut() {
        whole_numbers(value, 0);
    }
    context.extend(enrichment.iter().map(|(k, v)| (k.clone(), v.clone())));
    let anonymous = context.get("anonymous") == Some(&Value::Bool(true));
    Context {
        key,
        anonymous,
        attributes: context,
    }
}

fn flag_list(context: &Map) -> BTreeSet<String> {
    let list = |name: &str| {
        context
            .get(name)
            .and_then(|v| v.get("flagList"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect::<BTreeSet<_>>()
            })
    };
    list("semaphore")
        .or_else(|| list("gofeatureflag"))
        .unwrap_or_default()
}

const fn ofrep_reason(reason: Reason) -> &'static str {
    match reason {
        Reason::Static => "STATIC",
        Reason::TargetingMatch | Reason::Default => "TARGETING_MATCH",
        Reason::Split | Reason::TargetingMatchSplit => "SPLIT",
        Reason::Disabled => "DISABLED",
        Reason::Error => "UNKNOWN",
    }
}

fn error_code(outcome: &Outcome<'_>) -> &'static str {
    outcome.error_code.map_or("GENERAL", ErrorCode::as_str)
}

/// The one flag a request asks for.
#[derive(Clone, Copy)]
struct Asked<'a> {
    set: Option<&'a FlagSetState>,
    flag_key: &'a str,
    headers: &'a HeaderMap,
    ctx: &'a Context,
}

// Apart from the async function that waits for the evaluation: `Flag` mixes public and private fields, and Rattle has
// no proof of sending a future that names such a type of another crate.
/// What the span of a single evaluation tells once it is done.
fn describe_span(
    state: &AppState,
    span: &mut Child,
    asked: Asked<'_>,
    outcome: Option<&Outcome<'_>>,
) {
    let Asked {
        set,
        flag_key,
        headers,
        ..
    } = asked;
    if let Some(outcome) = outcome.filter(|o| o.reason != Reason::Error) {
        describe_evaluation(span, flag_key, outcome);
        state.settings.span_entries.record_flag(
            span,
            headers,
            set.and_then(|set| set.flags.get(flag_key))
                .map(|prepared| prepared.flag()),
            outcome,
        );
    } else {
        // a failed evaluation has the request headers of the bootstrap alone
        state.settings.span_entries.record_request(span, headers);
    }
}

/// Go `flagEvaluation`: the evaluation under its span, a child of the server span.
async fn evaluate_in_span<'a>(
    asked: Asked<'a>,
    state: &AppState,
    trace: Option<Trace>,
) -> Option<Outcome<'a>> {
    let mut span = trace
        .unwrap_or_else(Trace::off)
        .child("flagEvaluation", SpanKind::Internal);
    let Asked {
        set, flag_key, ctx, ..
    } = asked;
    let outcome = match set {
        Some(set) => {
            evaluation::evaluate_one_in(set, flag_key, ctx, &*state.clock, &mut span).await
        }
        None => None,
    };
    describe_span(state, &mut span, asked, outcome.as_ref());
    outcome
}

/// The attributes of the span of a single evaluation (Go `flagEvaluation.*`): the flag key and the outcome, never the
/// value of the flag or anything of the evaluation context.
fn describe_evaluation(span: &mut Child, flag_key: &str, outcome: &Outcome<'_>) {
    span.set_with("flagEvaluation.flagName", || Attr::Str(flag_key.to_owned()));
    span.set(
        "flagEvaluation.trackEvents",
        Attr::Bool(outcome.track_events),
    );
    span.set_with("flagEvaluation.variant", || {
        Attr::Str(outcome.variation.as_ref().to_owned())
    });
    span.set("flagEvaluation.failed", Attr::Bool(false));
    span.set_with("flagEvaluation.version", || {
        Attr::Str(outcome.version.as_deref().unwrap_or_default().to_owned())
    });
    span.set_with("flagEvaluation.reason", || {
        Attr::Str(outcome.reason.as_str().to_owned())
    });
    span.set_with("flagEvaluation.errorCode", || {
        Attr::Str(outcome.error_code.map_or("", ErrorCode::as_str).to_owned())
    });
    span.set("flagEvaluation.cacheable", Attr::Bool(outcome.cacheable));
}

fn details(code: Option<ErrorCode>, key: &str) -> String {
    if code == Some(ErrorCode::TargetingKeyMissing) {
        "Error: Empty targeting key".to_owned()
    } else {
        format!("Error while evaluating the flag: {key}")
    }
}

/// The entries the relay adds to the metadata of an answer that did not fail.
fn added<'a>(
    outcome: &'a Outcome<'_>,
    legacy_only: bool,
    cacheable: bool,
) -> [Option<Added<'a>>; 5] {
    let default_rule = outcome.reason == Reason::Default && !legacy_only;
    let status = outcome.segment_status.reported().filter(|_| !legacy_only);
    [
        outcome.evaluated_rule_name().map(Added::Text),
        cacheable.then_some(Added::Set),
        (cacheable && !legacy_only).then_some(Added::Set),
        default_rule.then_some(Added::Set),
        status.map(Added::Text),
    ]
}

/// The path of a target without its query, and the query.
pub(crate) fn split_target(target: &str) -> (&str, Option<&str>) {
    // the absolute form carries the scheme and the authority ahead of the path
    let rest = ["http://", "https://"]
        .iter()
        .find_map(|scheme| target.strip_prefix(scheme))
        .map_or(target, |rest| {
            rest.find(['/', '?'])
                .and_then(|at| rest.get(at..))
                .unwrap_or("/")
        });
    match rest.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (rest, None),
    }
}

/// The flag key of the path, its escapes decoded, one U+FFFD for each byte that is not UTF-8, as Go writes it.
fn flag_key_of(path: &str) -> String {
    let raw = path
        .strip_prefix(EVALUATE_BULK)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or_default();
    utf8_lossy_per_byte(&percent_decode(raw.as_bytes())).into_owned()
}

/// `POST /ofrep/v1/evaluate/flags/{flagKey}`.
pub async fn evaluate_one(
    state: &AppState,
    trace: Option<Trace>,
    request: Request<'_>,
) -> Response {
    evaluate_one_admitted(state, None, trace, request).await
}

pub(crate) async fn evaluate_one_admitted(
    state: &AppState,
    admitted: Option<Admitted>,
    trace: Option<Trace>,
    request: Request<'_>,
) -> Response {
    let Request { head, body } = request;
    let (set, flag_key) = match asked_one(state, admitted, &head) {
        Ok(asked) => asked,
        Err(response) => return response,
    };
    let context = read_context(&head.headers, body, state.settings.max_body_bytes).await;
    let ctx = match context_one(state, context, &flag_key) {
        Ok(ctx) => ctx,
        Err(response) => return response,
    };
    let asked = Asked {
        set: set.as_deref(),
        flag_key: &flag_key,
        headers: &head.headers,
        ctx: &ctx,
    };
    let outcome = evaluate_in_span(asked, state, trace).await;
    answer_one(state, set.as_deref(), &flag_key, outcome)
}

// The parts of a single evaluation between its waits are plain functions, so that its future keeps their results alone.

/// Who asks and for which flag.
fn asked_one(
    state: &AppState,
    admitted: Option<Admitted>,
    head: &Head,
) -> Result<(Option<Arc<FlagSetState>>, String), Response> {
    let set = match Admitted::of(admitted, &head.headers, &state.registry) {
        Ok(admitted) => admitted.set,
        Err(refusal) => return Err(refused(refusal)),
    };
    Ok((set, flag_key_of(split_target(&head.target).0)))
}

/// The evaluation context of the body that was read.
fn context_one(
    state: &AppState,
    context: Result<Option<Map>, ReadError>,
    flag_key: &str,
) -> Result<Context, Response> {
    let context = match context {
        Ok(context) => context,
        Err(err) => return Err(evaluate_error("INVALID_CONTEXT", &err.details(), flag_key)),
    };
    let Some(mut context) = context else {
        return Err(evaluate_error(
            "INVALID_CONTEXT",
            "Semaphore requires an evaluation context in the request.",
            flag_key,
        ));
    };
    strip_date(state.settings.allow_context_date_time, &mut context);
    Ok(eval_context(context, &state.settings.context_enrichment))
}

/// The answer of a single evaluation.
fn answer_one(
    state: &AppState,
    set: Option<&FlagSetState>,
    flag_key: &str,
    outcome: Option<Outcome<'_>>,
) -> Response {
    let details_text = format!("Error while evaluating the flag: {flag_key}");
    let Some(outcome) = outcome else {
        // a flag that the flag set does not hold is not usage (Go `Set.Count`)
        return json_body(
            404,
            object(&[
                ("errorCode", "FLAG_NOT_FOUND"),
                ("errorDetails", &details_text),
                ("key", flag_key),
            ]),
        );
    };
    if let Some(counters) = set.and_then(FlagSetState::counters) {
        // every answer that holds the flag counts, an error and a disabled flag too (Go `countUsage` runs before the
        // reason is read)
        counters.count(flag_key, state.clock.now().as_second());
    }
    if outcome.reason == Reason::Error {
        return evaluate_error(error_code(&outcome), &details_text, flag_key);
    }
    let metadata = Metadata {
        held: Some(outcome.metadata),
        added: added(
            &outcome,
            state.settings.disable_semaphore_metadata,
            outcome.cacheable,
        ),
    };
    let value = if outcome.reason == Reason::Disabled {
        None
    } else {
        outcome.value.as_deref()
    };
    let mut out = Writer::new(Style::Go);
    out.begin_object();
    text_member(&mut out, "key", flag_key);
    if let Some(value) = value {
        out.key("value");
        out.value(value);
    }
    text_member(&mut out, "reason", ofrep_reason(outcome.reason));
    text_member(&mut out, "variant", &outcome.variation);
    metadata.write(&mut out);
    out.end_object();
    json_body(200, out.finish())
}

fn tag_of(body: &[u8]) -> String {
    let hex = sr_crypto::hex::encode(&sr_crypto::sha1::sha1(body));
    format!("\"{}-{hex}\"", body.len())
}

pub(crate) fn matches_tag(headers: &HeaderMap, tag: &[u8]) -> bool {
    etag::matches_any(headers.get_all("if-none-match"), tag)
}

/// The 304 answer that names the tag.
pub(crate) fn not_modified_with(tag: &str) -> Response {
    let mut response = Response {
        status: 304,
        ..Response::default()
    };
    push(&mut response.headers, ETAG, tag);
    response
}

/// Go `countUsage`: the answer holds the flags of the list that the set holds (all when the list is empty), each once,
/// and it counts as well when the client answers 304: it holds the answer and uses its flags.
fn count_usage(state: &AppState, set: Option<&FlagSetState>, wanted: &BTreeSet<String>) {
    if let Some(counters) = set.and_then(FlagSetState::counters) {
        counters.count_list(wanted, state.clock.now().as_second());
    }
}

/// Go `EvaluateCtrl.BulkEvaluate`: a client that names a newer configuration than the flag set serves makes the relay
/// look at its sources, once, bounded. A request without the parameters never gets here. The flag set is read again
/// afterwards: whatever the check found, the answer is what the relay serves now (a key that the new generation removed
/// gets the answer a new request would get).
async fn checked_set(
    state: &AppState,
    query: Option<&str>,
    headers: &HeaderMap,
    snapshot: &Snapshot,
    (set, trace): (Option<Arc<FlagSetState>>, Option<&Trace>),
) -> Result<Option<Arc<FlagSetState>>, Refusal> {
    let (Some(raw), Some(check)) = (query, state.settings.config_check.as_deref()) else {
        return Ok(set);
    };
    let Some(target) = configsync::Target::from_query(raw) else {
        return Ok(set);
    };
    if !configsync::behind(snapshot, set.as_ref(), &target) {
        return Ok(set);
    }
    // the flag sets whose places are looked at: the set itself, the keyless sets for the merged public one
    let (slot, names) = configsync::names_of(snapshot, set.as_ref());
    // semaphore logs nothing here, whether the check finished or not
    let cause = trace.and_then(Trace::link);
    let _finished = check.check_for(&slot, &names, cause).await;
    authenticate(&state.registry.load(), headers)
}

/// One flag of a bulk answer.
fn item(out: &mut Writer, key: &str, outcome: &Outcome<'_>, legacy_only: bool) {
    let failed = outcome.reason == Reason::Error;
    // a bulk item does not say that it may be cached; a failed one has no metadata at all
    let metadata = if failed {
        Metadata {
            held: None,
            added: [None; 5],
        }
    } else {
        Metadata {
            held: Some(outcome.metadata),
            added: added(outcome, legacy_only, false),
        }
    };
    out.begin_object();
    text_member(out, "key", key);
    if !matches!(outcome.reason, Reason::Disabled | Reason::Error) {
        if let Some(value) = outcome.value.as_deref() {
            out.key("value");
            out.value(value);
        }
    }
    let reason = if failed {
        "ERROR"
    } else {
        ofrep_reason(outcome.reason)
    };
    text_member(out, "reason", reason);
    text_member(out, "variant", if failed { "" } else { &outcome.variation });
    metadata.write(out);
    if failed {
        text_member(out, "errorCode", error_code(outcome));
        text_member(out, "errorDetails", &details(outcome.error_code, key));
    }
    out.end_object();
}

fn bulk_body(outcomes: &[(&str, Outcome<'_>)], legacy_only: bool) -> Vec<u8> {
    let room = outcomes.len().saturating_mul(BULK_ITEM_BYTES);
    let mut out = Writer::with_capacity(Style::Go, room);
    out.begin_object();
    out.key("flags");
    out.begin_array();
    for (key, outcome) in outcomes {
        item(&mut out, key, outcome, legacy_only);
    }
    out.end_array();
    out.end_object();
    let mut bytes = out.finish();
    bytes.push(b'\n');
    bytes
}

/// `POST /ofrep/v1/evaluate/flags`.
pub async fn evaluate_bulk(
    state: &AppState,
    trace: Option<Trace>,
    request: Request<'_>,
) -> Response {
    evaluate_bulk_admitted(state, None, trace, request).await
}

pub(crate) async fn evaluate_bulk_admitted(
    state: &AppState,
    admitted: Option<Admitted>,
    trace: Option<Trace>,
    request: Request<'_>,
) -> Response {
    let Request { head, body } = request;
    // one snapshot answers who asks and what the target is compared with, even when a pass publishes during the body
    let Admitted { snapshot, set } = match admitted_bulk(state, admitted, &head.headers) {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let context = read_context(&head.headers, body, state.settings.max_body_bytes).await;
    let (wanted, ctx) = match context_bulk(state, context) {
        Ok(asked) => asked,
        Err(response) => return response,
    };
    let query = split_target(&head.target).1;
    let checked = checked_set(
        state,
        query,
        &head.headers,
        &snapshot,
        (set, trace.as_ref()),
    )
    .await;
    let set = match checked {
        Ok(set) => set,
        Err(refusal) => return refused(refusal),
    };
    // Go `AllFlagsState`: the span of the bulk evaluation, a child of the server span
    let mut span = bulk_span(state, trace, &head.headers);
    // Go `answerNotModified`, `noteNotModified`: a client that holds the tag of this answer costs no evaluation
    let memo_key = state.settings.tag_memo.key(set.as_deref(), &ctx, &wanted);
    if let Some(response) = not_modified(state, set.as_deref(), memo_key, &head.headers, &wanted) {
        return response;
    }
    let outcomes = match &set {
        Some(set) => {
            evaluation::evaluate_many_in(set, &wanted, &ctx, &*state.clock, &mut span).await
        }
        None => Vec::new(),
    };
    span.set(
        "AllFlagsState.numberEvaluation",
        Attr::Int(i64::try_from(outcomes.len()).unwrap_or(i64::MAX)),
    );
    drop(span);
    count_usage(state, set.as_deref(), &wanted);
    answer_bulk(state, &outcomes, memo_key, &head.headers)
}

/// Who asks for the bulk evaluation.
fn admitted_bulk(
    state: &AppState,
    admitted: Option<Admitted>,
    headers: &HeaderMap,
) -> Result<Admitted, Response> {
    match Admitted::of(admitted, headers, &state.registry) {
        Ok(admitted) => Ok(admitted),
        Err(refusal) => Err(refused(refusal)),
    }
}

/// The flags asked for and the evaluation context of the body that was read.
fn context_bulk(
    state: &AppState,
    context: Result<Option<Map>, ReadError>,
) -> Result<(BTreeSet<String>, Context), Response> {
    let context = match context {
        Ok(context) => context,
        Err(err) => return Err(invalid_context(&err.details())),
    };
    let Some(mut context) = context else {
        return Err(invalid_context(
            "Semaphore requires an evaluation context in the request.",
        ));
    };
    strip_date(state.settings.allow_context_date_time, &mut context);
    let wanted = flag_list(&context);
    Ok((
        wanted,
        eval_context(context, &state.settings.context_enrichment),
    ))
}

fn bulk_span(state: &AppState, trace: Option<Trace>, headers: &HeaderMap) -> Child {
    let mut span = trace
        .unwrap_or_else(Trace::off)
        .child("AllFlagsState", SpanKind::Internal);
    state
        .settings
        .span_entries
        .record_request(&mut span, headers);
    span
}

/// The 304 of a client that holds the tag of this answer.
fn not_modified(
    state: &AppState,
    set: Option<&FlagSetState>,
    memo_key: Option<Key>,
    headers: &HeaderMap,
    wanted: &BTreeSet<String>,
) -> Option<Response> {
    let (set, key) = (set?, memo_key?);
    let response = state.settings.tag_memo.not_modified(key, headers)?;
    count_usage(state, Some(set), wanted);
    Some(response)
}

/// The answer of a bulk evaluation.
fn answer_bulk(
    state: &AppState,
    outcomes: &[(&str, Outcome<'_>)],
    memo_key: Option<Key>,
    headers: &HeaderMap,
) -> Response {
    let legacy_only = state.settings.disable_semaphore_metadata;
    let memo = &state.settings.tag_memo;
    let bytes = bulk_body(outcomes, legacy_only);
    let tag = tag_of(&bytes);
    if let Some(key) = memo_key {
        memo.put(key, &tag);
    }
    if matches_tag(headers, tag.as_bytes()) {
        return not_modified_with(&tag);
    }
    let mut response = Response {
        status: 200,
        headers: HeaderMap::new(),
        body: bytes,
    };
    push(&mut response.headers, CONTENT_TYPE, JSON);
    push(&mut response.headers, ETAG, &tag);
    response
}
