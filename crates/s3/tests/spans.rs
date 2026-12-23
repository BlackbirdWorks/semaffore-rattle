//! The client spans of the S3 calls of a flag source pass, against a scripted S3 server (Go `TestS3Store_Spans`), and
//! the port of semaffore's `tests/s3_spans.rs` as far as the loader goes.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use common::{answer, server, World, STATIC};
use sr_core::loader::{Loader, LoaderConfig, SetSource};
use sr_core::source::{Source, SourceError};
use sr_core::state::{Registry, Status};
use sr_core::trace::{
    Attr, Component, Parent, PassTrace, ServerStart, SharedTracer, Span, SpanEnd, SpanKind, Trace,
    Tracer,
};

/// What a span was when it ended.
#[derive(Debug, Clone)]
struct Ended {
    id: u64,
    parent: Option<u64>,
    name: String,
    kind: Option<SpanKind>,
    status: &'static str,
    described: String,
    attributes: BTreeMap<String, Attr>,
}

#[derive(Default)]
struct Book {
    ended: Mutex<Vec<Ended>>,
    next: AtomicU64,
}

impl Book {
    fn open(
        self: &Arc<Self>,
        name: &str,
        parent: Option<u64>,
        kind: Option<SpanKind>,
    ) -> Box<dyn Span> {
        Box::new(Open {
            book: Arc::clone(self),
            span: Some(Ended {
                id: self.next.fetch_add(1, Ordering::Relaxed),
                parent,
                name: name.to_owned(),
                kind,
                status: "unset",
                described: String::new(),
                attributes: BTreeMap::new(),
            }),
        })
    }

    fn spans(&self) -> Vec<Ended> {
        self.ended.lock().expect("spans").clone()
    }

    fn named(&self, name: &str) -> Vec<Ended> {
        self.spans()
            .into_iter()
            .filter(|span| span.name == name)
            .collect()
    }
}

struct Open {
    book: Arc<Book>,
    span: Option<Ended>,
}

impl Open {
    fn with(&mut self, change: impl FnOnce(&mut Ended)) {
        if let Some(span) = self.span.as_mut() {
            change(span);
        }
    }

    fn end(&mut self) {
        if let Some(span) = self.span.take() {
            self.book.ended.lock().expect("spans").push(span);
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.end();
    }
}

struct Under {
    book: Arc<Book>,
    parent: u64,
}

impl Parent for Under {
    fn child(&self, name: &str, kind: SpanKind) -> Box<dyn Span> {
        self.book.open(name, Some(self.parent), Some(kind))
    }
}

impl Span for Open {
    fn finish(&mut self, _end: SpanEnd) {
        self.end();
    }

    fn trace(&self) -> Trace {
        self.span.as_ref().map_or_else(Trace::off, |span| {
            Trace::on(Arc::new(Under {
                book: Arc::clone(&self.book),
                parent: span.id,
            }))
        })
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.with(|span| {
            span.attributes.insert(key.to_owned(), value);
        });
    }

    fn fail(&mut self, description: &str) {
        self.with(|span| {
            span.status = "error";
            description.clone_into(&mut span.described);
        });
    }

    fn ok(&mut self) {
        self.with(|span| span.status = "ok");
    }
}

struct Recording(Arc<Book>);

impl Tracer for Recording {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _path: &str) -> bool {
        false
    }

    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        self.0.open(start.method, None, None)
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.0
            .open(&format!("{} {operation}", component.name()), None, None)
    }
}

/// A source over the scripted server with its spans recorded, and the tracer that follows its passes.
struct Traced {
    book: Arc<Book>,
    pass: PassTrace,
    followed: SharedTracer,
}

fn traced() -> Traced {
    let book = Arc::new(Book::default());
    let pass = PassTrace::default();
    let followed = pass.follow(Arc::new(Recording(Arc::clone(&book))));
    Traced {
        book,
        pass,
        followed,
    }
}

fn ok(body: &str) -> Vec<u8> {
    answer(200, "ETag: \"e\"\r\n", body)
}

#[derive(Clone, Copy)]
enum Call {
    List,
    Read,
}

const LISTING: &str = "<ListBucketResult></ListBucketResult>";

#[test]
fn each_operation_of_a_pass_is_one_client_span() {
    struct Case {
        name: &'static str,
        call: Call,
        steps: Vec<Vec<u8>>,
        want: (&'static str, &'static str, &'static str),
    }
    let denied = || {
        answer(
            403,
            "",
            "<Error><Code>AccessDenied</Code><Message>hidden-text</Message></Error>",
        )
    };
    let internal = || answer(500, "", "<Error><Code>InternalError</Code></Error>");
    let cases = [
        Case {
            name: "GetObject",
            call: Call::Read,
            steps: vec![ok("hidden-content")],
            want: ("S3.GetObject", "GetObject", "ok"),
        },
        Case {
            name: "GetObject retried once is still one span",
            call: Call::Read,
            steps: vec![internal(), ok("hidden-content")],
            want: ("S3.GetObject", "GetObject", "ok"),
        },
        Case {
            name: "ListObjectsV2",
            call: Call::List,
            steps: vec![ok(LISTING)],
            want: ("S3.ListObjectsV2", "ListObjectsV2", "ok"),
        },
        Case {
            name: "a denied request ends its span with an error",
            call: Call::Read,
            steps: vec![denied()],
            want: ("S3.GetObject", "GetObject", "error"),
        },
        Case {
            name: "a denied listing ends its span with an error",
            call: Call::List,
            steps: vec![denied()],
            want: ("S3.ListObjectsV2", "ListObjectsV2", "error"),
        },
    ];
    for case in cases {
        let world = World::new();
        let traced = traced();
        let (endpoint, requests) = server(case.steps);
        let store = world
            .source(&endpoint, STATIC)
            .with_pass_trace(traced.pass.clone());
        let mut root = traced.followed.background(Component::FlagSource, "poll");
        world.rt.block_on(async {
            match case.call {
                Call::List => drop(store.list("hidden-prefix").await),
                Call::Read => drop(store.read("hidden-key").await),
            }
        });
        root.finish(SpanEnd::default());
        assert!(!traced.pass.current().is_on(), "{}: ended", case.name);

        let spans = traced.book.spans();
        assert_eq!(spans.len(), 2, "{}: {spans:?}", case.name);
        let root = traced.book.named("flagsource poll").remove(0);
        let (name, method, status) = case.want;
        let call = traced.book.named(name).remove(0);
        let attributes: BTreeMap<String, Attr> = [
            ("rpc.method", method),
            ("rpc.service", "S3"),
            ("rpc.system", "aws-api"),
        ]
        .map(|(k, v)| (k.to_owned(), Attr::Str(v.to_owned())))
        .into();
        assert_eq!(
            (call.kind, call.parent, call.status, &call.attributes),
            (Some(SpanKind::Client), Some(root.id), status, &attributes),
            "{}",
            case.name
        );
        assert_eq!(call.described, "", "{}: no description", case.name);
        // as the SDK under semaffore, which injects no propagation header
        for request in requests.try_iter() {
            let request = request.to_ascii_lowercase();
            assert!(!request.contains("traceparent"), "{}", case.name);
        }
    }
}

/// What an error answer is (Go `classifyS3`): a client error is the store's refusal of that object or listing, unless
/// the service names a throttle or a signature that will be good again; a missing bucket is a refusal too.
#[test]
fn an_error_answer_is_a_refusal_a_miss_or_a_failure() {
    struct Case {
        name: &'static str,
        status: u16,
        code: &'static str,
        read: SourceError,
        list: SourceError,
    }
    let case = |name, status, code, read, list| Case {
        name,
        status,
        code,
        read,
        list,
    };
    let denied = || SourceError::Denied;
    let failed = || SourceError::failed("service");
    let cases = [
        case("access denied", 403, "AccessDenied", denied(), denied()),
        case(
            "another client error",
            400,
            "InvalidRequest",
            denied(),
            denied(),
        ),
        case("a missing bucket", 404, "NoSuchBucket", denied(), denied()),
        case(
            "a 404 that names no bucket",
            404,
            "NoSuchKey",
            SourceError::NotFound,
            SourceError::failed("bucket not found"),
        ),
        case("an expired token", 400, "ExpiredToken", failed(), failed()),
        case(
            "a skewed clock",
            403,
            "RequestTimeTooSkewed",
            failed(),
            failed(),
        ),
        case("a throttle code", 400, "Throttling", failed(), failed()),
        case("too many requests", 429, "Other", failed(), failed()),
        case("a server error", 500, "InternalError", failed(), failed()),
    ];
    for case in cases {
        let body = format!("<Error><Code>{}</Code></Error>", case.code);
        for (call, want) in [(Call::Read, case.read), (Call::List, case.list)] {
            let world = World::new();
            // one answer for each attempt
            let (endpoint, _requests) = server(vec![answer(case.status, "", &body); 3]);
            let store = world.source(&endpoint, STATIC);
            let got = world.rt.block_on(async {
                match call {
                    Call::Read => store.read("hidden-key").await.err(),
                    Call::List => store.list("hidden-prefix").await.err(),
                }
            });
            assert_eq!(got, Some(want), "{}", case.name);
        }
    }
}

/// The S3 sources of the lanes share one [`PassTrace`]: two passes that run at the same time keep their own calls,
/// also after the other one ended.
#[test]
fn two_passes_at_once_keep_their_own_calls() {
    let world = World::new();
    let traced = traced();
    let (endpoint, _requests) = server(vec![ok(LISTING), ok("hidden-content"), ok(LISTING)]);
    let store = Arc::new(
        world
            .source(&endpoint, STATIC)
            .with_pass_trace(traced.pass.clone()),
    );
    let turn = Arc::new(sr_rt::Barrier::new(2));

    let (followed, shared, turns) = (
        Arc::clone(&traced.followed),
        Arc::clone(&store),
        Arc::clone(&turn),
    );
    let lists = world.rt.spawn(async move {
        let mut root = followed.background(Component::FlagSource, "a");
        turns.wait().await; // both passes are open
        turns.wait().await;
        drop(shared.list("hidden-prefix").await);
        turns.wait().await; // the other lane reads
        turns.wait().await; // and its pass ends
        drop(shared.list("hidden-prefix").await);
        root.finish(SpanEnd::default());
    });
    let followed = Arc::clone(&traced.followed);
    let reads = world.rt.spawn(async move {
        turn.wait().await;
        let mut root = followed.background(Component::FlagSource, "b");
        turn.wait().await;
        turn.wait().await;
        drop(store.read("hidden-key").await);
        root.finish(SpanEnd::default());
        turn.wait().await;
    });
    world.rt.block_on(async {
        lists.await.expect("lists");
        reads.await.expect("reads");
    });

    let root = |name: &str| traced.book.named(name).remove(0).id;
    let parents = |name: &str| -> Vec<Option<u64>> {
        traced
            .book
            .named(name)
            .iter()
            .map(|span| span.parent)
            .collect()
    };
    let (a, b) = (Some(root("flagsource a")), Some(root("flagsource b")));
    assert_eq!(
        (parents("S3.ListObjectsV2"), parents("S3.GetObject")),
        (vec![a, a], vec![b])
    );
    assert_eq!(world.rt.alive_tasks(), 0);
}

/// semaphore `lane.list`: a listing that passes its key bound asks for no further page.
#[test]
fn a_listing_stops_at_the_page_that_passes_its_key_bound() {
    let page = |key: &str, next: &str| {
        ok(&format!(
            "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>{key}</Key><ETag>e</ETag></Contents>\
             <NextContinuationToken>{next}</NextContinuationToken></ListBucketResult>"
        ))
    };
    let world = World::new();
    // the server answers two requests only: a third one would fail the listing
    let (endpoint, _requests) = server(vec![page("p/a", "1"), page("p/b", "2")]);
    let store = world.source(&endpoint, STATIC);
    let (found, paged) = world.rt.block_on(store.list_bounded("p/", 1));
    let keys: Vec<String> = found.expect("found").into_iter().map(|o| o.key).collect();
    assert_eq!(
        (keys, paged),
        (vec!["p/a".to_owned(), "p/b".to_owned()], true)
    );
}

#[test]
fn the_first_pass_has_a_listing_span_and_the_pass_attributes() {
    let world = World::new();
    let traced = traced();
    let (endpoint, _requests) = server(vec![ok(LISTING)]);
    let store = world
        .source(&endpoint, STATIC)
        .with_pass_trace(traced.pass.clone());
    let source: Arc<dyn Source> = Arc::new(store);
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "store".to_owned(),
            prefix: Some("flagsets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let mut loader = Loader::new(
        &world.rt.handle(),
        config,
        BTreeMap::from([("store".to_owned(), source)]),
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    )
    .with_tracer(Arc::clone(&traced.followed));
    world.rt.block_on(loader.pass());

    let pass = traced.book.named("flagsource poll").remove(0);
    let listing = traced.book.named("S3.ListObjectsV2").remove(0);
    assert_eq!(listing.parent, Some(pass.id));
    for name in [
        "semaphore.flagsource.connections",
        "semaphore.flagsource.prefixes",
        "semaphore.flagsource.result",
        "semaphore.flagsource.incomplete",
    ] {
        assert!(pass.attributes.contains_key(name), "{name}: {pass:?}");
    }
}
