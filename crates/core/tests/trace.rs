//! The tracing port against a tracer that records.
#![allow(clippy::unwrap_used)]

mod support;

use std::sync::{Arc, Mutex};

use sr_core::trace::{
    traced, Attr, BackgroundSpan, Child, Component, Parent, PassTrace, ServerStart, SharedTracer,
    Span, SpanEnd, SpanKind, SpanLink, Trace, Tracer,
};
use support::run;

type Seen = Arc<Mutex<Vec<String>>>;

struct Recording {
    seen: Seen,
    records: bool,
}

struct Recorded {
    seen: Seen,
    name: String,
    records: bool,
}

struct Under(Seen, String);

impl Parent for Under {
    fn child(&self, name: &str, kind: SpanKind) -> Box<dyn Span> {
        let name = format!("{}/{name}", self.1);
        self.0
            .lock()
            .unwrap()
            .push(format!("start {name} {kind:?}"));
        Box::new(Recorded {
            seen: Arc::clone(&self.0),
            name,
            records: true,
        })
    }

    fn link(&self) -> Option<SpanLink> {
        SpanLink::new([1; 16], [2; 8], 1)
    }
}

impl Recorded {
    fn note(&self, what: &str) {
        self.seen
            .lock()
            .unwrap()
            .push(format!("{} {what}", self.name));
    }
}

impl Span for Recorded {
    fn finish(&mut self, end: SpanEnd) {
        self.note(&format!("end failed={}", end.failed));
    }

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(Under(Arc::clone(&self.seen), self.name.clone())))
    }

    fn is_recording(&self) -> bool {
        self.records
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.note(&format!("set {key}={value:?}"));
    }

    fn fail(&mut self, description: &str) {
        self.note(&format!("fail {description}"));
    }

    fn ok(&mut self) {
        self.note("ok");
    }
}

impl Tracer for Recording {
    fn trusted_caller(&self) -> bool {
        true
    }

    fn skips(&self, path: &str) -> bool {
        path == "/health"
    }

    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        self.background(Component::ConfigSync, start.method)
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        let name = format!("{} {operation}", component.name());
        self.seen.lock().unwrap().push(format!("start {name}"));
        Box::new(Recorded {
            seen: Arc::clone(&self.seen),
            name,
            records: self.records,
        })
    }
}

fn recording(records: bool) -> (SharedTracer, Seen) {
    let seen = Seen::default();
    let tracer = Arc::new(Recording {
        seen: Arc::clone(&seen),
        records,
    });
    (tracer, seen)
}

fn told(seen: &Seen) -> Vec<String> {
    std::mem::take(&mut *seen.lock().unwrap())
}

#[test]
fn the_components_are_named_as_the_go_relay_names_them() {
    let rows = [
        (Component::FlagSource, "flagsource"),
        (Component::Exporter, "exporter"),
        (Component::Segments, "segments"),
        (Component::ConfigSync, "configsync"),
    ];
    for (component, want) in rows {
        assert_eq!(component.name(), want);
    }
}

#[test]
fn a_link_needs_both_ids() {
    assert!(SpanLink::new([0; 16], [1; 8], 1).is_none());
    assert!(SpanLink::new([1; 16], [0; 8], 1).is_none());
    let link = SpanLink::new([1; 16], [2; 8], 1).unwrap();
    assert_eq!(
        (link.trace_id(), link.span_id(), link.trace_flags()),
        ([1; 16], [2; 8], 1)
    );
}

#[test]
fn with_tracing_off_there_is_nothing() {
    let trace = Trace::off();
    assert!(!trace.is_on());
    assert!(trace.link().is_none());
    let mut child = trace.child("flagEvaluation", SpanKind::Internal);
    assert!(!child.is_on());
    assert!(!child.trace().is_on());
    child.set("k", Attr::Bool(true));
    child.set_named("k", Attr::Int(1));
    child.set_with("k", || Attr::Int(1));
    child.fail("x");
    child.ok();
    child.record_exception("t", "m");
    assert!(!Child::default().is_on());
    assert_eq!(format!("{trace:?}"), "Trace(false)");
}

#[test]
fn a_child_span_takes_what_it_is_told() {
    let (tracer, seen) = recording(true);
    let root = tracer.background(Component::Exporter, "flush");
    let trace = root.trace();
    assert!(trace.is_on());
    assert!(trace.link().is_some());
    let mut child = trace.child("send", SpanKind::Client);
    assert!(child.is_on());
    assert!(child.trace().is_on());
    child.set("k", Attr::Str("v".to_owned()));
    child.set_named("ignored by default", Attr::Int(1));
    child.set_with("w", || Attr::Strs(Vec::new()));
    child.fail("down");
    child.ok();
    child.record_exception("t", "m");
    assert_eq!(
        told(&seen),
        [
            "start exporter flush",
            "start exporter flush/send Client",
            "exporter flush/send set k=Str(\"v\")",
            "exporter flush/send set w=Strs([])",
            "exporter flush/send fail down",
            "exporter flush/send ok",
        ]
    );
}

#[test]
fn a_background_span_ends_with_the_outcome() {
    let (tracer, seen) = recording(true);
    let mut span =
        BackgroundSpan::start(Some(&tracer), Component::Exporter, "flush", "flush failed");
    assert!(span.is_recording());
    assert!(span.trace().is_on());
    span.set("n", Attr::Int(1));
    span.set_with("m", || Attr::Float(0));
    assert_eq!(format!("{span:?}"), "BackgroundSpan { active: true, .. }");
    span.finish(true);
    BackgroundSpan::start(Some(&tracer), Component::Segments, "poll", "incomplete")
        .finish_failed("failed");
    drop(BackgroundSpan::start(
        Some(&tracer),
        Component::Segments,
        "poll",
        "incomplete",
    ));
    assert_eq!(
        told(&seen),
        [
            "start exporter flush",
            "exporter flush set n=Int(1)",
            "exporter flush set m=Float(0)",
            "exporter flush fail flush failed",
            "exporter flush end failed=false",
            "start segments poll",
            "segments poll fail failed",
            "segments poll end failed=false",
            "start segments poll",
            "segments poll end failed=false",
        ]
    );
    let mut off = BackgroundSpan::start(None, Component::Exporter, "flush", "flush failed");
    assert!(!off.is_recording());
    assert!(!off.trace().is_on());
    off.set("n", Attr::Int(1));
    off.set_with("m", || Attr::Int(1));
    off.finish(false);
}

#[test]
fn a_span_that_does_not_record_is_not_told_the_costly_values() {
    let (tracer, seen) = recording(false);
    let mut span = BackgroundSpan::start(Some(&tracer), Component::Exporter, "flush", "x");
    span.set_with("m", || Attr::Int(1));
    span.finish(false);
    assert_eq!(
        told(&seen),
        ["start exporter flush", "exporter flush end failed=false"]
    );
}

#[test]
fn traced_work_runs_in_a_root_span() {
    run(|_| async {
        let (tracer, seen) = recording(true);
        let got = traced(
            Some(&tracer),
            Component::Segments,
            "refresh",
            async { 7 },
            |n| *n > 1,
        )
        .await;
        assert_eq!(got, 7);
        assert_eq!(
            told(&seen),
            [
                "start segments refresh",
                "segments refresh fail ",
                "segments refresh end failed=false",
            ]
        );
    });
}

#[test]
fn a_pass_trace_holds_the_root_span_of_a_pass_while_it_is_open() {
    let (tracer, seen) = recording(true);
    let pass = PassTrace::default();
    assert!(!pass.current().is_on());
    assert!(!pass.current_segments().is_on());
    let followed = pass.follow(tracer);
    assert!(followed.trusted_caller());
    assert!(followed.skips("/health"));

    let exporter = followed.background(Component::Exporter, "flush");
    assert!(!pass.current().is_on(), "only passes are followed");
    drop(exporter);

    let mut flags = followed.background(Component::FlagSource, "poll");
    let segments = followed.background_linked(Component::Segments, "refresh", &[]);
    assert!(pass.current().is_on());
    assert!(pass.current_segments().is_on());
    drop(pass.current().child("list", SpanKind::Client));
    assert!(flags.is_recording());
    flags.set("k", Attr::Int(1));
    flags.fail("x");
    flags.ok();
    flags.record_exception("t", "m");
    assert!(flags.link().is_none());
    assert!(flags.trace().is_on());
    flags.finish(SpanEnd::default());
    assert!(!pass.current().is_on(), "finish clears it");
    drop(segments);
    assert!(!pass.current_segments().is_on(), "drop clears it");
    let server = followed.server(&ServerStart {
        method: "GET",
        route: None,
        path: "/",
        host: "h",
        peer: None,
        client: None,
        user_agent: None,
        http_version: "1.1",
        traceparent: None,
        tracestate: None,
    });
    assert!(server.is_recording());
    assert!(told(&seen).contains(&"start flagsource poll/list Client".to_owned()));
}

#[test]
fn a_pass_is_told_apart_by_the_task_that_runs_it() {
    let (tracer, _) = recording(true);
    let task = Arc::new(Mutex::new(Some(1_u64)));
    let current = Arc::clone(&task);
    let pass = PassTrace::by_task(Arc::new(move || *current.lock().unwrap()));
    let span = pass
        .follow(tracer)
        .background(Component::FlagSource, "poll");
    assert!(pass.current().is_on());
    *task.lock().unwrap() = Some(2);
    assert!(!pass.current().is_on(), "another task has no pass");
    *task.lock().unwrap() = Some(1);
    drop(span);
    assert!(!pass.current().is_on());
}

#[test]
fn passes_that_run_at_the_same_time_each_have_their_own_trace() {
    run(|handle| async move {
        let (tracer, seen) = recording(true);
        let pass = PassTrace::default();
        let followed = pass.follow(tracer);
        let opened = Arc::new(sr_rt::Barrier::new(2));
        let told_both = Arc::new(sr_rt::Barrier::new(2));
        let tasks: Vec<_> = ["first", "second"]
            .into_iter()
            .map(|operation| {
                let (pass, followed) = (pass.clone(), Arc::clone(&followed));
                let (opened, told_both) = (Arc::clone(&opened), Arc::clone(&told_both));
                handle.spawn(async move {
                    let span = followed.background(Component::FlagSource, operation);
                    opened.wait().await;
                    drop(pass.current().child(operation, SpanKind::Client));
                    // neither pass ends before both have told their call
                    told_both.wait().await;
                    drop(span);
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        let seen = told(&seen);
        for operation in ["first", "second"] {
            let want = format!("start flagsource {operation}/{operation} Client");
            assert!(seen.contains(&want), "{operation}: {seen:?}");
        }
    });
}
