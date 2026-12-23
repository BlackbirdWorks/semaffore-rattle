//! Ids are never zero and come from the source handed in.

use sr_otel::{new_span_id, new_trace_id, IdSource, SystemIds};

/// Fills with one byte value, or refuses.
struct Fixed(Option<u8>);

impl IdSource for Fixed {
    fn fill(&self, buffer: &mut [u8]) -> bool {
        self.0.is_some_and(|byte| {
            buffer.fill(byte);
            true
        })
    }
}

#[test]
fn an_id_is_drawn_from_the_source_and_never_zero() {
    struct Case {
        name: &'static str,
        byte: Option<u8>,
        want_trace: Option<&'static str>,
        want_span: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "bytes",
            byte: Some(0xab),
            want_trace: Some("abababababababababababababababab"),
            want_span: Some("abababababababab"),
        },
        Case {
            name: "only zeros",
            byte: Some(0),
            want_trace: None,
            want_span: None,
        },
        Case {
            name: "no random bytes",
            byte: None,
            want_trace: None,
            want_span: None,
        },
    ];
    for case in cases {
        let source = Fixed(case.byte);
        let trace = new_trace_id(&source).map(|id| id.to_string());
        let span = new_span_id(&source).map(|id| id.to_string());
        assert_eq!(trace.as_deref(), case.want_trace, "{}", case.name);
        assert_eq!(span.as_deref(), case.want_span, "{}", case.name);
    }
}

#[test]
fn the_system_source_gives_distinct_ids() {
    let first = new_trace_id(&SystemIds);
    assert!(first.is_some());
    assert_ne!(first, new_trace_id(&SystemIds));
}
