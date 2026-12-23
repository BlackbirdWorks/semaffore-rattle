//! What the original leaves to the tests of other crates: the texts of the findings, segment terms, the query set,
//! scheduled steps that edit rules and the JSON form of metadata.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod support;

use sr_config::{Flags, SpanHeaderError};
use sr_eval::schedule::with_due_steps;
use sr_eval::{
    evaluate, Context, EvalInputs, FindingKind, FlagFinding, PreparedFlag, Queries, SegmentStatus,
};
use sr_rules::{NoSegments, SegmentAnswer, SegmentLookup, SegmentState};
use support::{attrs, show, Fixed};

#[test]
fn findings_read_as_the_original_writes_them() {
    use FindingKind as Kind;
    let text = || "x".to_owned();
    let cases = [
        (Kind::NoVariations, "no variation available"),
        (Kind::NilVariationValue(text()), "nil value for variation x"),
        (
            Kind::VariationTypeMismatch,
            "all variations should have the same type",
        ),
        (
            Kind::NonFiniteNumber,
            "a number that JSON cannot carry (NaN or infinity)",
        ),
        (
            Kind::NonStringKey,
            "a map key that JSON cannot carry (only a string or an integer can be one)",
        ),
        (Kind::MissingDefaultRule, "missing default rule"),
        (Kind::ImpossibleToReturnValue, "impossible to return value"),
        (
            Kind::SegmentInDefaultRule,
            "segment terms are not allowed in the defaultRule",
        ),
        (Kind::MissingQuery, "each targeting should have a query"),
        (Kind::InvalidQuery(text()), "invalid query: x"),
        (Kind::InvalidJsonLogic, "invalid jsonlogic query"),
        (
            Kind::PercentagesEmpty,
            "invalid percentages: should not be empty",
        ),
        (Kind::InvalidPercentage(text()), "invalid percentage: x"),
        (
            Kind::PercentageVariationUnknown(text()),
            "invalid percentage: variation x does not exist",
        ),
        (
            Kind::PercentageSumZero,
            "invalid percentages: should not be equal to 0",
        ),
        (
            Kind::PercentageSumTooLarge(5e6),
            "invalid percentages: the sum (5000000) is too large",
        ),
        (
            Kind::ProgressiveStepsRequired,
            "invalid progressive rollout, initial and end steps are required",
        ),
        (
            Kind::ProgressiveDateRequired,
            "invalid progressive rollout, a step needs a date",
        ),
        (
            Kind::ProgressiveVariationRequired,
            "invalid progressive rollout, a step needs a variation",
        ),
        (
            Kind::RolloutInitialNotLowerThanEnd,
            "invalid progressive rollout, initial percentage should be lower than end percentage",
        ),
        (
            Kind::ProgressiveEndVariationUnknown(text()),
            "invalid progressive rollout, end variation x does not exist",
        ),
        (
            Kind::ProgressiveInitialVariationUnknown(text()),
            "invalid progressive rollout, initial variation x does not exist",
        ),
        (
            Kind::InvalidVariation(text()),
            "invalid variation: x does not exist",
        ),
        (Kind::DuplicatedRuleName(text()), "duplicated rule name: x"),
        (
            Kind::SpanMetadataKey,
            "spanAttributes: a metadata key can not be empty",
        ),
        (
            Kind::StepSpanAttributes,
            "a scheduled step cannot set spanAttributes",
        ),
        (
            Kind::IncompleteMergedRollout,
            "the progressive rollout is incomplete once the steps are applied",
        ),
    ];
    for (kind, want) in cases {
        let finding = FlagFinding {
            flag: "f".to_owned(),
            path: "defaultRule".to_owned(),
            kind,
        };
        assert_eq!(finding.to_string(), format!("flag f: defaultRule: {want}"));
    }
    let header = sr_config::check_span_header("authorization", &[]).unwrap_err();
    let want = format!("spanAttributes: {header}");
    let _: &SpanHeaderError = &header;
    assert_eq!(Kind::SpanHeader(header).to_string(), want);
}

struct Stale;

impl SegmentLookup for Stale {
    fn answer(&self, _segment: &str, subject: Option<&sr_json::Value>) -> SegmentAnswer {
        SegmentAnswer {
            state: if subject.is_some() {
                SegmentState::Member
            } else {
                SegmentState::Unknown
            },
            status: SegmentStatus::Stale,
        }
    }
}

const SEGMENTED: &str = r#"
f:
  variations: {on: true, off: false}
  targeting:
    - {query: 'key in segment("beta")', variation: on}
    - {query: 'key in segment("beta") and role eq "x"', variation: on, onError: match}
  defaultRule: {variation: off}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      targeting: [{query: 'key in segment("late")', variation: on}]
"#;

#[test]
fn a_segment_term_is_looked_up_and_its_status_stops_caching() {
    let flags = Flags::from_yaml(SEGMENTED).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let flag = PreparedFlag::new(flags["f"].clone(), &queries);
    let ctx = Context {
        key: "u1".into(),
        ..Context::default()
    };
    let got = evaluate(&flag, "f", &ctx, EvalInputs::new(&Fixed, &Stale));
    assert_eq!(got.variation, "on");
    assert_eq!(got.segment_status, SegmentStatus::Stale);
    assert!(!got.cacheable);
}

#[test]
fn an_unknown_membership_matches_only_on_error_match() {
    let flags = Flags::from_yaml(SEGMENTED).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let flag = PreparedFlag::new(flags["f"].clone(), &queries);
    let cases = [("x", "on"), ("y", "off")];
    for (role, want) in cases {
        let ctx = Context {
            key: "u1".into(),
            attributes: attrs(&format!(r#"{{"role":"{role}"}}"#)),
            ..Context::default()
        };
        let got = evaluate(&flag, "f", &ctx, EvalInputs::new(&Fixed, &NoSegments));
        assert_eq!(got.variation, want, "{role}");
    }
}

#[test]
fn the_query_set_lists_terms_merges_and_counts_parses() {
    let flags = Flags::from_yaml(SEGMENTED).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let names: Vec<String> = queries
        .segment_terms(&flags["f"])
        .into_iter()
        .map(|term| term.name)
        .collect();
    assert_eq!(names, ["beta", "late"]);
    assert_eq!(queries.parses(), 3);
    let mut merged = Queries::default();
    merged.merge(&queries);
    assert_eq!(merged.parses(), 0);
    assert!(merged.get(r#" key in segment("late") "#).is_some());
}

#[test]
fn a_step_edits_the_named_rule_and_adds_a_default_rule() {
    let yaml = r#"
f:
  variations: {a: 1, b: 2}
  targeting:
    - {name: r, query: 'key eq "nobody"', variation: a, percentage: {a: 50, b: 50}}
  scheduledRollout:
    - date: 2000-01-01T00:00:00Z
      targeting:
        - {name: r, query: 'key eq "u1"', onError: match, percentage: {a: -1, b: 100}}
      defaultRule: {variation: a}
"#;
    let flags = Flags::from_yaml(yaml).unwrap().0;
    let stepped = with_due_steps(&flags["f"], i128::MAX).unwrap();
    let rule = &stepped.targeting.as_ref().unwrap()[0];
    assert_eq!(rule.query.as_deref(), Some(r#"key eq "u1""#));
    assert_eq!(rule.on_error, Some(sr_config::OnError::Match));
    assert_eq!(
        rule.percentage.as_ref().unwrap().keys().collect::<Vec<_>>(),
        ["b"]
    );
    assert_eq!(
        stepped.default_rule.as_ref().unwrap().variation.as_deref(),
        Some("a")
    );
}

#[test]
fn metadata_is_the_json_form_of_the_document() {
    let yaml = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  metadata: {n: null, l: [1, x], m: {k: true}, t: 2024-05-05T01:02:03Z}\n";
    let flags = Flags::from_yaml(yaml).unwrap().0;
    let flag = PreparedFlag::new(flags["f"].clone(), &Queries::default());
    let inputs = EvalInputs::new(&Fixed, &NoSegments);
    let got = evaluate(&flag, "f", &Context::default(), inputs);
    assert_eq!(
        show(&sr_json::Value::Object(got.metadata.clone())),
        r#"{"l":[1,"x"],"m":{"k":true},"n":null,"t":{"!timestamp":"2024-05-05T01:02:03Z"}}"#
    );
    assert_eq!(format!("{inputs:?}"), "EvalInputs { .. }");
}
