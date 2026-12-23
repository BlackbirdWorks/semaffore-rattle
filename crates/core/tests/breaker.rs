//! The circuit breaker of a lookup segment: the rows of semaphore's `TestBreaker` (`resolver/internal/breaker`), and
//! the breaker in front of the store of a segment.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

use std::sync::Arc;
use std::time::Duration;

use sr_core::segments::{Breaker, BreakerState, BreakerTuning, Outcome};

use BreakerState::{Closed, HalfOpen, Open};
use Outcome::{Failure, Neutral, Success};

const COOLDOWN: Duration = Duration::from_secs(10);

/// One call to the breaker: an allow (with whether it lets the call through), or a result reported with the generation
/// of the latest allow (`Stale`: of the first one).
#[derive(Clone, Copy)]
enum Step {
    Allow(u64, bool),
    Record(u64, Outcome),
    Stale(u64, Outcome),
}

type Row = (Step, BreakerState, u32);

/// The named steps of semaphore's `TestBreaker`, with the state and the failure count after each.
fn breaker_cases() -> Vec<(&'static str, Vec<Row>)> {
    use Step::{Allow, Record, Stale};
    let first: [Row; 2] = [(Allow(0, true), Closed, 0), (Record(0, Failure), Closed, 1)];
    let opens: [Row; 2] = [(Allow(0, true), Closed, 1), (Record(0, Failure), Open, 2)];
    let probe: Row = (Allow(10_000, true), HalfOpen, 2);
    let after = |parts: &[&[Row]]| parts.concat();
    vec![
        (
            "closed counts consecutive failures and opens at the threshold",
            after(&[
                &first,
                &[(Allow(1, true), Closed, 1), (Record(1, Success), Closed, 0)],
                &first,
                &opens,
            ]),
        ),
        (
            "a neutral result neither counts nor resets",
            after(&[
                &first,
                &[(Allow(0, true), Closed, 1), (Record(0, Neutral), Closed, 1)],
                &opens,
            ]),
        ),
        (
            "open refuses until the cool-down, then lets exactly one probe through",
            after(&[
                &first,
                &opens,
                &[
                    (Allow(5_000, false), Open, 2),
                    (Allow(9_999, false), Open, 2),
                    probe,
                    (Allow(10_000, false), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a successful probe closes the breaker and resets the count",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Record(11_000, Success), Closed, 0),
                    (Allow(11_000, true), Closed, 0),
                ],
            ]),
        ),
        (
            "a failed probe reopens the breaker for a whole cool-down",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Record(12_000, Failure), Open, 2),
                    (Allow(21_000, false), Open, 2),
                    (Allow(22_000, true), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a probe that learns nothing lets the next call probe again",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Record(11_000, Neutral), HalfOpen, 2),
                    (Allow(11_000, true), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a result of an older generation is not the result of the probe",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Stale(11_000, Success), HalfOpen, 2),
                    (Stale(11_000, Failure), HalfOpen, 2),
                    (Allow(11_000, false), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a result that arrives while the breaker is open changes nothing",
            after(&[
                &first,
                &opens,
                &[(Stale(1, Success), Open, 2), (Stale(1, Failure), Open, 2)],
            ]),
        ),
    ]
}

#[test]
fn the_breaker_opens_probes_and_closes_as_semaphores_does() {
    use Step::{Allow, Record, Stale};
    let ms = Duration::from_millis;
    for (name, steps) in breaker_cases() {
        let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN)));
        let mut generations: Vec<u64> = Vec::new();
        for (at, (step, state, failures)) in steps.into_iter().enumerate() {
            match step {
                Allow(now, want) => {
                    let got = breaker.allow(ms(now));
                    assert_eq!(got.is_some(), want, "{name}: step {at}");
                    generations.extend(got);
                }
                Record(now, outcome) | Stale(now, outcome) => {
                    let generation = if matches!(step, Stale(..)) {
                        generations.first()
                    } else {
                        generations.last()
                    };
                    let generation = generation.copied().unwrap_or_default();
                    breaker.record(generation, outcome, ms(now));
                }
            }
            assert_eq!(
                (breaker.state(), breaker.failures()),
                (state, failures),
                "{name}: step {at}"
            );
        }
    }
}

#[test]
fn of_many_tasks_at_the_half_open_moment_exactly_one_probes() {
    const TASKS: usize = 64;
    let mut runtime = sr_rt::Runtime::new(4).unwrap();
    let handle = runtime.handle();
    runtime.block_on(async {
        for round in 0..50 {
            let breaker = Arc::new(Breaker::new(BreakerTuning::new(Some(1), Some(COOLDOWN))));
            let generation = breaker.allow(Duration::ZERO).unwrap();
            breaker.record(generation, Failure, Duration::ZERO);
            let (start, started) = sr_rt::watch::channel(false);
            let mut tasks = sr_rt::JoinSet::new(&handle);
            for _ in 0..TASKS {
                let breaker = Arc::clone(&breaker);
                let mut started = started.clone();
                tasks.spawn(async move {
                    started.wait_for(|go| *go).await.unwrap();
                    breaker.allow(COOLDOWN)
                });
            }
            start.send(true).unwrap();
            let mut probes = 0;
            while let Some(allowed) = tasks.join_next().await {
                probes += usize::from(allowed.unwrap().is_some());
            }
            assert_eq!((probes, breaker.state()), (1, HalfOpen), "round {round}");
        }
    });
    assert_eq!(runtime.alive_tasks(), 0, "a task of the test is left");
    runtime.shutdown(Duration::from_secs(30));
}

/// semaphore `TestBreaker_Revive`: a revived open breaker probes before its cool-down, once; a failed probe opens it
/// for a whole cool-down again.
#[test]
fn a_revived_breaker_probes_at_once_and_once() {
    struct Case {
        name: &'static str,
        revive: bool,
        probe: Outcome,
        /// Allowed while open, the state after, and allowed again a second later.
        want: (bool, BreakerState, bool),
    }
    let case = |name, revive, probe, want| Case {
        name,
        revive,
        probe,
        want,
    };
    let cases = [
        case("not revived", false, Failure, (false, Open, false)),
        case(
            "revived, the probe fails",
            true,
            Failure,
            (true, Open, false),
        ),
        case(
            "revived, the probe succeeds",
            true,
            Success,
            (true, Closed, true),
        ),
    ];
    let second = Duration::from_secs(1);
    for case in cases {
        let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN)));
        for _ in 0..2 {
            let generation = breaker.allow(Duration::ZERO).unwrap();
            breaker.record(generation, Failure, Duration::ZERO);
        }
        if case.revive {
            breaker.revive();
        }
        let probe = breaker.allow(second);
        if let Some(generation) = probe {
            breaker.record(generation, case.probe, second);
        }
        let got = (
            probe.is_some(),
            breaker.state(),
            breaker.allow(second * 2).is_some(),
        );
        assert_eq!(got, case.want, "{}", case.name);
    }
    let closed = Breaker::new(BreakerTuning::default());
    closed.revive();
    assert_eq!(closed.state(), Closed);
}
