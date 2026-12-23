//! Property tests of the percentage rollout (`FuzzPercentageRollout` in semaphore): the shares come from a flag file and
//! the bucketing key from a request. A crash or a broken property found by a run becomes a row of `REGRESSIONS`.
//! The properties of the original run over a fixed-seed generator.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing, clippy::arithmetic_side_effects)]

use std::collections::BTreeMap;

use sr_eval::bucket::{hash, percentage_variation, MULTIPLIER};

const CASES: usize = 20_000;
const CORPUS: &str = include_str!("fuzz_seeds/FuzzPercentageRollout-2faecd1ecdc11932");

/// Rollouts that once broke a property, by name: flag key, bucketing key and the shares of `A`, `B`, `C`.
const REGRESSIONS: &[(&str, &str, &str, [f64; 3])] = &[];

/// xorshift64*.
struct Rng(u64);

impl Rng {
    fn word(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.word() % bound
    }

    /// Up to 24 characters that are no control characters.
    fn text(&mut self) -> String {
        let len = self.below(25);
        (0..len)
            .map(|_| {
                let code = if self.below(3) == 0 {
                    self.below(0x3_0000)
                } else {
                    32 + self.below(95)
                };
                char::from_u32(u32::try_from(code).unwrap())
                    .filter(|c| !c.is_control())
                    .unwrap_or('\u{feff}')
            })
            .collect()
    }

    fn share(&mut self) -> f64 {
        match self.below(5) {
            0 => 0.0,
            1 => 100.0,
            2 => (self.below(1 << 53) as f64) / ((1_u64 << 53) as f64) * 100.0,
            3 => self.below(100_001) as f64 / MULTIPLIER,
            _ => f64::from_bits(self.word()),
        }
    }
}

fn shares(values: [f64; 3]) -> BTreeMap<String, f64> {
    ["A", "B", "C"]
        .into_iter()
        .map(str::to_owned)
        .zip(values)
        .collect()
}

/// What the validation of a flag file lets through (and what Go's fuzz target skips): finite shares, none negative,
/// with a sum above zero whose bucket count fits 32 bits (a sum below one bucket gives a count of zero).
fn accepted(values: [f64; 3]) -> bool {
    let buckets: f64 = values.iter().sum::<f64>() * MULTIPLIER;
    values.iter().all(|v| v.is_finite() && *v >= 0.0)
        && buckets > 0.0
        && buckets <= f64::from(u32::MAX)
}

/// The served variation has a share.
fn serves_a_share(name: &str, flag: &str, key: &str, values: [f64; 3]) {
    if !accepted(values) {
        return;
    }
    let shares = shares(values);
    let served = percentage_variation(&shares, flag, key);
    let share = served.and_then(|name| shares.get(name));
    assert!(
        share.is_some_and(|s| *s > 0.0),
        "{name}: {flag:?} {key:?} {values:?}: served {served:?}"
    );
}

/// The values of a Go corpus file: the texts (no escapes are used) and the floats.
fn corpus(file: &str) -> (Vec<String>, Vec<f64>) {
    let mut lines = file.lines();
    assert_eq!(lines.next(), Some("go test fuzz v1"));
    let (mut texts, mut floats) = (Vec::new(), Vec::new());
    for line in lines.filter(|line| !line.is_empty()) {
        if let Some(inner) = line.strip_prefix("string(\"") {
            let body = inner.strip_suffix("\")").expect("a string");
            assert!(!body.contains('\\'), "escape in {body}");
            texts.push(body.to_owned());
        } else {
            let inner = line.strip_prefix("float64(").expect("a float");
            floats.push(inner.strip_suffix(')').unwrap().parse().unwrap());
        }
    }
    (texts, floats)
}

#[test]
fn the_go_corpus_and_seeds_serve_a_share() {
    struct Case {
        name: &'static str,
        flag: &'static str,
        key: &'static str,
        values: [f64; 3],
    }
    let (texts, floats) = corpus(CORPUS);
    let ([key, flag], [a, b, c]) = (texts.as_slice(), floats.as_slice()) else {
        panic!("unexpected corpus shape: {texts:?} {floats:?}");
    };
    serves_a_share("the go corpus", flag, key, [*a, *b, *c]);
    let cases = [
        Case {
            name: "an uneven split",
            flag: "my-flag",
            key: "user-1",
            values: [10.0, 80.0, 10.0],
        },
        Case {
            name: "one share holds all",
            flag: "my-flag",
            key: "user-2",
            values: [100.0, 0.0, 0.0],
        },
        Case {
            name: "no flag key and no bucketing key",
            flag: "",
            key: "",
            values: [33.3, 33.3, 33.4],
        },
        Case {
            name: "a sum of one",
            flag: "other-flag",
            key: "user-3",
            values: [0.5, 0.25, 0.25],
        },
        Case {
            name: "a sum of one bucket",
            flag: "my-flag",
            key: "user-1",
            values: [0.000_1, 0.0, 0.0],
        },
    ];
    let regressions = REGRESSIONS.iter().map(|&(name, flag, key, values)| Case {
        name,
        flag,
        key,
        values,
    });
    for case in cases.into_iter().chain(regressions) {
        serves_a_share(case.name, case.flag, case.key, case.values);
    }
}

#[test]
fn a_bucket_is_below_the_modulus() {
    let mut rng = Rng(1);
    for case in 0..CASES {
        let (flag, key) = (rng.text(), rng.text());
        let modulus = match case % 4 {
            0 => 0,
            1 => u32::try_from(rng.below(200)).unwrap(),
            _ => u32::try_from(rng.below(1 << 32)).unwrap(),
        };
        let bucket = hash(&flag, &key, modulus);
        assert!(
            bucket < modulus || (modulus == 0 && bucket == 0),
            "{case}: {bucket} of {modulus}"
        );
    }
}

#[test]
fn an_accepted_rollout_serves_a_variation_with_a_share() {
    let mut rng = Rng(2);
    for _ in 0..CASES {
        let (flag, key) = (rng.text(), rng.text());
        let values = [rng.share(), rng.share(), rng.share()];
        serves_a_share("generated", &flag, &key, values);
    }
}

#[test]
fn a_whole_share_is_always_served() {
    let mut rng = Rng(3);
    for case in 0..CASES {
        let (flag, key) = (rng.text(), rng.text());
        let at = case % 3;
        let mut values = [0.0; 3];
        values[at] = 100.0;
        let shares = shares(values);
        assert_eq!(
            percentage_variation(&shares, &flag, &key),
            Some(["A", "B", "C"][at]),
            "{case}: {flag:?} {key:?}"
        );
    }
}

/// With the sum kept at 100, a key that has the variation keeps it when its share grows, whether that variation is
/// walked first or last.
#[test]
fn a_growing_percentage_removes_no_key() {
    let mut rng = Rng(4);
    for case in 0..CASES {
        let (flag, key) = (rng.text(), rng.text());
        let first = u32::try_from(rng.below(100_001)).unwrap();
        let second = u32::try_from(rng.below(100_001)).unwrap();
        let grown = if case % 2 == 0 { "a" } else { "z" };
        let served = |thousandths: u32| {
            let shares = BTreeMap::from([
                (grown.to_owned(), f64::from(thousandths) / MULTIPLIER),
                (
                    "m".to_owned(),
                    f64::from(100_000_u32.saturating_sub(thousandths)) / MULTIPLIER,
                ),
            ]);
            percentage_variation(&shares, &flag, &key) == Some(grown)
        };
        let (low, high) = (first.min(second), first.max(second));
        assert!(
            !served(low) || served(high),
            "{case}: lost at {low} -> {high}"
        );
    }
}

/// The pass over every seed: any shares, accepted or not, give an answer and no panic.
#[test]
fn every_seed_returns() {
    let (texts, floats) = corpus(CORPUS);
    let extremes = [
        0.0,
        -0.0,
        -1.0,
        100.0,
        1e300,
        f64::MAX,
        f64::MIN,
        f64::MIN_POSITIVE,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let seeds: Vec<f64> = floats.into_iter().chain(extremes).collect();
    for a in &seeds {
        for b in &seeds {
            for c in &seeds {
                let shares = shares([*a, *b, *c]);
                let served = percentage_variation(&shares, &texts[1], &texts[0]);
                assert!(
                    served.is_none_or(|name| shares.contains_key(name)),
                    "{a} {b} {c}: {served:?}"
                );
            }
        }
    }
}
