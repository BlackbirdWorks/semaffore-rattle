//! Deterministic stand-in for the property tests of the original: a fixed-seed generator, the edits that make a valid
//! document nearly valid, the reader of Go fuzz corpus files and a bounded run on a small stack.

use std::time::Duration;

/// Cases run for each property.
pub const CASES: usize = 300;
const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// SplitMix64.
pub struct Rng(u64);

impl Rng {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn word(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `bound`; 0 for a bound of 0.
    pub fn below(&mut self, bound: usize) -> usize {
        let bound = u64::try_from(bound).unwrap_or(u64::MAX);
        usize::try_from(self.word().checked_rem(bound).unwrap_or(0)).unwrap_or(0)
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    /// Up to `max` characters that are no control characters, most of them ones that YAML gives a meaning.
    pub fn text(&mut self, max: usize) -> String {
        const MARKS: &[char] = &[
            ' ', ' ', ':', '-', '{', '}', '[', ']', '&', '*', '<', '!', '"', '\'', '|', '>', '#',
            '%', '@', '?', ',', '.', '~', '\\', '=',
        ];
        let len = self.below(max + 1);
        (0..len)
            .map(|_| match self.below(3) {
                0 => *self.pick(MARKS),
                1 => char::from(b' ' + u8::try_from(self.below(95)).unwrap_or(0)),
                _ => char::from_u32(u32::try_from(self.below(0x3_0000)).unwrap_or(0))
                    .filter(|c| !c.is_control())
                    .unwrap_or('\u{feff}'),
            })
            .collect()
    }

    /// Up to `max` characters of `alphabet`.
    pub fn word_of(&mut self, alphabet: &str, min: usize, max: usize) -> String {
        let chars: Vec<char> = alphabet.chars().collect();
        let len = min + self.below(max - min + 1);
        (0..len).map(|_| *self.pick(&chars)).collect()
    }

    /// Random bytes that are text; `None` when they are not.
    pub fn bytes_as_text(&mut self, max: usize) -> Option<String> {
        let len = self.below(max);
        // mostly ASCII, else almost no run would be text
        let bytes = (0..len)
            .map(|_| {
                let byte = self.word().to_le_bytes()[0];
                if self.below(8) == 0 {
                    byte
                } else {
                    byte & 0x7F
                }
            })
            .collect();
        String::from_utf8(bytes).ok()
    }

    /// One to three edits, each replacing up to 11 characters with one of `pieces`.
    pub fn damaged(&mut self, seed: &str, pieces: &[&str]) -> String {
        let edits = 1 + self.below(3);
        let mut chars: Vec<char> = seed.chars().collect();
        for _ in 0..edits {
            let start = self.below(chars.len() + 1);
            let end = (start + self.below(12)).min(chars.len());
            chars.splice(start..end, self.pick(pieces).chars());
        }
        chars.into_iter().collect()
    }
}

/// Run `work` on a thread with a small stack: a hang fails the test, and a stack overflow kills the run.
pub fn bounded<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            let _ = tx.send(work());
        })
        .expect("spawn");
    match rx.recv_timeout(LIMIT) {
        Ok(value) => {
            handle.join().expect("worker");
            value
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("no answer within {LIMIT:?}"),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(handle.join().expect_err("worker ended without an answer"))
        }
    }
}

/// The string and byte values of a Go fuzz corpus file that are text. Only the escapes the corpus files here use are
/// read; any other fails the test.
pub fn go_corpus(file: &str) -> Vec<String> {
    let mut lines = file.lines();
    assert_eq!(lines.next(), Some("go test fuzz v1"));
    lines
        .filter_map(|line| {
            let inner = line
                .strip_prefix("string(\"")
                .or_else(|| line.strip_prefix("[]byte(\""))?;
            unquote(inner.strip_suffix("\")")?)
        })
        .collect()
}

fn unquote(body: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut chars = body.chars();
    while let Some(c) = chars.next() {
        let c = if c == '\\' {
            match chars.next()? {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '"' => '"',
                '\'' => '\'',
                '\\' => '\\',
                'x' => {
                    let digits: String = [chars.next()?, chars.next()?].iter().collect();
                    out.push(u8::from_str_radix(&digits, 16).ok()?);
                    continue;
                }
                other => panic!("escape {other:?} of a corpus file"),
            }
        } else {
            c
        };
        out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
    }
    String::from_utf8(out).ok()
}
