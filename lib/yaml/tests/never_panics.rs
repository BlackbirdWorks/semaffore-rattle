//! No input makes the parser or the scanner panic: the fixtures, changed at random with a fixed seed.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_yaml::{Parser, Tokens};

const FIXTURES: &[(&str, &[u8], &str)] = include!("fixtures/list.rs");

struct Xorshift(u64);

impl Xorshift {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % u64::try_from(bound.max(1)).expect("bound")).expect("below")
    }
}

/// Pieces that open, close or break a construct.
const PIECES: [&[u8]; 20] = [
    b"[",
    b"]",
    b"{",
    b"}",
    b": ",
    b"- ",
    b"? ",
    b"&a ",
    b"*a",
    b"!!t ",
    b"'",
    b"\"",
    b"|",
    b">",
    b"%TAG ! x\n",
    b"---\n",
    b"...\n",
    b"\t",
    b"\xff\xfe",
    b"%2F",
];

fn mutate(rng: &mut Xorshift, input: &mut Vec<u8>) {
    for _ in 0..=rng.below(4) {
        let at = rng.below(input.len() + 1);
        match rng.below(4) {
            0 => {
                let piece = PIECES[rng.below(PIECES.len())];
                input.splice(at..at, piece.iter().copied());
            }
            1 => input.truncate(at),
            2 => {
                let end = at + rng.below(input.len() - at + 1);
                input.drain(at..end);
            }
            _ => {
                if let Some(byte) = input.get_mut(at) {
                    *byte = u8::try_from(rng.below(256)).expect("byte");
                }
            }
        }
    }
}

fn read_all(input: &[u8]) {
    // every event and token takes input or ends a collection, so more than this many is a loop
    let most = input.len() * 4 + 16;
    let mut parser = Parser::new(input).expect("parser");
    let mut events = 0;
    while let Ok(Some(_)) = parser.next_event() {
        events += 1;
        assert!(events <= most, "events of {input:?}");
    }
    let mut tokens = Tokens::new(input).expect("tokens");
    let mut scanned = 0;
    while let Ok(Some(_)) = tokens.next_token() {
        scanned += 1;
        assert!(scanned <= most, "tokens of {input:?}");
    }
}

#[test]
fn mutated_documents_never_panic() {
    let mut rng = Xorshift(0x9e37_79b9_7f4a_7c15);
    for turn in 0..200_000_usize {
        let mut input = FIXTURES[turn % FIXTURES.len()].1.to_vec();
        mutate(&mut rng, &mut input);
        read_all(&input);
    }
}
