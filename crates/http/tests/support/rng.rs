//! A fixed-seed generator: the same inputs on every run, so a failing round can be run again.

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    /// A number below `bound`, which is not 0.
    pub fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % u64::try_from(bound).unwrap()).unwrap()
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    pub fn bytes(&mut self, most: usize) -> Vec<u8> {
        (0..self.below(most))
            .map(|_| u8::try_from(self.below(256)).unwrap())
            .collect()
    }

    /// Text with the characters that readers trip on.
    pub fn text(&mut self, most: usize) -> String {
        const CHARS: [char; 24] = [
            'a',
            'b',
            'Z',
            '0',
            '9',
            ' ',
            '"',
            '\\',
            '/',
            '{',
            '}',
            '[',
            ']',
            ',',
            ':',
            '%',
            '=',
            '\u{0}',
            '\u{1f}',
            '\n',
            'é',
            '\u{2028}',
            '\u{fffd}',
            '\u{1f600}',
        ];
        (0..self.below(most)).map(|_| *self.pick(&CHARS)).collect()
    }
}
