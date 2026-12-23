//! The scanner of libyaml (`scanner.c`), function by function, with the simple key bookkeeping of the pinned fork.

mod indicator;
mod scalar;

use std::collections::VecDeque;

use crate::reader::Reader;
use crate::token::{Kind, Lexeme, Origin, Stop};
use crate::Mark;

pub(crate) type Scan<T> = Result<T, Stop>;

/// How far behind a `:` the key it ends may start, in bytes.
const MAX_SIMPLE_KEY: usize = 1024;

/// A token that may turn out to be a key once a `:` follows it.
#[derive(Debug, Clone, Copy, Default)]
struct SimpleKey {
    possible: bool,
    required: bool,
    token_number: usize,
    mark: Mark,
}

#[derive(Debug)]
pub(crate) struct Scanner<'input> {
    reader: Reader<'input>,
    mark: Mark,
    queue: VecDeque<Lexeme>,
    taken: usize,
    available: bool,
    flow_level: usize,
    /// The column of the current block collection; `None` outside of one.
    indent: Option<usize>,
    indents: Vec<Option<usize>>,
    simple_key_allowed: bool,
    simple_keys: Vec<SimpleKey>,
    /// The leading entries of `simple_keys` that are known not to be possible.
    not_simple_keys: usize,
    started: bool,
    ended: bool,
}

fn is_blank(c: char) -> bool {
    matches!(c, ' ' | '\t')
}

fn is_break(c: char) -> bool {
    matches!(c, '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

fn is_breakz(c: char) -> bool {
    c == '\0' || is_break(c)
}

fn is_blankz(c: char) -> bool {
    is_blank(c) || is_breakz(c)
}

fn is_alpha(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-')
}

impl<'input> Scanner<'input> {
    pub(crate) fn new(input: &'input [u8]) -> Self {
        Self {
            reader: Reader::new(input),
            mark: Mark::default(),
            queue: VecDeque::new(),
            taken: 0,
            available: false,
            flow_level: 0,
            indent: None,
            indents: Vec::new(),
            simple_key_allowed: false,
            simple_keys: Vec::new(),
            not_simple_keys: 0,
            started: false,
            ended: false,
        }
    }

    /// The next token, left in the queue; `None` once the end of the stream was taken.
    pub(crate) fn peek_token(&mut self) -> Scan<Option<&Lexeme>> {
        if !self.available {
            self.fetch_more_tokens()?;
        }
        Ok(self.queue.front())
    }

    /// Take the token `peek_token` showed.
    pub(crate) fn skip_token(&mut self) -> Option<Lexeme> {
        self.available = false;
        self.taken = self.taken.saturating_add(1);
        let token = self.queue.pop_front();
        self.ended = token.as_ref().is_some_and(|t| t.kind == Kind::StreamEnd);
        token
    }

    pub(crate) fn ended(&self) -> bool {
        self.ended
    }

    fn fail<T>(&self, context: Option<(&'static str, Mark)>, problem: &'static str) -> Scan<T> {
        Err(Stop {
            origin: Origin::Scanner,
            problem,
            problem_mark: self.mark,
            context: context.or(Some(("", self.mark))),
        })
    }

    fn cache(&mut self, length: usize) -> Scan<()> {
        let mark = self.mark;
        self.reader.update(length).map_err(|problem| Stop {
            origin: Origin::Reader,
            problem,
            problem_mark: mark,
            context: None,
        })
    }

    fn peek(&self) -> char {
        self.reader.peek(0)
    }

    fn peek_at(&self, ahead: usize) -> char {
        self.reader.peek(ahead)
    }

    fn skip(&mut self) {
        let width = self.peek().len_utf8();
        self.mark.index = self.mark.index.saturating_add(width);
        self.mark.column = self.mark.column.saturating_add(1);
        self.reader.skip();
    }

    /// Step over one line break; `\r\n` is one.
    fn skip_line(&mut self) {
        let first = self.peek();
        if !is_break(first) {
            return;
        }
        if first == '\r' && self.peek_at(1) == '\n' {
            self.skip();
        }
        self.skip();
        self.mark.column = 0;
        self.mark.line = self.mark.line.saturating_add(1);
    }

    /// Move the character at the position to `into`.
    fn read(&mut self, into: &mut String) {
        into.push(self.peek());
        self.skip();
    }

    /// Move one line break to `into`, folded to `\n` except for the line and paragraph separators.
    fn read_line(&mut self, into: &mut String) {
        let first = self.peek();
        if !is_break(first) {
            return;
        }
        into.push(match first {
            '\u{2028}' | '\u{2029}' => first,
            _ => '\n',
        });
        self.skip_line();
    }

    fn push(&mut self, kind: Kind, start: Mark) {
        self.queue.push_back(Lexeme {
            kind,
            start,
            end: self.mark,
        });
    }

    fn fetch_more_tokens(&mut self) -> Scan<()> {
        loop {
            let mut more = self.queue.is_empty();
            if !more {
                self.stale_simple_keys()?;
                more = self
                    .simple_keys
                    .get(self.not_simple_keys)
                    .is_some_and(|key| key.possible && key.token_number == self.taken);
            }
            if !more {
                break;
            }
            self.fetch_next_token()?;
        }
        self.available = true;
        Ok(())
    }

    fn fetch_next_token(&mut self) -> Scan<()> {
        self.cache(1)?;
        if !self.started {
            self.fetch_stream_start();
            return Ok(());
        }
        self.scan_to_next_token()?;
        self.stale_simple_keys()?;
        self.unroll_indent(Some(self.mark.column));
        self.cache(4)?;
        let c = self.peek();
        if c == '\0' {
            return self.fetch_stream_end();
        }
        if self.mark.column == 0 {
            if c == '%' {
                return self.fetch_directive();
            }
            if self.at_document_indicator('-') {
                return self.fetch_document_indicator(Kind::DocumentStart);
            }
            if self.at_document_indicator('.') {
                return self.fetch_document_indicator(Kind::DocumentEnd);
            }
        }
        let next = self.peek_at(1);
        let flow = self.flow_level != 0;
        match c {
            '[' => self.fetch_flow_collection_start(Kind::FlowSequenceStart),
            '{' => self.fetch_flow_collection_start(Kind::FlowMappingStart),
            ']' => self.fetch_flow_collection_end(Kind::FlowSequenceEnd),
            '}' => self.fetch_flow_collection_end(Kind::FlowMappingEnd),
            ',' => self.fetch_flow_entry(),
            '-' if is_blankz(next) => self.fetch_block_entry(),
            '?' if flow || is_blankz(next) => self.fetch_key(),
            ':' if flow || is_blankz(next) => self.fetch_value(),
            '*' | '&' => self.fetch_anchor(c == '*'),
            '!' => self.fetch_tag(),
            '|' | '>' if !flow => self.fetch_block_scalar(c == '|'),
            '\'' | '"' => self.fetch_flow_scalar(c == '\''),
            _ => {
                let indicator = is_blankz(c)
                    || matches!(
                        c,
                        '-' | '?'
                            | ':'
                            | ','
                            | '['
                            | ']'
                            | '{'
                            | '}'
                            | '#'
                            | '&'
                            | '*'
                            | '!'
                            | '|'
                            | '>'
                            | '\''
                            | '"'
                            | '%'
                            | '@'
                            | '`'
                    );
                if !indicator
                    || (c == '-' && !is_blank(next))
                    || (!flow && matches!(c, '?' | ':') && !is_blankz(next))
                {
                    self.fetch_plain_scalar()
                } else {
                    self.fail(
                        Some(("while scanning for the next token", self.mark)),
                        "found character that cannot start any token",
                    )
                }
            }
        }
    }

    fn at_document_indicator(&self, c: char) -> bool {
        self.peek() == c
            && self.peek_at(1) == c
            && self.peek_at(2) == c
            && is_blankz(self.peek_at(3))
    }

    fn stale_simple_keys(&mut self) -> Scan<()> {
        let mark = self.mark;
        while let Some(key) = self.simple_keys.get_mut(self.not_simple_keys) {
            if key.possible {
                if key.mark.line >= mark.line
                    && key.mark.index.saturating_add(MAX_SIMPLE_KEY) >= mark.index
                {
                    break;
                }
                if key.required {
                    let context = ("while scanning a simple key", key.mark);
                    return self.fail(Some(context), "could not find expected ':'");
                }
                key.possible = false;
            }
            self.not_simple_keys = self.not_simple_keys.saturating_add(1);
        }
        Ok(())
    }

    fn save_simple_key(&mut self) -> Scan<()> {
        let required = self.flow_level == 0 && self.indent == Some(self.mark.column);
        if !self.simple_key_allowed {
            return Ok(());
        }
        let key = SimpleKey {
            possible: true,
            required,
            token_number: self.taken.saturating_add(self.queue.len()),
            mark: self.mark,
        };
        self.remove_simple_key()?;
        let count = self.simple_keys.len();
        if let Some(top) = self.simple_keys.last_mut() {
            *top = key;
        }
        if self.not_simple_keys == count {
            self.not_simple_keys = count.saturating_sub(1);
        }
        Ok(())
    }

    fn remove_simple_key(&mut self) -> Scan<()> {
        let count = self.simple_keys.len();
        let Some(key) = self.simple_keys.last_mut() else {
            return Ok(());
        };
        if key.possible && key.required {
            let context = ("while scanning a simple key", key.mark);
            return self.fail(Some(context), "could not find expected ':'");
        }
        key.possible = false;
        if self.not_simple_keys.saturating_add(1) == count {
            self.not_simple_keys = count;
        }
        Ok(())
    }

    fn increase_flow_level(&mut self) {
        let all_not_simple = self.not_simple_keys == self.simple_keys.len();
        self.simple_keys.push(SimpleKey::default());
        if all_not_simple {
            self.not_simple_keys = self.not_simple_keys.saturating_add(1);
        }
        self.flow_level = self.flow_level.saturating_add(1);
    }

    fn decrease_flow_level(&mut self) {
        if self.flow_level == 0 {
            return;
        }
        self.flow_level = self.flow_level.saturating_sub(1);
        if self.not_simple_keys == self.simple_keys.len() {
            self.not_simple_keys = self.not_simple_keys.saturating_sub(1);
        }
        self.simple_keys.pop();
    }

    /// Open a block collection at `column` if it is deeper than the current one. The token that starts it goes to the
    /// end of the queue, or before the token numbered `before`.
    fn roll_indent(&mut self, column: usize, before: Option<usize>, kind: Kind, mark: Mark) {
        if self.flow_level != 0 || self.indent.is_some_and(|indent| indent >= column) {
            return;
        }
        self.indents.push(self.indent);
        self.indent = Some(column);
        let token = Lexeme {
            kind,
            start: mark,
            end: mark,
        };
        match before {
            None => self.queue.push_back(token),
            Some(number) => self.insert(number, token),
        }
    }

    fn insert(&mut self, number: usize, token: Lexeme) {
        let at = number.saturating_sub(self.taken).min(self.queue.len());
        self.queue.insert(at, token);
    }

    /// Close the block collections deeper than `column`; `None` closes all.
    fn unroll_indent(&mut self, column: Option<usize>) {
        if self.flow_level != 0 {
            return;
        }
        while self.indent.is_some() && self.indent > column {
            self.push(Kind::BlockEnd, self.mark);
            self.indent = self.indents.pop().flatten();
        }
    }

    fn scan_to_next_token(&mut self) -> Scan<()> {
        loop {
            self.cache(1)?;
            if self.mark.column == 0 && self.peek() == '\u{FEFF}' {
                self.skip();
            }
            self.cache(1)?;
            while self.peek() == ' '
                || ((self.flow_level != 0 || !self.simple_key_allowed) && self.peek() == '\t')
            {
                self.skip();
                self.cache(1)?;
            }
            self.skip_comment()?;
            if !is_break(self.peek()) {
                return Ok(());
            }
            self.cache(2)?;
            self.skip_line();
            if self.flow_level == 0 {
                self.simple_key_allowed = true;
            }
        }
    }

    fn skip_comment(&mut self) -> Scan<()> {
        if self.peek() == '#' {
            while !is_breakz(self.peek()) {
                self.skip();
                self.cache(1)?;
            }
        }
        Ok(())
    }

    fn skip_blanks(&mut self) -> Scan<()> {
        self.cache(1)?;
        while is_blank(self.peek()) {
            self.skip();
            self.cache(1)?;
        }
        Ok(())
    }
}
