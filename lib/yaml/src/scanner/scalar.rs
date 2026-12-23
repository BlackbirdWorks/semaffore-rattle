//! The tokens of the five scalar styles.

use super::{is_blank, is_blankz, is_break, is_breakz, Scan, Scanner};
use crate::token::{Kind, Lexeme};
use crate::{Mark, ScalarStyle};

/// The blanks and line breaks between two runs of text, not yet known to be part of the value.
#[derive(Default)]
struct Gap {
    /// Blanks on one line.
    blanks: String,
    /// The first line break.
    first: String,
    /// The line breaks after it.
    more: String,
    /// A line break was seen.
    broken: bool,
}

impl Gap {
    /// Put the gap into `value` as a flow or plain scalar folds it.
    fn fold_into(&mut self, value: &mut String) {
        if self.broken {
            if self.first.starts_with('\n') {
                if self.more.is_empty() {
                    value.push(' ');
                }
            } else {
                value.push_str(&self.first);
            }
            value.push_str(&self.more);
            self.first.clear();
            self.more.clear();
            self.broken = false;
        } else {
            value.push_str(&self.blanks);
        }
        self.blanks.clear();
    }
}

/// What a `|` or `>` header says.
#[derive(Default)]
struct Header {
    chomping: Chomping,
    increment: usize,
}

#[derive(Default, PartialEq, Eq)]
enum Chomping {
    Strip,
    #[default]
    Clip,
    Keep,
}

impl Scanner<'_> {
    pub(super) fn fetch_block_scalar(&mut self, literal: bool) -> Scan<()> {
        self.remove_simple_key()?;
        self.simple_key_allowed = true;
        let token = self.scan_block_scalar(literal)?;
        self.queue.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_flow_scalar(&mut self, single: bool) -> Scan<()> {
        self.save_simple_key()?;
        self.simple_key_allowed = false;
        let token = self.scan_flow_scalar(single)?;
        self.queue.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_plain_scalar(&mut self) -> Scan<()> {
        self.save_simple_key()?;
        self.simple_key_allowed = false;
        let token = self.scan_plain_scalar()?;
        self.queue.push_back(token);
        Ok(())
    }

    fn zero_indicator<T>(&self, start: Mark) -> Scan<T> {
        self.fail(
            Some(("while scanning a block scalar", start)),
            "found an indentation indicator equal to 0",
        )
    }

    /// The `+` or `-` at the position, if there is one.
    fn chomping_indicator(&mut self) -> Option<Chomping> {
        let chomping = match self.peek() {
            '+' => Chomping::Keep,
            '-' => Chomping::Strip,
            _ => return None,
        };
        self.skip();
        Some(chomping)
    }

    /// The indentation digit at the position, if there is one.
    fn indentation_indicator(&mut self, start: Mark) -> Scan<Option<usize>> {
        let Some(digit) = self.peek().to_digit(10) else {
            return Ok(None);
        };
        if digit == 0 {
            return self.zero_indicator(start);
        }
        self.skip();
        Ok(usize::try_from(digit).ok())
    }

    /// The indicators, the comment and the line break after `|` or `>`.
    fn scan_block_header(&mut self, start: Mark) -> Scan<Header> {
        let mut header = Header::default();
        self.cache(1)?;
        if let Some(chomping) = self.chomping_indicator() {
            header.chomping = chomping;
            self.cache(1)?;
            header.increment = self.indentation_indicator(start)?.unwrap_or(0);
        } else if let Some(increment) = self.indentation_indicator(start)? {
            header.increment = increment;
            self.cache(1)?;
            header.chomping = self.chomping_indicator().unwrap_or_default();
        }
        self.skip_blanks()?;
        self.skip_comment()?;
        if !is_breakz(self.peek()) {
            return self.fail(
                Some(("while scanning a block scalar", start)),
                "did not find expected comment or line break",
            );
        }
        if is_break(self.peek()) {
            self.cache(2)?;
            self.skip_line();
        }
        Ok(header)
    }

    fn scan_block_scalar(&mut self, literal: bool) -> Scan<Lexeme> {
        let start = self.mark;
        self.skip();
        let header = self.scan_block_header(start)?;
        let mut end = self.mark;
        // 0 until the first line with text sets it
        let mut indent = match header.increment {
            0 => 0,
            increment => self
                .indent
                .map_or(increment, |i| i.saturating_add(increment)),
        };
        let mut value = String::new();
        let mut leading_break = String::new();
        let mut breaks = String::new();
        let mut leading_blank = false;
        self.scan_block_scalar_breaks(&mut indent, &mut breaks, start, &mut end)?;
        self.cache(1)?;
        while self.mark.column == indent && self.peek() != '\0' {
            let trailing_blank = is_blank(self.peek());
            if !literal && leading_break.starts_with('\n') && !leading_blank && !trailing_blank {
                if breaks.is_empty() {
                    value.push(' ');
                }
            } else {
                value.push_str(&leading_break);
            }
            leading_break.clear();
            value.push_str(&breaks);
            breaks.clear();
            leading_blank = is_blank(self.peek());
            while !is_breakz(self.peek()) {
                self.read(&mut value);
                self.cache(1)?;
            }
            self.cache(2)?;
            self.read_line(&mut leading_break);
            self.scan_block_scalar_breaks(&mut indent, &mut breaks, start, &mut end)?;
        }
        if header.chomping != Chomping::Strip {
            value.push_str(&leading_break);
        }
        if header.chomping == Chomping::Keep {
            value.push_str(&breaks);
        }
        let style = if literal {
            ScalarStyle::Literal
        } else {
            ScalarStyle::Folded
        };
        Ok(Lexeme {
            kind: Kind::Scalar { value, style },
            start,
            end,
        })
    }

    /// The indentation and empty lines before a line of a block scalar; settles `indent` when it is 0.
    fn scan_block_scalar_breaks(
        &mut self,
        indent: &mut usize,
        breaks: &mut String,
        start: Mark,
        end: &mut Mark,
    ) -> Scan<()> {
        let mut max_indent = 0;
        *end = self.mark;
        loop {
            self.cache(1)?;
            while (*indent == 0 || self.mark.column < *indent) && self.peek() == ' ' {
                self.skip();
                self.cache(1)?;
            }
            max_indent = max_indent.max(self.mark.column);
            if (*indent == 0 || self.mark.column < *indent) && self.peek() == '\t' {
                return self.fail(
                    Some(("while scanning a block scalar", start)),
                    "found a tab character where an indentation space is expected",
                );
            }
            if !is_break(self.peek()) {
                break;
            }
            self.cache(2)?;
            self.read_line(breaks);
            *end = self.mark;
        }
        if *indent == 0 {
            let least = self.indent.map_or(0, |i| i.saturating_add(1));
            *indent = max_indent.max(least).max(1);
        }
        Ok(())
    }

    fn scan_flow_scalar(&mut self, single: bool) -> Scan<Lexeme> {
        const CONTEXT: &str = "while scanning a quoted scalar";
        let quote = if single { '\'' } else { '"' };
        let start = self.mark;
        let mut value = String::new();
        let mut gap = Gap::default();
        self.skip();
        loop {
            self.cache(4)?;
            if self.mark.column == 0
                && (self.at_document_indicator('-') || self.at_document_indicator('.'))
            {
                return self.fail(
                    Some((CONTEXT, start)),
                    "found unexpected document indicator",
                );
            }
            if self.peek() == '\0' {
                return self.fail(Some((CONTEXT, start)), "found unexpected end of stream");
            }
            self.cache(2)?;
            gap.broken = false;
            while !is_blankz(self.peek()) {
                let c = self.peek();
                if single && c == '\'' && self.peek_at(1) == '\'' {
                    value.push('\'');
                    self.skip();
                    self.skip();
                } else if c == quote {
                    break;
                } else if !single && c == '\\' && is_break(self.peek_at(1)) {
                    self.cache(3)?;
                    self.skip();
                    self.skip_line();
                    gap.broken = true;
                    break;
                } else if !single && c == '\\' {
                    self.scan_escape(&mut value, start)?;
                } else {
                    self.read(&mut value);
                }
                self.cache(2)?;
            }
            if self.peek() == quote {
                break;
            }
            self.cache(1)?;
            while is_blank(self.peek()) || is_break(self.peek()) {
                if is_blank(self.peek()) {
                    if gap.broken {
                        self.skip();
                    } else {
                        self.read(&mut gap.blanks);
                    }
                } else {
                    self.cache(2)?;
                    if gap.broken {
                        self.read_line(&mut gap.more);
                    } else {
                        gap.blanks.clear();
                        self.read_line(&mut gap.first);
                        gap.broken = true;
                    }
                }
                self.cache(1)?;
            }
            gap.fold_into(&mut value);
        }
        self.skip();
        let style = if single {
            ScalarStyle::SingleQuoted
        } else {
            ScalarStyle::DoubleQuoted
        };
        Ok(Lexeme {
            kind: Kind::Scalar { value, style },
            start,
            end: self.mark,
        })
    }

    /// The escape of a double quoted scalar that starts at the `\` at the position.
    fn scan_escape(&mut self, value: &mut String, start: Mark) -> Scan<()> {
        const CONTEXT: &str = "while parsing a quoted scalar";
        let (plain, digits) = match self.peek_at(1) {
            '0' => (Some('\0'), 0),
            'a' => (Some('\u{7}'), 0),
            'b' => (Some('\u{8}'), 0),
            't' | '\t' => (Some('\t'), 0),
            'n' => (Some('\n'), 0),
            'v' => (Some('\u{B}'), 0),
            'f' => (Some('\u{C}'), 0),
            'r' => (Some('\r'), 0),
            'e' => (Some('\u{1B}'), 0),
            ' ' => (Some(' '), 0),
            '"' => (Some('"'), 0),
            '/' => (Some('/'), 0),
            '\\' => (Some('\\'), 0),
            'N' => (Some('\u{85}'), 0),
            '_' => (Some('\u{A0}'), 0),
            'L' => (Some('\u{2028}'), 0),
            'P' => (Some('\u{2029}'), 0),
            'x' => (None, 2),
            'u' => (None, 4),
            'U' => (None, 8),
            _ => return self.fail(Some((CONTEXT, start)), "found unknown escape character"),
        };
        self.skip();
        self.skip();
        value.extend(plain);
        if digits == 0 {
            return Ok(());
        }
        self.cache(digits)?;
        let mut code = 0_u32;
        for at in 0..digits {
            let Some(digit) = self.peek_at(at).to_digit(16) else {
                return self.fail(
                    Some((CONTEXT, start)),
                    "did not find expected hexadecimal number",
                );
            };
            code = (code << 4) | digit;
        }
        let Some(escaped) = char::from_u32(code) else {
            return self.fail(
                Some((CONTEXT, start)),
                "found invalid Unicode character escape code",
            );
        };
        value.push(escaped);
        for _ in 0..digits {
            self.skip();
        }
        Ok(())
    }

    fn scan_plain_scalar(&mut self) -> Scan<Lexeme> {
        const CONTEXT: &str = "while scanning a plain scalar";
        let indent = self.indent.map_or(0, |i| i.saturating_add(1));
        let start = self.mark;
        let mut end = self.mark;
        let mut value = String::new();
        let mut gap = Gap::default();
        loop {
            self.cache(4)?;
            if self.mark.column == 0
                && (self.at_document_indicator('-') || self.at_document_indicator('.'))
            {
                break;
            }
            if self.peek() == '#' {
                break;
            }
            while !is_blankz(self.peek()) {
                let c = self.peek();
                let next = self.peek_at(1);
                let flow = self.flow_level != 0;
                if flow && c == ':' && matches!(next, ',' | '?' | '[' | ']' | '{' | '}') {
                    return self.fail(Some((CONTEXT, start)), "found unexpected ':'");
                }
                if (c == ':' && is_blankz(next))
                    || (flow && matches!(c, ',' | '[' | ']' | '{' | '}'))
                {
                    break;
                }
                if gap.broken || !gap.blanks.is_empty() {
                    gap.fold_into(&mut value);
                }
                self.read(&mut value);
                end = self.mark;
                self.cache(2)?;
            }
            if !(is_blank(self.peek()) || is_break(self.peek())) {
                break;
            }
            self.cache(1)?;
            while is_blank(self.peek()) || is_break(self.peek()) {
                if is_blank(self.peek()) {
                    if gap.broken && self.mark.column < indent && self.peek() == '\t' {
                        return self.fail(
                            Some((CONTEXT, start)),
                            "found a tab character that violates indentation",
                        );
                    }
                    if gap.broken {
                        self.skip();
                    } else {
                        self.read(&mut gap.blanks);
                    }
                } else {
                    self.cache(2)?;
                    if gap.broken {
                        self.read_line(&mut gap.more);
                    } else {
                        gap.blanks.clear();
                        self.read_line(&mut gap.first);
                        gap.broken = true;
                    }
                }
                self.cache(1)?;
            }
            if self.flow_level == 0 && self.mark.column < indent {
                break;
            }
        }
        if gap.broken {
            self.simple_key_allowed = true;
        }
        Ok(Lexeme {
            kind: Kind::Scalar {
                value,
                style: ScalarStyle::Plain,
            },
            start,
            end,
        })
    }
}
