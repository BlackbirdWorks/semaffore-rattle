//! The tokens of indicators, directives, anchors and tags.

use super::{is_alpha, is_blank, is_blankz, is_break, is_breakz, Scan, Scanner, SimpleKey};
use crate::token::{Kind, Lexeme};
use crate::Mark;

/// The longest version number of a `%YAML` directive.
const MAX_NUMBER_LENGTH: usize = 9;

impl Scanner<'_> {
    pub(super) fn fetch_stream_start(&mut self) {
        self.indent = None;
        self.simple_keys.push(SimpleKey::default());
        self.simple_key_allowed = true;
        self.started = true;
        self.push(Kind::StreamStart, self.mark);
    }

    pub(super) fn fetch_stream_end(&mut self) -> Scan<()> {
        if self.mark.column != 0 {
            self.mark.column = 0;
            self.mark.line = self.mark.line.saturating_add(1);
        }
        self.unroll_indent(None);
        self.remove_simple_key()?;
        self.simple_key_allowed = false;
        self.push(Kind::StreamEnd, self.mark);
        Ok(())
    }

    pub(super) fn fetch_directive(&mut self) -> Scan<()> {
        self.unroll_indent(None);
        self.remove_simple_key()?;
        self.simple_key_allowed = false;
        let token = self.scan_directive()?;
        self.queue.push_back(token);
        Ok(())
    }

    pub(super) fn fetch_document_indicator(&mut self, kind: Kind) -> Scan<()> {
        self.unroll_indent(None);
        self.remove_simple_key()?;
        self.simple_key_allowed = false;
        let start = self.mark;
        self.skip();
        self.skip();
        self.skip();
        self.push(kind, start);
        Ok(())
    }

    /// Step over a one character indicator and queue its token.
    fn indicator(&mut self, kind: Kind) {
        let start = self.mark;
        self.skip();
        self.push(kind, start);
    }

    pub(super) fn fetch_flow_collection_start(&mut self, kind: Kind) -> Scan<()> {
        self.save_simple_key()?;
        self.increase_flow_level();
        self.simple_key_allowed = true;
        self.indicator(kind);
        Ok(())
    }

    pub(super) fn fetch_flow_collection_end(&mut self, kind: Kind) -> Scan<()> {
        self.remove_simple_key()?;
        self.decrease_flow_level();
        self.simple_key_allowed = false;
        self.indicator(kind);
        Ok(())
    }

    pub(super) fn fetch_flow_entry(&mut self) -> Scan<()> {
        self.remove_simple_key()?;
        self.simple_key_allowed = true;
        self.indicator(Kind::FlowEntry);
        Ok(())
    }

    pub(super) fn fetch_block_entry(&mut self) -> Scan<()> {
        if self.flow_level == 0 {
            if !self.simple_key_allowed {
                return self.fail(
                    None,
                    "block sequence entries are not allowed in this context",
                );
            }
            self.roll_indent(self.mark.column, None, Kind::BlockSequenceStart, self.mark);
        }
        self.remove_simple_key()?;
        self.simple_key_allowed = true;
        self.indicator(Kind::BlockEntry);
        Ok(())
    }

    pub(super) fn fetch_key(&mut self) -> Scan<()> {
        if self.flow_level == 0 {
            if !self.simple_key_allowed {
                return self.fail(None, "mapping keys are not allowed in this context");
            }
            self.roll_indent(self.mark.column, None, Kind::BlockMappingStart, self.mark);
        }
        self.remove_simple_key()?;
        self.simple_key_allowed = self.flow_level == 0;
        self.indicator(Kind::Key);
        Ok(())
    }

    pub(super) fn fetch_value(&mut self) -> Scan<()> {
        let count = self.simple_keys.len();
        let key = self.simple_keys.last().copied().unwrap_or_default();
        if key.possible {
            let token = Lexeme {
                kind: Kind::Key,
                start: key.mark,
                end: key.mark,
            };
            self.insert(key.token_number, token);
            self.roll_indent(
                key.mark.column,
                Some(key.token_number),
                Kind::BlockMappingStart,
                key.mark,
            );
            if let Some(top) = self.simple_keys.last_mut() {
                top.possible = false;
            }
            if self.not_simple_keys.saturating_add(1) == count {
                self.not_simple_keys = count;
            }
            self.simple_key_allowed = false;
        } else {
            if self.flow_level == 0 {
                if !self.simple_key_allowed {
                    return self.fail(None, "mapping values are not allowed in this context");
                }
                self.roll_indent(self.mark.column, None, Kind::BlockMappingStart, self.mark);
            }
            self.simple_key_allowed = self.flow_level == 0;
        }
        self.indicator(Kind::Value);
        Ok(())
    }

    pub(super) fn fetch_anchor(&mut self, alias: bool) -> Scan<()> {
        self.save_simple_key()?;
        self.simple_key_allowed = false;
        let start = self.mark;
        self.skip();
        self.cache(1)?;
        let mut name = String::new();
        while is_alpha(self.peek()) {
            self.read(&mut name);
            self.cache(1)?;
        }
        let c = self.peek();
        if name.is_empty()
            || !(is_blankz(c) || matches!(c, '?' | ':' | ',' | ']' | '}' | '%' | '@' | '`'))
        {
            let context = if alias {
                "while scanning an alias"
            } else {
                "while scanning an anchor"
            };
            return self.fail(
                Some((context, start)),
                "did not find expected alphabetic or numeric character",
            );
        }
        let kind = if alias {
            Kind::Alias(name)
        } else {
            Kind::Anchor(name)
        };
        self.push(kind, start);
        Ok(())
    }

    pub(super) fn fetch_tag(&mut self) -> Scan<()> {
        self.save_simple_key()?;
        self.simple_key_allowed = false;
        let start = self.mark;
        self.cache(2)?;
        let (handle, suffix) = if self.peek_at(1) == '<' {
            self.skip();
            self.skip();
            let suffix = self.scan_tag_uri(true, false, &[], start)?;
            if self.peek() != '>' {
                return self.fail(
                    Some(("while scanning a tag", start)),
                    "did not find the expected '>'",
                );
            }
            self.skip();
            (Vec::new(), suffix)
        } else {
            let handle = self.scan_tag_handle(false, start)?;
            if handle.len() > 1 && handle.ends_with(b"!") {
                let suffix = self.scan_tag_uri(false, false, &[], start)?;
                (handle, suffix)
            } else {
                // what looked like a handle is the start of the suffix of the primary handle
                let suffix = self.scan_tag_uri(false, false, &handle, start)?;
                if suffix.is_empty() {
                    (Vec::new(), vec![b'!'])
                } else {
                    (vec![b'!'], suffix)
                }
            }
        };
        self.cache(1)?;
        if !is_blankz(self.peek()) && (self.flow_level == 0 || self.peek() != ',') {
            return self.fail(
                Some(("while scanning a tag", start)),
                "did not find expected whitespace or line break",
            );
        }
        self.push(Kind::Tag { handle, suffix }, start);
        Ok(())
    }

    fn scan_directive(&mut self) -> Scan<Lexeme> {
        let start = self.mark;
        self.skip();
        let name = self.scan_directive_name(start)?;
        let kind = match name.as_str() {
            "YAML" => {
                let (major, minor) = self.scan_version_directive_value(start)?;
                Kind::VersionDirective(major, minor)
            }
            "TAG" => self.scan_tag_directive_value(start)?,
            _ => {
                return self.fail(
                    Some(("while scanning a directive", start)),
                    "found unknown directive name",
                );
            }
        };
        let end = self.mark;
        self.skip_blanks()?;
        self.skip_comment()?;
        if !is_breakz(self.peek()) {
            return self.fail(
                Some(("while scanning a directive", start)),
                "did not find expected comment or line break",
            );
        }
        if is_break(self.peek()) {
            self.cache(2)?;
            self.skip_line();
        }
        Ok(Lexeme { kind, start, end })
    }

    fn scan_directive_name(&mut self, start: Mark) -> Scan<String> {
        let mut name = String::new();
        self.cache(1)?;
        while is_alpha(self.peek()) {
            self.read(&mut name);
            self.cache(1)?;
        }
        let problem = if name.is_empty() {
            "could not find expected directive name"
        } else if !is_blankz(self.peek()) {
            "found unexpected non-alphabetical character"
        } else {
            return Ok(name);
        };
        self.fail(Some(("while scanning a directive", start)), problem)
    }

    fn scan_version_directive_value(&mut self, start: Mark) -> Scan<(i32, i32)> {
        self.skip_blanks()?;
        let major = self.scan_version_directive_number(start)?;
        if self.peek() != '.' {
            return self.fail(
                Some(("while scanning a %YAML directive", start)),
                "did not find expected digit or '.' character",
            );
        }
        self.skip();
        let minor = self.scan_version_directive_number(start)?;
        Ok((major, minor))
    }

    fn scan_version_directive_number(&mut self, start: Mark) -> Scan<i32> {
        const CONTEXT: &str = "while scanning a %YAML directive";
        let mut value = 0_i32;
        let mut length = 0_usize;
        self.cache(1)?;
        while let Some(digit) = self.peek().to_digit(10) {
            length = length.saturating_add(1);
            if length > MAX_NUMBER_LENGTH {
                return self.fail(
                    Some((CONTEXT, start)),
                    "found extremely long version number",
                );
            }
            value = value
                .saturating_mul(10)
                .saturating_add(i32::try_from(digit).unwrap_or(0));
            self.skip();
            self.cache(1)?;
        }
        if length == 0 {
            return self.fail(
                Some((CONTEXT, start)),
                "did not find expected version number",
            );
        }
        Ok(value)
    }

    fn scan_tag_directive_value(&mut self, start: Mark) -> Scan<Kind> {
        const CONTEXT: &str = "while scanning a %TAG directive";
        self.skip_blanks()?;
        let handle = self.scan_tag_handle(true, start)?;
        self.cache(1)?;
        if !is_blank(self.peek()) {
            return self.fail(Some((CONTEXT, start)), "did not find expected whitespace");
        }
        self.skip_blanks()?;
        let prefix = self.scan_tag_uri(true, true, &[], start)?;
        self.cache(1)?;
        if !is_blankz(self.peek()) {
            return self.fail(
                Some((CONTEXT, start)),
                "did not find expected whitespace or line break",
            );
        }
        Ok(Kind::TagDirective { handle, prefix })
    }

    fn scan_tag_handle(&mut self, directive: bool, start: Mark) -> Scan<Vec<u8>> {
        let context = if directive {
            "while scanning a tag directive"
        } else {
            "while scanning a tag"
        };
        self.cache(1)?;
        if self.peek() != '!' {
            return self.fail(Some((context, start)), "did not find expected '!'");
        }
        let mut handle = String::new();
        self.read(&mut handle);
        self.cache(1)?;
        while is_alpha(self.peek()) {
            self.read(&mut handle);
            self.cache(1)?;
        }
        if self.peek() == '!' {
            self.read(&mut handle);
        } else if directive && handle != "!" {
            return self.fail(
                Some(("while parsing a tag directive", start)),
                "did not find expected '!'",
            );
        }
        Ok(handle.into_bytes())
    }

    /// A tag URI; `head` is what was taken for a handle and belongs to it, apart from its `!`.
    fn scan_tag_uri(
        &mut self,
        uri_char: bool,
        directive: bool,
        head: &[u8],
        start: Mark,
    ) -> Scan<Vec<u8>> {
        let context = if directive {
            "while parsing a %TAG directive"
        } else {
            "while parsing a tag"
        };
        let mut length = head.len();
        let mut uri = head.get(1..).unwrap_or(&[]).to_vec();
        self.cache(1)?;
        loop {
            let c = self.peek();
            let taken = is_alpha(c)
                || matches!(
                    c,
                    ';' | '/'
                        | '?'
                        | ':'
                        | '@'
                        | '&'
                        | '='
                        | '+'
                        | '$'
                        | '.'
                        | '%'
                        | '!'
                        | '~'
                        | '*'
                        | '\''
                        | '('
                        | ')'
                )
                || (uri_char && matches!(c, ',' | '[' | ']'));
            if !taken {
                break;
            }
            if c == '%' {
                self.scan_uri_escapes(context, start, &mut uri)?;
            } else {
                // every character taken here is ASCII
                uri.extend(u8::try_from(c));
                self.skip();
            }
            length = length.saturating_add(1);
            self.cache(1)?;
        }
        if length == 0 {
            return self.fail(Some((context, start)), "did not find expected tag URI");
        }
        Ok(uri)
    }

    /// The `%xx` escapes of one UTF-8 character.
    fn scan_uri_escapes(
        &mut self,
        context: &'static str,
        start: Mark,
        into: &mut Vec<u8>,
    ) -> Scan<()> {
        let mut width = 0_usize;
        loop {
            self.cache(3)?;
            let digits = (self.peek_at(1).to_digit(16), self.peek_at(2).to_digit(16));
            let ('%', (Some(high), Some(low))) = (self.peek(), digits) else {
                return self.fail(Some((context, start)), "did not find URI escaped octet");
            };
            let octet = u8::try_from((high << 4) | low).unwrap_or(0);
            if width == 0 {
                width = if octet & 0x80 == 0 {
                    1
                } else if octet & 0xE0 == 0xC0 {
                    2
                } else if octet & 0xF0 == 0xE0 {
                    3
                } else if octet & 0xF8 == 0xF0 {
                    4
                } else {
                    return self.fail(
                        Some((context, start)),
                        "found an incorrect leading UTF-8 octet",
                    );
                };
            } else if octet & 0xC0 != 0x80 {
                return self.fail(
                    Some((context, start)),
                    "found an incorrect trailing UTF-8 octet",
                );
            }
            into.push(octet);
            self.skip();
            self.skip();
            self.skip();
            width = width.saturating_sub(1);
            if width == 0 {
                return Ok(());
            }
        }
    }
}
