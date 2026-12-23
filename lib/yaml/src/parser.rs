//! The parser of libyaml (`parser.c`): a state machine with an explicit stack, so no input depth grows the call stack.

use crate::scanner::{Scan, Scanner};
use crate::token::{Kind, Lexeme, Origin, Stop};
use crate::{CollectionStyle, Event, Mark, Marked, ScalarStyle};

/// The prefix of the handle `!!` when no directive gives one.
const DEFAULT_SECONDARY: &[u8] = b"tag:yaml.org,2002:";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    StreamStart,
    ImplicitDocumentStart,
    DocumentStart,
    DocumentContent,
    DocumentEnd,
    BlockNode,
    BlockSequenceFirstEntry,
    BlockSequenceEntry,
    IndentlessSequenceEntry,
    BlockMappingFirstKey,
    BlockMappingKey,
    BlockMappingValue,
    FlowSequenceFirstEntry,
    FlowSequenceEntry,
    FlowSequenceEntryMappingKey,
    FlowSequenceEntryMappingValue,
    FlowSequenceEntryMappingEnd,
    FlowMappingFirstKey,
    FlowMappingKey,
    FlowMappingValue,
    FlowMappingEmptyValue,
    End,
}

struct TagDirective {
    handle: Vec<u8>,
    prefix: Vec<u8>,
}

/// What stopped the parser, or the tag or anchor of an event is not UTF-8.
pub(crate) enum Halt {
    Stop(Stop),
    NotUtf8(Mark),
}

impl From<Stop> for Halt {
    fn from(stop: Stop) -> Self {
        Self::Stop(stop)
    }
}

type Parsed = Result<Marked, Halt>;

/// The kind and marks of the next token; the kind stays in the queue.
struct Head<'a> {
    kind: &'a Kind,
    start: Mark,
    end: Mark,
}

/// The anchor and tag in front of a node, and where the node starts and, so far, ends.
struct Properties {
    anchor: Option<String>,
    tag: Option<Vec<u8>>,
    start: Mark,
    end: Mark,
}

pub(crate) struct Machine<'input> {
    pub(crate) scanner: Scanner<'input>,
    state: State,
    states: Vec<State>,
    marks: Vec<Mark>,
    tags: Vec<TagDirective>,
}

/// The bytes up to the first NUL, as C sees a string.
fn terminated(bytes: &[u8]) -> &[u8] {
    bytes.split(|&b| b == 0).next().unwrap_or(&[])
}

fn marked(event: Event, start: Mark, end: Mark) -> Marked {
    Marked { event, start, end }
}

fn empty_scalar(mark: Mark) -> Marked {
    let event = Event::Scalar {
        anchor: None,
        tag: None,
        value: String::new(),
        style: ScalarStyle::Plain,
    };
    marked(event, mark, mark)
}

fn parse_error<T>(
    context: Option<(&'static str, Mark)>,
    problem: &'static str,
    mark: Mark,
) -> Result<T, Halt> {
    Err(Halt::Stop(Stop {
        origin: Origin::Parser,
        problem,
        problem_mark: mark,
        context,
    }))
}

fn head(token: Option<&Lexeme>) -> Head<'_> {
    match token {
        Some(token) => Head {
            kind: &token.kind,
            start: token.start,
            end: token.end,
        },
        // the parser ends before the scanner runs out
        None => Head {
            kind: &Kind::StreamEnd,
            start: Mark::default(),
            end: Mark::default(),
        },
    }
}

impl<'input> Machine<'input> {
    pub(crate) fn new(input: &'input [u8]) -> Self {
        Self {
            scanner: Scanner::new(input),
            state: State::StreamStart,
            states: Vec::new(),
            marks: Vec::new(),
            tags: Vec::new(),
        }
    }

    fn peek(&mut self) -> Scan<Head<'_>> {
        self.scanner.peek_token().map(head)
    }

    fn skip(&mut self) {
        self.scanner.skip_token();
    }

    fn pop_state(&mut self) {
        self.state = self.states.pop().unwrap_or(State::End);
    }

    fn pop_mark(&mut self) -> Mark {
        self.marks.pop().unwrap_or_default()
    }

    /// The next event; `None` after the end of the stream.
    pub(crate) fn parse(&mut self) -> Result<Option<Marked>, Halt> {
        if self.scanner.ended() || self.state == State::End {
            return Ok(None);
        }
        let event = match self.state {
            State::StreamStart => self.stream_start(),
            State::ImplicitDocumentStart => self.document_start(true),
            State::DocumentStart => self.document_start(false),
            State::DocumentContent => self.document_content(),
            State::DocumentEnd => self.document_end(),
            State::BlockNode => self.node(true, false),
            State::BlockSequenceFirstEntry => self.block_sequence_entry(true),
            State::BlockSequenceEntry => self.block_sequence_entry(false),
            State::IndentlessSequenceEntry => self.indentless_sequence_entry(),
            State::BlockMappingFirstKey => self.block_mapping_key(true),
            State::BlockMappingKey => self.block_mapping_key(false),
            State::BlockMappingValue => self.block_mapping_value(),
            State::FlowSequenceFirstEntry => self.flow_sequence_entry(true),
            State::FlowSequenceEntry => self.flow_sequence_entry(false),
            State::FlowSequenceEntryMappingKey => self.flow_sequence_entry_mapping_key(),
            State::FlowSequenceEntryMappingValue => self.flow_sequence_entry_mapping_value(),
            State::FlowSequenceEntryMappingEnd => self.flow_sequence_entry_mapping_end(),
            State::FlowMappingFirstKey => self.flow_mapping_key(true),
            State::FlowMappingKey => self.flow_mapping_key(false),
            State::FlowMappingValue => self.flow_mapping_value(false),
            State::FlowMappingEmptyValue => self.flow_mapping_value(true),
            State::End => return Ok(None),
        };
        event.map(Some)
    }

    fn stream_start(&mut self) -> Parsed {
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        if *token.kind != Kind::StreamStart {
            return parse_error(None, "did not find expected <stream-start>", start);
        }
        self.state = State::ImplicitDocumentStart;
        self.skip();
        Ok(marked(Event::StreamStart, start, end))
    }

    fn document_start(&mut self, implicit: bool) -> Parsed {
        if !implicit {
            while *self.peek()?.kind == Kind::DocumentEnd {
                self.skip();
            }
        }
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        if *token.kind == Kind::StreamEnd {
            self.state = State::End;
            self.skip();
            return Ok(marked(Event::StreamEnd, start, end));
        }
        let explicit = matches!(
            token.kind,
            Kind::VersionDirective(..) | Kind::TagDirective { .. } | Kind::DocumentStart
        );
        if implicit && !explicit {
            self.process_directives()?;
            self.states.push(State::DocumentEnd);
            self.state = State::BlockNode;
            return Ok(marked(Event::DocumentStart { version: None }, start, start));
        }
        let version = self.process_directives()?;
        let token = self.peek()?;
        if *token.kind != Kind::DocumentStart {
            return parse_error(None, "did not find expected <document start>", token.start);
        }
        let end = token.end;
        self.states.push(State::DocumentEnd);
        self.state = State::DocumentContent;
        self.skip();
        Ok(marked(Event::DocumentStart { version }, start, end))
    }

    fn process_directives(&mut self) -> Result<Option<(i32, i32)>, Halt> {
        let mut version = None;
        loop {
            let token = self.scanner.peek_token()?;
            let Some(Lexeme { kind, start, .. }) = token else {
                break;
            };
            let start = *start;
            match kind {
                &Kind::VersionDirective(major, minor) => {
                    if version.is_some() {
                        return parse_error(None, "found duplicate %YAML directive", start);
                    }
                    if major != 1 || !matches!(minor, 1 | 2) {
                        return parse_error(None, "found incompatible YAML document", start);
                    }
                    version = Some((major, minor));
                }
                Kind::TagDirective { handle, prefix } => {
                    let directive = TagDirective {
                        handle: handle.clone(),
                        prefix: prefix.clone(),
                    };
                    if self.tags.iter().any(|t| t.handle == directive.handle) {
                        return parse_error(None, "found duplicate %TAG directive", start);
                    }
                    self.tags.push(directive);
                }
                _ => break,
            }
            self.skip();
        }
        for (handle, prefix) in [(&b"!"[..], &b"!"[..]), (b"!!", DEFAULT_SECONDARY)] {
            if self.tags.iter().all(|t| t.handle != handle) {
                self.tags.push(TagDirective {
                    handle: handle.to_vec(),
                    prefix: prefix.to_vec(),
                });
            }
        }
        Ok(version)
    }

    fn document_content(&mut self) -> Parsed {
        let token = self.peek()?;
        if matches!(
            token.kind,
            Kind::VersionDirective(..)
                | Kind::TagDirective { .. }
                | Kind::DocumentStart
                | Kind::DocumentEnd
                | Kind::StreamEnd
        ) {
            let mark = token.start;
            self.pop_state();
            return Ok(empty_scalar(mark));
        }
        self.node(true, false)
    }

    fn document_end(&mut self) -> Parsed {
        let token = self.peek()?;
        let start = token.start;
        let mut end = start;
        if *token.kind == Kind::DocumentEnd {
            end = token.end;
            self.skip();
        }
        self.tags.clear();
        self.state = State::DocumentStart;
        Ok(marked(Event::DocumentEnd, start, end))
    }

    /// Read the anchor and the tag of a node, in either order.
    fn properties(&mut self) -> Result<Properties, Halt> {
        let start = self.peek()?.start;
        let mut anchor = None;
        let mut tag: Option<(Vec<u8>, Vec<u8>, Mark)> = None;
        let mut end = start;
        while let Some(token) = self.scanner.peek_token()? {
            match &token.kind {
                Kind::Anchor(name) if anchor.is_none() => anchor = Some(name.clone()),
                Kind::Tag { handle, suffix } if tag.is_none() => {
                    tag = Some((handle.clone(), suffix.clone(), token.start));
                }
                _ => break,
            }
            end = token.end;
            self.skip();
        }
        let tag = match tag {
            None => None,
            Some((handle, suffix, _)) if handle.is_empty() => Some(suffix),
            Some((handle, suffix, mark)) => {
                let Some(directive) = self.tags.iter().find(|t| t.handle == handle) else {
                    return parse_error(
                        Some(("while parsing a node", start)),
                        "found undefined tag handle",
                        mark,
                    );
                };
                let mut full = terminated(&directive.prefix).to_vec();
                full.extend_from_slice(terminated(&suffix));
                Some(full)
            }
        };
        Ok(Properties {
            anchor,
            tag,
            start,
            end,
        })
    }

    fn node(&mut self, block: bool, indentless: bool) -> Parsed {
        let token = self.peek()?;
        if let Kind::Alias(name) = token.kind {
            let event = Event::Alias {
                anchor: name.clone(),
            };
            let (start, end) = (token.start, token.end);
            self.pop_state();
            self.skip();
            return Ok(marked(event, start, end));
        }
        let Properties {
            anchor,
            tag,
            start,
            mut end,
        } = self.properties()?;
        // the tag as the event gives it
        let text = |tag: Option<Vec<u8>>| match tag {
            None => Ok(None),
            Some(tag) => String::from_utf8(terminated(&tag).to_vec())
                .map(Some)
                .map_err(|_| Halt::NotUtf8(start)),
        };
        let token = self.peek()?;
        let (next_start, next_end) = (token.start, token.end);
        let collection = match token.kind {
            Kind::BlockEntry if indentless => {
                Some((State::IndentlessSequenceEntry, true, CollectionStyle::Block))
            }
            Kind::Scalar { value, style } => {
                let (value, style) = (value.clone(), *style);
                self.pop_state();
                self.skip();
                let event = Event::Scalar {
                    anchor,
                    tag: text(tag)?,
                    value,
                    style,
                };
                return Ok(marked(event, start, next_end));
            }
            Kind::FlowSequenceStart => {
                Some((State::FlowSequenceFirstEntry, true, CollectionStyle::Flow))
            }
            Kind::FlowMappingStart => {
                Some((State::FlowMappingFirstKey, false, CollectionStyle::Flow))
            }
            Kind::BlockSequenceStart if block => {
                Some((State::BlockSequenceFirstEntry, true, CollectionStyle::Block))
            }
            Kind::BlockMappingStart if block => {
                Some((State::BlockMappingFirstKey, false, CollectionStyle::Block))
            }
            _ => None,
        };
        if let Some((state, sequence, style)) = collection {
            end = next_end;
            self.state = state;
            let tag = text(tag)?;
            let event = if sequence {
                Event::SequenceStart { anchor, tag, style }
            } else {
                Event::MappingStart { anchor, tag, style }
            };
            return Ok(marked(event, start, end));
        }
        if anchor.is_some() || tag.is_some() {
            self.pop_state();
            let event = Event::Scalar {
                anchor,
                tag: text(tag)?,
                value: String::new(),
                style: ScalarStyle::Plain,
            };
            return Ok(marked(event, start, end));
        }
        let context = if block {
            "while parsing a block node"
        } else {
            "while parsing a flow node"
        };
        parse_error(
            Some((context, start)),
            "did not find expected node content",
            next_start,
        )
    }

    /// Take the token that opens a collection and remember where it is.
    fn open(&mut self) -> Result<(), Halt> {
        let mark = self.peek()?.start;
        self.marks.push(mark);
        self.skip();
        Ok(())
    }

    /// Take the token that closes a collection and give its end event.
    fn close(&mut self, event: Event) -> Parsed {
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        self.pop_state();
        self.pop_mark();
        self.skip();
        Ok(marked(event, start, end))
    }

    /// Parse a node unless the next token is one of `none`; then the node is an empty scalar at `mark`.
    fn node_or_empty(
        &mut self,
        then: State,
        mark: Mark,
        block: bool,
        indentless: bool,
        none: fn(&Kind) -> bool,
    ) -> Parsed {
        if none(self.peek()?.kind) {
            self.state = then;
            Ok(empty_scalar(mark))
        } else {
            self.states.push(then);
            self.node(block, indentless)
        }
    }

    fn block_sequence_entry(&mut self, first: bool) -> Parsed {
        if first {
            self.open()?;
        }
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        match token.kind {
            Kind::BlockEntry => {
                self.skip();
                self.node_or_empty(State::BlockSequenceEntry, end, true, false, |k| {
                    matches!(k, Kind::BlockEntry | Kind::BlockEnd)
                })
            }
            Kind::BlockEnd => self.close(Event::SequenceEnd),
            _ => {
                let context = ("while parsing a block collection", self.pop_mark());
                parse_error(Some(context), "did not find expected '-' indicator", start)
            }
        }
    }

    fn indentless_sequence_entry(&mut self) -> Parsed {
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        if *token.kind != Kind::BlockEntry {
            self.pop_state();
            return Ok(marked(Event::SequenceEnd, start, start));
        }
        self.skip();
        self.node_or_empty(State::IndentlessSequenceEntry, end, true, false, |k| {
            matches!(
                k,
                Kind::BlockEntry | Kind::Key | Kind::Value | Kind::BlockEnd
            )
        })
    }

    fn block_mapping_key(&mut self, first: bool) -> Parsed {
        if first {
            self.open()?;
        }
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        match token.kind {
            Kind::Key => {
                self.skip();
                self.node_or_empty(State::BlockMappingValue, end, true, true, |k| {
                    matches!(k, Kind::Key | Kind::Value | Kind::BlockEnd)
                })
            }
            Kind::BlockEnd => self.close(Event::MappingEnd),
            _ => {
                let context = ("while parsing a block mapping", self.pop_mark());
                parse_error(Some(context), "did not find expected key", start)
            }
        }
    }

    fn block_mapping_value(&mut self) -> Parsed {
        let token = self.peek()?;
        let (start, end) = (token.start, token.end);
        if *token.kind != Kind::Value {
            self.state = State::BlockMappingKey;
            return Ok(empty_scalar(start));
        }
        self.skip();
        self.node_or_empty(State::BlockMappingKey, end, true, true, |k| {
            matches!(k, Kind::Key | Kind::Value | Kind::BlockEnd)
        })
    }

    fn flow_sequence_entry(&mut self, first: bool) -> Parsed {
        if first {
            self.open()?;
        }
        if *self.peek()?.kind != Kind::FlowSequenceEnd {
            if !first {
                let token = self.peek()?;
                if *token.kind != Kind::FlowEntry {
                    let start = token.start;
                    let context = ("while parsing a flow sequence", self.pop_mark());
                    return parse_error(Some(context), "did not find expected ',' or ']'", start);
                }
                self.skip();
            }
            let token = self.peek()?;
            let (start, end) = (token.start, token.end);
            if *token.kind == Kind::Key {
                self.state = State::FlowSequenceEntryMappingKey;
                self.skip();
                let event = Event::MappingStart {
                    anchor: None,
                    tag: None,
                    style: CollectionStyle::Flow,
                };
                return Ok(marked(event, start, end));
            }
            if *token.kind != Kind::FlowSequenceEnd {
                self.states.push(State::FlowSequenceEntry);
                return self.node(false, false);
            }
        }
        self.close(Event::SequenceEnd)
    }

    fn flow_sequence_entry_mapping_key(&mut self) -> Parsed {
        let token = self.peek()?;
        let end = token.end;
        if matches!(
            token.kind,
            Kind::Value | Kind::FlowEntry | Kind::FlowSequenceEnd
        ) {
            // libyaml takes the token here even when it is the `:`; the value state then sees what follows
            self.skip();
            self.state = State::FlowSequenceEntryMappingValue;
            return Ok(empty_scalar(end));
        }
        self.states.push(State::FlowSequenceEntryMappingValue);
        self.node(false, false)
    }

    fn flow_sequence_entry_mapping_value(&mut self) -> Parsed {
        if *self.peek()?.kind == Kind::Value {
            self.skip();
            let token = self.peek()?;
            if !matches!(token.kind, Kind::FlowEntry | Kind::FlowSequenceEnd) {
                self.states.push(State::FlowSequenceEntryMappingEnd);
                return self.node(false, false);
            }
        }
        let mark = self.peek()?.start;
        self.state = State::FlowSequenceEntryMappingEnd;
        Ok(empty_scalar(mark))
    }

    fn flow_sequence_entry_mapping_end(&mut self) -> Parsed {
        let mark = self.peek()?.start;
        self.state = State::FlowSequenceEntry;
        Ok(marked(Event::MappingEnd, mark, mark))
    }

    fn flow_mapping_key(&mut self, first: bool) -> Parsed {
        if first {
            self.open()?;
        }
        if *self.peek()?.kind != Kind::FlowMappingEnd {
            if !first {
                let token = self.peek()?;
                if *token.kind != Kind::FlowEntry {
                    let start = token.start;
                    let context = ("while parsing a flow mapping", self.pop_mark());
                    return parse_error(Some(context), "did not find expected ',' or '}'", start);
                }
                self.skip();
            }
            let token = self.peek()?;
            if *token.kind == Kind::Key {
                self.skip();
                let token = self.peek()?;
                let mark = token.start;
                return self.node_or_empty(State::FlowMappingValue, mark, false, false, |k| {
                    matches!(k, Kind::Value | Kind::FlowEntry | Kind::FlowMappingEnd)
                });
            }
            if *token.kind != Kind::FlowMappingEnd {
                self.states.push(State::FlowMappingEmptyValue);
                return self.node(false, false);
            }
        }
        self.close(Event::MappingEnd)
    }

    fn flow_mapping_value(&mut self, empty: bool) -> Parsed {
        if !empty && *self.peek()?.kind == Kind::Value {
            self.skip();
            let token = self.peek()?;
            if !matches!(token.kind, Kind::FlowEntry | Kind::FlowMappingEnd) {
                self.states.push(State::FlowMappingKey);
                return self.node(false, false);
            }
        }
        let mark = self.peek()?.start;
        self.state = State::FlowMappingKey;
        Ok(empty_scalar(mark))
    }
}
