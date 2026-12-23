//! The block YAML that `yaml_serde` (libyaml's emitter, unlimited width, unicode) writes for the two documents of a
//! saved state, and the reading of the manifest.

use std::collections::BTreeMap;

use sr_yaml::{Event, Parser, ScalarStyle};

/// What is written.
pub(crate) enum Node {
    Text(String),
    Number(u64),
    Map(Vec<(&'static str, Node)>),
    List(Vec<Node>),
}

/// The document with `entries` at its root.
pub(crate) fn emit(entries: &[(&'static str, Node)]) -> String {
    let mut out = Emitter { out: String::new() };
    out.map(entries, 0, true);
    out.line();
    out.out
}

struct Emitter {
    out: String,
}

/// The column after `indent` levels.
fn deeper(indent: usize) -> usize {
    indent.saturating_add(2)
}

impl Emitter {
    /// Ends the line unless it has ended.
    fn line(&mut self) {
        if !self.out.is_empty() && !self.out.ends_with(is_break) {
            self.out.push('\n');
        }
    }

    fn pad(&mut self, indent: usize) {
        for _ in 0..indent {
            self.out.push(' ');
        }
    }

    fn map(&mut self, entries: &[(&'static str, Node)], indent: usize, mut inline: bool) {
        for (name, node) in entries {
            if !inline {
                self.line();
                self.pad(indent);
            }
            inline = false;
            self.out.push_str(name);
            self.out.push(':');
            match node {
                Node::Text(_) | Node::Number(_) => {
                    self.out.push(' ');
                    self.scalar(node, deeper(indent));
                }
                Node::Map(entries) => {
                    self.line();
                    self.pad(deeper(indent));
                    self.map(entries, deeper(indent), true);
                }
                Node::List(items) if items.is_empty() => self.out.push_str(" []"),
                // a sequence in a mapping is not indented
                Node::List(items) => self.list(items, indent),
            }
        }
    }

    fn list(&mut self, items: &[Node], indent: usize) {
        for node in items {
            self.line();
            self.pad(indent);
            self.out.push_str("- ");
            match node {
                Node::Map(entries) => self.map(entries, deeper(indent), true),
                Node::Text(_) | Node::Number(_) => self.scalar(node, deeper(indent)),
                // neither document nests a sequence in a sequence
                Node::List(_) => {}
            }
        }
    }

    fn scalar(&mut self, node: &Node, indent: usize) {
        let text = match node {
            Node::Number(number) => {
                self.out.push_str(&number.to_string());
                return;
            }
            Node::Text(text) => text,
            Node::Map(_) | Node::List(_) => return,
        };
        let shape = Shape::of(text);
        // `yaml_serde` chooses a literal block for a line feed, quotes for what would not read back as text
        if text.contains('\n') {
            if shape.block {
                self.literal(text, indent);
            } else {
                self.double(text);
            }
        } else if !reads_as_other(text) && shape.plain {
            self.out.push_str(text);
        } else if shape.single {
            self.single(text, indent);
        } else {
            self.double(text);
        }
    }

    fn literal(&mut self, text: &str, indent: usize) {
        self.out.push('|');
        if text.starts_with(|c| c == ' ' || is_break(c)) {
            self.out.push('2');
        }
        let mut last = text.chars().rev();
        let (end, before) = (last.next(), last.next());
        if !end.is_some_and(is_break) {
            self.out.push('-');
        } else if before.filter(|c| !is_break(*c)).is_none() {
            self.out.push('+');
        }
        self.out.push('\n');
        let mut breaks = true;
        for c in text.chars() {
            if is_break(c) {
                self.out.push(c);
                breaks = true;
            } else {
                if breaks {
                    self.pad(indent);
                }
                self.out.push(c);
                breaks = false;
            }
        }
    }

    fn single(&mut self, text: &str, indent: usize) {
        self.out.push('\'');
        let mut breaks = false;
        for c in text.chars() {
            if is_break(c) {
                if !breaks && c == '\n' {
                    self.out.push('\n');
                }
                self.out.push(c);
                breaks = true;
                continue;
            }
            if breaks {
                self.pad(indent);
                breaks = false;
            }
            if c == '\'' {
                self.out.push('\'');
            }
            self.out.push(c);
        }
        if breaks {
            self.pad(indent);
        }
        self.out.push('\'');
    }

    fn double(&mut self, text: &str) {
        self.out.push('"');
        for c in text.chars() {
            if printable(c) && !is_break(c) && c != '"' && c != '\\' {
                self.out.push(c);
                continue;
            }
            self.out.push('\\');
            let short = match c {
                '\0' => Some('0'),
                '\x07' => Some('a'),
                '\x08' => Some('b'),
                '\t' => Some('t'),
                '\n' => Some('n'),
                '\x0b' => Some('v'),
                '\x0c' => Some('f'),
                '\r' => Some('r'),
                '\x1b' => Some('e'),
                '"' => Some('"'),
                '\\' => Some('\\'),
                '\u{85}' => Some('N'),
                '\u{a0}' => Some('_'),
                '\u{2028}' => Some('L'),
                '\u{2029}' => Some('P'),
                _ => None,
            };
            let code = u32::from(c);
            match short {
                Some(short) => self.out.push(short),
                None if code <= 0xff => self.out.push_str(&format!("x{code:02X}")),
                None if code <= 0xffff => self.out.push_str(&format!("u{code:04X}")),
                None => self.out.push_str(&format!("U{code:08X}")),
            }
        }
        self.out.push('"');
    }
}

fn is_break(c: char) -> bool {
    matches!(c, '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

/// What libyaml writes unescaped.
fn printable(c: char) -> bool {
    matches!(c, '\n' | ' '..='~' | '\u{a0}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..)
        && c != '\u{feff}'
}

/// The styles that libyaml allows for a value of a block mapping or sequence.
struct Shape {
    plain: bool,
    single: bool,
    block: bool,
}

impl Shape {
    fn of(text: &str) -> Self {
        let blankz = |c: Option<char>| {
            matches!(
                c,
                None | Some(' ' | '\t' | '\r' | '\n' | '\u{85}' | '\u{2028}' | '\u{2029}')
            )
        };
        let mut indicator = text.starts_with("---") || text.starts_with("...");
        let (mut special, mut line_breaks, mut break_space, mut space_break) =
            (false, false, false, false);
        let (mut previous_space, mut previous_break) = (false, false);
        let mut preceded = true;
        let mut chars = text.chars().peekable();
        let mut first = true;
        while let Some(c) = chars.next() {
            let followed = blankz(chars.peek().copied());
            indicator |= match c {
                '#' => first || preceded,
                ',' | '[' | ']' | '{' | '}' | '&' | '*' | '!' | '|' | '>' | '\'' | '"' | '%'
                | '@' | '`' => first,
                '?' => first && followed,
                ':' => followed,
                '-' => first && followed,
                _ => false,
            };
            special |= !printable(c);
            line_breaks |= is_break(c);
            break_space |= c == ' ' && previous_break;
            space_break |= is_break(c) && previous_space;
            previous_space = c == ' ';
            previous_break = is_break(c);
            preceded = blankz(Some(c));
            first = false;
        }
        let edge = |c: char| c == ' ' || is_break(c);
        let outer = text.starts_with(edge) || text.ends_with(edge);
        let quoted_only = space_break || special;
        Self {
            plain: !(text.is_empty()
                || indicator
                || outer
                || break_space
                || quoted_only
                || line_breaks),
            single: !(break_space || quoted_only),
            block: !(text.ends_with(' ') || quoted_only),
        }
    }
}

/// Whether the plain text would read as null, a boolean or a number (`yaml_serde` quotes it then).
fn reads_as_other(text: &str) -> bool {
    let number = text.strip_prefix(['-', '+']).unwrap_or(text);
    let leading_zero = number
        .strip_prefix('0')
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()));
    matches!(
        text,
        "" | "~"
            | "null"
            | "Null"
            | "NULL"
            | "true"
            | "True"
            | "TRUE"
            | "false"
            | "False"
            | "FALSE"
    ) || leading_zero
        || is_integer(text)
        || is_float(text)
}

fn is_integer(text: &str) -> bool {
    let (sign, rest) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text.strip_prefix('+').unwrap_or(text)),
    };
    let (radix, digits) = [("0x", 16), ("0o", 8), ("0b", 2)]
        .iter()
        .find_map(|(prefix, radix)| Some((*radix, rest.strip_prefix(prefix)?)))
        .unwrap_or((10, rest));
    if digits.starts_with(['+', '-']) {
        return false;
    }
    let number = format!("{sign}{digits}");
    if sign.is_empty() {
        u128::from_str_radix(&number, radix).is_ok()
    } else {
        i128::from_str_radix(&number, radix).is_ok()
    }
}

fn is_float(text: &str) -> bool {
    let unsigned = match text.strip_prefix('+') {
        Some(rest) if rest.starts_with(['+', '-']) => return false,
        Some(rest) => rest,
        None => text,
    };
    matches!(unsigned, ".inf" | ".Inf" | ".INF")
        || matches!(text, "-.inf" | "-.Inf" | "-.INF" | ".nan" | ".NaN" | ".NAN")
        || unsigned.parse::<f64>().is_ok_and(f64::is_finite)
}

/// The tags that change how a plain scalar is read.
const INT: &str = "tag:yaml.org,2002:int";
const NULL: &str = "tag:yaml.org,2002:null";

/// One node or the end of a collection, in the order of the text.
enum Item {
    Scalar {
        text: String,
        plain: bool,
        tag: Option<String>,
    },
    /// A sequence or a mapping, and where its end is.
    Collection {
        mapping: bool,
        end: usize,
    },
    /// `*anchor`, resolved to the node that had the name when the alias was read.
    Alias(usize),
    End,
}

/// A document as `yaml_serde` holds it: nothing is built of it until a field asks, and nothing here recurses.
pub(crate) struct Document(Vec<Item>);

impl Document {
    pub(crate) fn root(&self) -> Tree<'_> {
        Tree {
            items: &self.0,
            at: 0,
        }
    }
}

/// A node of a document. An alias is followed where the node is read, and only there.
#[derive(Clone, Copy)]
pub(crate) struct Tree<'a> {
    items: &'a [Item],
    at: usize,
}

impl<'a> Tree<'a> {
    /// The item of the node, that of its anchor for an alias.
    fn resolved(self) -> Option<(usize, &'a Item)> {
        match self.items.get(self.at)? {
            Item::Alias(target) => Some((*target, self.items.get(*target)?)),
            item => Some((self.at, item)),
        }
    }

    /// Where the node after this one starts.
    fn after(self) -> Option<usize> {
        match self.items.get(self.at)? {
            Item::Collection { end, .. } => end.checked_add(1),
            Item::Scalar { .. } | Item::Alias(_) | Item::End => self.at.checked_add(1),
        }
    }

    /// The nodes in the collection whose start is at `start` and whose end is at `end`.
    fn children(self, start: usize, end: usize) -> impl Iterator<Item = Tree<'a>> {
        let items = self.items;
        let node = move |at: usize| (at < end).then_some(Tree { items, at });
        std::iter::successors(start.checked_add(1).and_then(node), move |child| {
            child.after().and_then(node)
        })
    }

    /// An empty plain scalar, which stands for an empty collection.
    fn is_empty_scalar(item: &Item) -> bool {
        matches!(item, Item::Scalar { text, plain: true, .. } if text.is_empty())
    }

    /// The members of a mapping that has each of `names` at most once; the others are not looked at.
    pub(crate) fn members<const N: usize>(self, names: [&str; N]) -> Option<[Option<Tree<'a>>; N]> {
        let mut found: [Option<Tree<'a>>; N] = [None; N];
        let (start, end) = match self.resolved()? {
            (
                at,
                Item::Collection {
                    mapping: true, end, ..
                },
            ) => (at, *end),
            (_, item) if Self::is_empty_scalar(item) => return Some(found),
            _ => return None,
        };
        let mut children = self.children(start, end);
        while let Some(key) = children.next() {
            let name = key.str()?;
            let value = children.next()?;
            let Some(slot) = names
                .iter()
                .position(|known| *known == name)
                .and_then(|at| found.get_mut(at))
            else {
                continue;
            };
            if slot.replace(value).is_some() {
                return None;
            }
        }
        Some(found)
    }

    fn str(self) -> Option<&'a str> {
        match self.resolved()?.1 {
            Item::Scalar { text, .. } => Some(text),
            Item::Collection { .. } | Item::Alias(_) | Item::End => None,
        }
    }

    pub(crate) fn text(self) -> Option<String> {
        self.str().map(str::to_owned)
    }

    /// An unsigned number as `yaml_serde` reads one: plain (or a literal tagged `!!int`), in decimal without a leading
    /// zero, or in another base behind its prefix.
    pub(crate) fn number(self) -> Option<u64> {
        let (_, Item::Scalar { text, plain, tag }) = self.resolved()? else {
            return None;
        };
        if !*plain && tag.as_deref() != Some(INT) {
            return None;
        }
        let unsigned = text.strip_prefix('+').unwrap_or(text);
        for (prefix, radix) in [("0x", 16), ("0o", 8), ("0b", 2)] {
            if let Some(rest) = unsigned.strip_prefix(prefix) {
                if rest.starts_with(['+', '-']) {
                    return None;
                }
                if let Ok(number) = u64::from_str_radix(rest, radix) {
                    return Some(number);
                }
            }
        }
        let zero_led = unsigned.len() > 1
            && unsigned.starts_with('0')
            && unsigned.bytes().all(|b| b.is_ascii_digit());
        if unsigned.starts_with(['+', '-']) || zero_led {
            return None;
        }
        unsigned.parse().ok()
    }

    pub(crate) fn list(self) -> Option<Vec<Tree<'a>>> {
        match self.resolved()? {
            (
                at,
                Item::Collection {
                    mapping: false,
                    end,
                },
            ) => Some(self.children(at, *end).collect()),
            (_, item) if Self::is_empty_scalar(item) => Some(Vec::new()),
            _ => None,
        }
    }

    pub(crate) fn is_null(self) -> bool {
        let Some((
            _,
            Item::Scalar {
                text,
                plain: true,
                tag,
            },
        )) = self.resolved()
        else {
            return false;
        };
        let word = matches!(text.as_str(), "~" | "null" | "Null" | "NULL");
        match tag.as_deref() {
            None => word || text.is_empty(),
            Some(tag) => tag == NULL && word,
        }
    }
}

/// The one document of `body`; none when it is not YAML, names an anchor that is not there, or is not one document.
pub(crate) fn read(body: &[u8]) -> Option<Document> {
    let mut parser = Parser::new(body).ok()?;
    let mut items = Vec::new();
    let mut anchors: BTreeMap<String, usize> = BTreeMap::new();
    // the collections that have not ended
    let mut open = Vec::new();
    let mut documents = 0_u8;
    loop {
        let at = items.len();
        let (anchor, item) = match parser.next_event().ok()??.event {
            Event::StreamStart | Event::DocumentEnd => continue,
            Event::DocumentStart { .. } => {
                documents = documents.saturating_add(1);
                if documents > 1 {
                    return None;
                }
                continue;
            }
            Event::StreamEnd => return (documents == 1).then_some(Document(items)),
            Event::Alias { anchor } => (None, Item::Alias(*anchors.get(&anchor)?)),
            Event::Scalar {
                anchor,
                tag,
                value,
                style,
            } => (
                anchor,
                Item::Scalar {
                    text: value,
                    plain: style == ScalarStyle::Plain,
                    tag,
                },
            ),
            Event::SequenceStart { anchor, .. } => {
                open.push(at);
                (
                    anchor,
                    Item::Collection {
                        mapping: false,
                        end: at,
                    },
                )
            }
            Event::MappingStart { anchor, .. } => {
                open.push(at);
                (
                    anchor,
                    Item::Collection {
                        mapping: true,
                        end: at,
                    },
                )
            }
            Event::SequenceEnd | Event::MappingEnd => {
                if let Some(Item::Collection { end, .. }) = items.get_mut(open.pop()?) {
                    *end = at;
                }
                (None, Item::End)
            }
        };
        if let Some(anchor) = anchor {
            anchors.insert(anchor, at);
        }
        items.push(item);
    }
}
