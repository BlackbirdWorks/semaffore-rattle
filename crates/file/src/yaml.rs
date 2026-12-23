//! The block YAML that `yaml_serde` (libyaml's emitter, unlimited width, unicode) writes for the two documents of a
//! saved state, and the reading of the manifest.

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

/// What is read.
pub(crate) enum Tree {
    Scalar { text: String, plain: bool },
    Map(Vec<(String, Tree)>),
    List(Vec<Tree>),
}

impl Tree {
    /// The members of a mapping that has each of `names` at most once; the others are ignored.
    pub(crate) fn members<const N: usize>(self, names: [&str; N]) -> Option<[Option<Tree>; N]> {
        let Self::Map(entries) = self else {
            return None;
        };
        let mut found: [Option<Tree>; N] = std::array::from_fn(|_| None);
        for (name, node) in entries {
            let Some(slot) = names
                .iter()
                .position(|known| *known == name)
                .and_then(|at| found.get_mut(at))
            else {
                continue;
            };
            if slot.replace(node).is_some() {
                return None;
            }
        }
        Some(found)
    }

    pub(crate) fn text(self) -> Option<String> {
        match self {
            Self::Scalar { text, .. } => Some(text),
            Self::Map(_) | Self::List(_) => None,
        }
    }

    pub(crate) fn number(self) -> Option<u64> {
        match self {
            Self::Scalar { text, plain: true } => text.parse().ok(),
            Self::Scalar { .. } | Self::Map(_) | Self::List(_) => None,
        }
    }

    pub(crate) fn list(self) -> Option<Vec<Tree>> {
        match self {
            Self::List(items) => Some(items),
            Self::Scalar { .. } | Self::Map(_) => None,
        }
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self, Self::Scalar { text, plain: true }
            if matches!(text.as_str(), "" | "~" | "null" | "Null" | "NULL"))
    }
}

/// The nesting that is read; a manifest has four levels.
const DEPTH: usize = 64;

/// The one document of `body`; none when it is not YAML, has an alias (the writer makes none) or is nested too deep.
pub(crate) fn read(body: &[u8]) -> Option<Tree> {
    let mut parser = Parser::new(body).ok()?;
    let mut root = None;
    loop {
        match parser.next_event().ok()??.event {
            Event::StreamStart | Event::DocumentEnd => {}
            Event::StreamEnd => return root,
            Event::DocumentStart { .. } => {
                if root.is_some() {
                    return None;
                }
                let first = parser.next_event().ok()??.event;
                root = Some(node(&mut parser, first, 0)?);
            }
            _ => return None,
        }
    }
}

fn node(parser: &mut Parser<'_>, event: Event, depth: usize) -> Option<Tree> {
    if depth > DEPTH {
        return None;
    }
    let inner = depth.saturating_add(1);
    match event {
        Event::Scalar { value, style, .. } => Some(Tree::Scalar {
            text: value,
            plain: style == ScalarStyle::Plain,
        }),
        Event::SequenceStart { .. } => {
            let mut items = Vec::new();
            loop {
                match parser.next_event().ok()??.event {
                    Event::SequenceEnd => return Some(Tree::List(items)),
                    next => items.push(node(parser, next, inner)?),
                }
            }
        }
        Event::MappingStart { .. } => {
            let mut entries = Vec::new();
            loop {
                let name = match parser.next_event().ok()??.event {
                    Event::MappingEnd => return Some(Tree::Map(entries)),
                    Event::Scalar { value, .. } => value,
                    _ => return None,
                };
                let next = parser.next_event().ok()??.event;
                entries.push((name, node(parser, next, inner)?));
            }
        }
        Event::StreamStart
        | Event::StreamEnd
        | Event::DocumentStart { .. }
        | Event::DocumentEnd
        | Event::Alias { .. }
        | Event::SequenceEnd
        | Event::MappingEnd => None,
    }
}
