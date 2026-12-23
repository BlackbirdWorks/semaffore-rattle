use std::fmt;

use crate::error::{Error, ErrorKind};
use crate::text::{decode, is_blank, Mode};

/// The most elements open at once.
pub const MAX_DEPTH: usize = 64;

/// The most attributes of one element.
pub const MAX_ATTRIBUTES: usize = 64;

/// An attribute of an element. Namespace declarations are not reported.
#[derive(Clone, PartialEq, Eq)]
pub struct Attribute<'a> {
    name: &'a str,
    value: String,
}

impl<'a> Attribute<'a> {
    /// The name without its prefix.
    #[must_use]
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// The decoded value.
    #[must_use]
    pub fn value(&self) -> &str {
        &self.value
    }
}

impl fmt::Debug for Attribute<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}=<{} bytes>", self.name, self.value.len())
    }
}

/// One step through a document. Names are without their prefixes.
#[derive(Clone, PartialEq, Eq)]
pub enum Event<'a> {
    /// An element opens. A self-closing element is followed by its [`Event::End`].
    Start {
        /// The name of the element.
        name: &'a str,
        /// Its attributes in document order.
        attributes: Vec<Attribute<'a>>,
    },
    /// All the character data up to the next tag, decoded. Blanks between elements are left out; an element that
    /// holds only blanks keeps them.
    Text(String),
    /// An element closes.
    End {
        /// The name of the element.
        name: &'a str,
    },
}

impl fmt::Debug for Event<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Start { name, attributes } => write!(f, "Start({name}, {attributes:?})"),
            Self::Text(text) => write!(f, "Text(<{} bytes>)", text.len()),
            Self::End { name } => write!(f, "End({name})"),
        }
    }
}

/// Reads a document as a sequence of events. After an error it yields nothing more.
///
/// A document is known to be whole and well formed only once the last event has been read.
pub struct Reader<'a> {
    input: &'a str,
    at: usize,
    /// Where the document starts, past a byte order mark.
    start: usize,
    /// The names of the open elements, prefixes included.
    open: Vec<&'a str>,
    seen_root: bool,
    after_start: bool,
    self_closed: bool,
    failed: bool,
}

impl fmt::Debug for Reader<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Reader(byte {} of {})", self.at, self.input.len())
    }
}

impl<'a> Reader<'a> {
    /// A reader of a document of at most `max_len` bytes.
    ///
    /// # Errors
    /// [`ErrorKind::TooLarge`] or [`ErrorKind::InvalidUtf8`].
    pub fn new(input: &'a [u8], max_len: usize) -> Result<Self, Error> {
        if input.len() > max_len {
            return Err(Error::new(ErrorKind::TooLarge, max_len));
        }
        let input = std::str::from_utf8(input)
            .map_err(|e| Error::new(ErrorKind::InvalidUtf8, e.valid_up_to()))?;
        let start = if input.starts_with('\u{feff}') {
            '\u{feff}'.len_utf8()
        } else {
            0
        };
        Ok(Self {
            input,
            at: start,
            start,
            open: Vec::new(),
            seen_root: false,
            after_start: false,
            self_closed: false,
            failed: false,
        })
    }

    fn rest(&self) -> &'a str {
        self.input.get(self.at..).unwrap_or("")
    }

    fn error(&self, kind: ErrorKind) -> Error {
        Error::new(kind, self.at)
    }

    /// An error of `kind`, or of a cut document if nothing is left.
    fn expected(&self) -> Error {
        self.error(if self.rest().is_empty() {
            ErrorKind::UnexpectedEof
        } else {
            ErrorKind::Malformed
        })
    }

    fn advance(&mut self, bytes: usize) {
        self.at = self.at.saturating_add(bytes);
    }

    fn eat(&mut self, token: &str) -> bool {
        let found = self.rest().starts_with(token);
        if found {
            self.advance(token.len());
        }
        found
    }

    /// Whether there was any blank to skip.
    fn skip_blanks(&mut self) -> bool {
        let rest = self.rest();
        let skipped = rest
            .len()
            .saturating_sub(rest.trim_start_matches(is_blank).len());
        self.advance(skipped);
        skipped > 0
    }

    /// The text up to `end`, which is consumed too.
    fn until(&mut self, end: &str) -> Result<&'a str, Error> {
        let (body, _) = self
            .rest()
            .split_once(end)
            .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, self.input.len()))?;
        self.advance(body.len().saturating_add(end.len()));
        Ok(body)
    }

    /// A name, prefix included.
    fn name(&mut self) -> Result<&'a str, Error> {
        let rest = self.rest();
        let len = rest
            .find(|c: char| !(c.is_alphanumeric() || matches!(c, '.' | '-' | '_' | ':')))
            .unwrap_or(rest.len());
        let name = rest.get(..len).unwrap_or("");
        let starts_well = name.starts_with(|c: char| c.is_alphabetic() || c == '_' || c == ':');
        if !starts_well || local(name).is_empty() {
            return Err(self.expected());
        }
        self.advance(len);
        Ok(name)
    }

    fn event(&mut self) -> Result<Option<Event<'a>>, Error> {
        if self.self_closed {
            self.self_closed = false;
            return Ok(self.close());
        }
        if let Some(text) = self.character_data()? {
            self.after_start = false;
            return Ok(Some(Event::Text(text)));
        }
        if self.rest().is_empty() {
            return if !self.open.is_empty() {
                Err(self.error(ErrorKind::UnexpectedEof))
            } else if !self.seen_root {
                Err(self.error(ErrorKind::NoRoot))
            } else {
                Ok(None)
            };
        }
        if self.rest().starts_with("</") {
            self.end_tag()
        } else {
            self.start_tag().map(Some)
        }
    }

    /// Everything up to the next tag: text, CDATA sections, and the comments and instructions between them.
    fn character_data(&mut self) -> Result<Option<String>, Error> {
        let first = self.at;
        let mut text = String::new();
        // blanks alone may be layout; a reference or a CDATA section was meant
        let mut meant = false;
        loop {
            if self.eat("<!--") {
                self.comment()?;
            } else if self.rest().starts_with("<?") {
                self.instruction()?;
            } else if self.rest().starts_with("<![CDATA[") {
                if self.open.is_empty() {
                    return Err(self.error(ErrorKind::Malformed));
                }
                self.advance("<![CDATA[".len());
                let at = self.at;
                let body = self.until("]]>")?;
                decode(body, at, Mode::Literal, &mut text)?;
                meant = true;
            } else if self.rest().starts_with("<!") {
                return Err(self.error(ErrorKind::DocType));
            } else if self.rest().starts_with('<') || self.rest().is_empty() {
                break;
            } else {
                meant |= self.run(&mut text)?;
            }
        }
        if self.open.is_empty() {
            return if meant || !text.chars().all(is_blank) {
                Err(Error::new(ErrorKind::Malformed, first))
            } else {
                Ok(None)
            };
        }
        let leaf = self.after_start && self.rest().starts_with("</");
        let kept = !text.is_empty() && (meant || leaf || !text.chars().all(is_blank));
        Ok(kept.then_some(text))
    }

    /// Plain text up to the next `<`. Answers whether it held a reference.
    fn run(&mut self, out: &mut String) -> Result<bool, Error> {
        let rest = self.rest();
        let len = rest.find('<').unwrap_or(rest.len());
        let raw = rest.get(..len).unwrap_or(rest);
        if raw.contains("]]>") {
            return Err(self.error(ErrorKind::Malformed));
        }
        let referred = decode(raw, self.at, Mode::Text, out)?;
        self.advance(len);
        Ok(referred)
    }

    fn comment(&mut self) -> Result<(), Error> {
        let at = self.at;
        let body = self.until("-->")?;
        if body.contains("--") || body.ends_with('-') {
            return Err(Error::new(ErrorKind::Malformed, at));
        }
        decode(body, at, Mode::Literal, &mut String::new()).map(|_| ())
    }

    /// An instruction is skipped. The XML declaration is one that may only open the document.
    fn instruction(&mut self) -> Result<(), Error> {
        let at = self.at;
        self.advance("<?".len());
        let body = self.until("?>")?;
        let target = body.split(is_blank).next().unwrap_or("");
        let misplaced = target.eq_ignore_ascii_case("xml") && (target != "xml" || at != self.start);
        if target.is_empty() || misplaced {
            return Err(Error::new(ErrorKind::Malformed, at));
        }
        decode(body, at, Mode::Literal, &mut String::new()).map(|_| ())
    }

    fn start_tag(&mut self) -> Result<Event<'a>, Error> {
        if self.open.is_empty() && self.seen_root {
            return Err(self.error(ErrorKind::MultipleRoots));
        }
        if self.open.len() >= MAX_DEPTH {
            return Err(self.error(ErrorKind::TooDeep));
        }
        self.advance("<".len());
        let name = self.name()?;
        let attributes = self.attributes()?;
        self.open.push(name);
        self.seen_root = true;
        self.after_start = true;
        Ok(Event::Start {
            name: local(name),
            attributes,
        })
    }

    /// The attributes of a start tag and its closing `>` or `/>`.
    fn attributes(&mut self) -> Result<Vec<Attribute<'a>>, Error> {
        let mut names: Vec<&str> = Vec::new();
        let mut attributes = Vec::new();
        loop {
            let blank = self.skip_blanks();
            if self.eat("/>") {
                self.self_closed = true;
                return Ok(attributes);
            }
            if self.eat(">") {
                return Ok(attributes);
            }
            if !blank {
                return Err(self.expected());
            }
            if names.len() >= MAX_ATTRIBUTES {
                return Err(self.error(ErrorKind::TooManyAttributes));
            }
            let at = self.at;
            let name = self.name()?;
            if names.contains(&name) {
                return Err(Error::new(ErrorKind::DuplicateAttribute, at));
            }
            names.push(name);
            let value = self.value()?;
            if name != "xmlns" && !name.starts_with("xmlns:") {
                attributes.push(Attribute {
                    name: local(name),
                    value,
                });
            }
        }
    }

    /// `="value"` or `='value'`, with blanks around the `=`.
    fn value(&mut self) -> Result<String, Error> {
        self.skip_blanks();
        if !self.eat("=") {
            return Err(self.expected());
        }
        self.skip_blanks();
        let quote = if self.eat("\"") {
            "\""
        } else if self.eat("'") {
            "'"
        } else {
            return Err(self.expected());
        };
        let at = self.at;
        let raw = self.until(quote)?;
        if raw.contains('<') {
            return Err(Error::new(ErrorKind::Malformed, at));
        }
        let mut value = String::new();
        decode(raw, at, Mode::Attribute, &mut value)?;
        Ok(value)
    }

    fn end_tag(&mut self) -> Result<Option<Event<'a>>, Error> {
        let at = self.at;
        self.advance("</".len());
        let name = self.name()?;
        self.skip_blanks();
        if !self.eat(">") {
            return Err(self.expected());
        }
        if self.open.last() != Some(&name) {
            return Err(Error::new(ErrorKind::MismatchedTag, at));
        }
        Ok(self.close())
    }

    fn close(&mut self) -> Option<Event<'a>> {
        self.after_start = false;
        self.open.pop().map(|name| Event::End { name: local(name) })
    }
}

fn local(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

impl<'a> Iterator for Reader<'a> {
    type Item = Result<Event<'a>, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let event = self.event();
        self.failed = event.is_err();
        event.transpose()
    }
}
