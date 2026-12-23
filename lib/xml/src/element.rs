use std::fmt;

use crate::error::{Error, ErrorKind};
use crate::reader::{Attribute, Event, Reader};

/// An element of a document read whole. Its depth is at most [`crate::MAX_DEPTH`].
#[derive(Clone, PartialEq, Eq)]
pub struct Element<'a> {
    name: &'a str,
    attributes: Vec<Attribute<'a>>,
    children: Vec<Element<'a>>,
    text: String,
}

impl<'a> Element<'a> {
    /// The root of a document of at most `max_len` bytes. Nothing is answered unless the whole document is well
    /// formed, so a cut answer never passes for a shorter one.
    ///
    /// # Errors
    /// Any [`ErrorKind`].
    pub fn parse(input: &'a [u8], max_len: usize) -> Result<Self, Error> {
        let mut open: Vec<Element<'a>> = Vec::new();
        let mut root = None;
        for event in Reader::new(input, max_len)? {
            match event? {
                Event::Start { name, attributes } => open.push(Element {
                    name,
                    attributes,
                    children: Vec::new(),
                    text: String::new(),
                }),
                Event::Text(text) => {
                    if let Some(element) = open.last_mut() {
                        element.text.push_str(&text);
                    }
                }
                Event::End { .. } => {
                    if let Some(element) = open.pop() {
                        match open.last_mut() {
                            Some(parent) => parent.children.push(element),
                            None => root = Some(element),
                        }
                    }
                }
            }
        }
        root.ok_or_else(|| Error::new(ErrorKind::NoRoot, input.len()))
    }

    /// The name without its prefix.
    #[must_use]
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// The character data directly in this element, decoded.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The attributes in document order.
    #[must_use]
    pub fn attributes(&self) -> &[Attribute<'a>] {
        &self.attributes
    }

    /// The value of the first attribute of this name.
    #[must_use]
    pub fn attribute(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|a| a.name() == name)
            .map(Attribute::value)
    }

    /// The first child of this name.
    #[must_use]
    pub fn child(&self, name: &str) -> Option<&Element<'a>> {
        self.children.iter().find(|c| c.name == name)
    }

    /// The children of this name, in document order.
    pub fn children<'s>(&'s self, name: &'s str) -> impl Iterator<Item = &'s Element<'a>> {
        self.children.iter().filter(move |c| c.name == name)
    }

    /// The text of the first child of this name.
    #[must_use]
    pub fn child_text(&self, name: &str) -> Option<&str> {
        self.child(name).map(Element::text)
    }
}

impl fmt::Debug for Element<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Element({}, {:?}, <{} bytes>, {:?})",
            self.name,
            self.attributes,
            self.text.len(),
            self.children
        )
    }
}
