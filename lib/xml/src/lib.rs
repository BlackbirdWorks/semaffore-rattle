//! A small strict reader for the XML that AWS S3 and STS answer with.
//!
//! Namespace prefixes are ignored. Only the five predefined entities and character references are expanded, and a
//! document that declares anything is refused, so no entity can grow or reach outside the document.
//!
//! Errors say where a document is wrong and quote none of it, and `Debug` output shows names and lengths only, since
//! these answers hold credentials and keys.

mod element;
mod error;
mod reader;
mod text;

pub use element::Element;
pub use error::{Error, ErrorKind};
pub use reader::{Attribute, Event, Reader, MAX_ATTRIBUTES, MAX_DEPTH};
