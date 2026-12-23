//! JSON for the relay, in the place of `serde_json` 1 as semaffore builds it (`float_roundtrip`, without
//! `preserve_order` or `arbitrary_precision`): the same accepted texts, error messages and written bytes.
//!
//! [`parse`] gives a [`Value`] whose objects are sorted by name. [`Reader`] gives the members in the order written.
//! [`to_vec`] writes compact JSON, [`to_go_vec`] the bytes of Go's `encoding/json`, and [`Writer`] either of them
//! without a [`Value`].

mod error;
mod float;
mod number;
mod reader;
mod value;
mod writer;

pub use error::{Error, ErrorKind};
pub use number::Number;
pub use reader::{is_json, Event, Reader};
pub use value::{parse, Map, Value};
pub use writer::{to_go_vec, to_string, to_vec, Style, Writer};
