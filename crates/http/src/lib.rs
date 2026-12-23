//! The HTTP serving layer of the relay. Routes, the OFREP handlers, authentication and CORS are not ported yet.

pub mod auth;
pub mod configsync;
pub mod cors;
pub mod etag;
pub mod gojson;
mod h1;
mod h2;
pub mod listen;
pub mod ofrep;
pub mod pretag;
pub mod request;
pub mod server;
pub mod service;
pub mod spanattr;
pub mod tls;
mod transport;
