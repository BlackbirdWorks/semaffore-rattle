//! The HTTP serving layer of the relay.

pub mod auth;
mod config_info;
pub mod configsync;
pub mod cors;
pub mod etag;
pub mod gojson;
mod h1;
mod h2;
pub mod listen;
pub mod ofrep;
pub mod otel_info;
pub mod pretag;
pub mod request;
pub mod server;
pub mod service;
pub mod spanattr;
pub mod tls;
pub mod traced;
mod transport;
