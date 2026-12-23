//! AWS credentials as the AWS SDK for Rust gives them to semaffore: static keys, the environment, web identity,
//! `AssumeRole`, the container endpoint (ECS, EKS Pod Identity) and `IMDSv2`, chained and cached.
//!
//! The shared `config` and `credentials` files are not read. Nothing here prints a key or a token.

mod cache;
mod error;
mod provider;
mod remote;

pub use cache::{Cached, Chain};
pub use error::CredsError;
pub use provider::{
    region, Context, Credentials, Environment, Files, Jitter, ProcessEnv, Provide, ProvideFuture,
    ReadFuture, RuntimeFiles, Static, SystemClock, WallClock,
};
pub use remote::{default_chain, AssumeRole, Container, Env, Imds, WebIdentity};
