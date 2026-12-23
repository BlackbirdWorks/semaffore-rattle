//! AWS credentials as the AWS SDK for Rust gives them to semaffore: static keys, the environment, web identity,
//! `AssumeRole`, the container endpoint (ECS, EKS Pod Identity) and `IMDSv2`, chained and cached.
//!
//! The shared `config` and `credentials` files give nothing: a profile that would give keys is refused. Nothing here
//! prints a key or a token.

mod cache;
mod error;
mod partition;
mod profile;
mod provider;
mod quota;
mod remote;
mod sts;

pub use cache::{load_timeout, Cached, Chain};
pub use error::CredsError;
pub use partition::dns_suffix;
pub use profile::{unsupported_profile, Profile};
pub use provider::{
    region, Context, Credentials, Environment, Files, Jitter, ProcessEnv, Provide, ProvideFuture,
    ReadFuture, RuntimeFiles, Static, SystemClock, WallClock,
};
pub use quota::RetryQuota;
pub use remote::{default_chain, AssumeRole, Container, Env, Imds, WebIdentity};
