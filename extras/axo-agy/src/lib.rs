//! Google Antigravity (`agy acp`) for `axo`: an external session driver with an isolated
//! `axo-bridge` plugin and hook bridge, sign-in, toolless completion, web search, quota
//! usage, conversation cleanup, and `agy` binary management, all owned by one [`Agy`] handle.

mod adapter;
mod agy;
mod auth;
mod binary;
mod bridge;
mod command;
mod error;
mod models;
pub mod plugin;
pub mod prompt;
mod search;
mod usage;
mod worker;

pub use agy::{Agy, AgyOptions, Credentials, DRIVER_ID};
pub use binary::{
    ACP_REGISTRY_URL, BinaryPolicy, BinarySource, BinaryState, MIN_AGY_VERSION, ResolvedBinary,
};
pub use bridge::AgyHookBridge;
pub use error::Error;
pub use plugin::StagedPlugin;
pub use search::{SearchRequest, SearchResult, SearchToolOptions};
