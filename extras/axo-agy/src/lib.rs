//! Google Antigravity (`agy acp`) external driver, isolated `axo-bridge` plugin,
//! binary resolver, warm web-search worker/tool, and quota usage for `axo`.

pub mod adapter;
pub mod binary;
pub mod bridge;
pub mod error;
pub mod plugin;
pub mod prompt;
pub mod search;
pub mod usage;

pub use adapter::{Agy, AgyAdapter, AgyOptions, builtin_models};
pub use binary::{
    ACP_REGISTRY_URL, AGY_REGISTRY_AGENT_ID, BinaryPolicy, BinarySource, BinaryState,
    MIN_AGY_VERSION, RegistryRelease, ResolvedBinary, ensure_binary, resolve_existing,
    update_managed, version_meets_minimum,
};
pub use bridge::AgyHookBridge;
pub use error::Error;
pub use plugin::StagedPlugin;
pub use search::{SearchRequest, SearchResult, SearchToolOptions, SearchWorker, build_search_tool};
pub use usage::{fetch_usage, parse_usage_json};
