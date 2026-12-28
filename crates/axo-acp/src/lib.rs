//! Agent Client Protocol (ACP) client driver over `axo` sessions.
//!
//! Enable the `client` feature (enabled by default) to drive external ACP-compliant agent
//! harnesses through [`client::AcpDriverFactory`] and [`client::AcpDriver`], backed by
//! vendor-neutral [`adapter::AcpAdapter`] and [`adapter::HookBridge`] seams, the reusable
//! [`protocol::AcpConnection`] transport, and an authenticated loopback `axo-mcp` server.
//!
//! A future `server` feature (Track 6) will expose `axo` itself as an ACP agent alongside
//! this client surface.

#[cfg(feature = "client")]
pub mod adapter;
#[cfg(feature = "client")]
pub mod client;
#[cfg(feature = "client")]
mod config;
#[cfg(feature = "client")]
mod fs_terminal;
#[cfg(feature = "client")]
pub mod protocol;
#[cfg(feature = "client")]
mod turn;

#[cfg(feature = "client")]
pub use agent_client_protocol_schema as schema;

#[cfg(feature = "client")]
pub use adapter::{
    AcpAdapter, AcpLaunchSpec, AcpMcpEndpoint, AcpRunBridge, AgentVersionInfo, BuiltinToolPolicy,
    ConversationRole, GenericAcpAdapter, HookBridge, ParsedToolCall, ParsedUsage,
    PermissionDecision, PermissionHandler, PermissionOptionInfo, PermissionRequestInfo,
};
#[cfg(feature = "client")]
pub use client::{AcpDriver, AcpDriverFactory};

/// Errors returned by `axo-acp` setup, transport, and protocol operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Axo(#[from] axo::Error),

    #[cfg(feature = "client")]
    #[error(transparent)]
    Mcp(#[from] axo_mcp::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error("failed to spawn ACP agent subprocess: {0}")]
    Spawn(String),

    #[error("ACP JSON-RPC error ({code}): {message}")]
    Rpc {
        code: i32,
        message: String,
        data: Option<serde_json::Value>,
    },

    #[error("ACP connection closed unexpectedly{detail}")]
    Closed { detail: String },

    #[error("ACP protocol error: {0}")]
    Protocol(String),

    #[error("ACP request `{method}` timed out after {secs}s")]
    Timeout { method: String, secs: u64 },

    #[error("ACP operation cancelled")]
    Cancelled,

    #[error(
        "ACP agent does not advertise HTTP MCP support (`agentCapabilities.mcpCapabilities.http`)"
    )]
    UnsupportedMcpTransport,
}

impl Error {
    /// Whether this error represents a closed ACP connection.
    pub fn is_closed(&self) -> bool {
        matches!(self, Self::Closed { .. })
    }

    #[cfg(feature = "client")]
    pub(crate) fn into_axo(self) -> axo::Error {
        match self {
            Self::Axo(err) => err,
            Self::Cancelled => axo::Error::MaintenanceAborted,
            other => axo::Error::Host(Box::new(other)),
        }
    }
}
