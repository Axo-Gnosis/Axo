#![recursion_limit = "256"]

//! Model Context Protocol (MCP) server and client integration for `axo` sessions.
//!
//! - Enable the `server` feature (enabled by default) to expose an [`axo::Session`] or
//!   [`axo::DriverInitContext`] over Streamable HTTP ([`server::router`],
//!   [`server::serve_loopback`]) or stdio/async-I/O ([`server::serve_stdio`],
//!   [`server::serve_io`]).
//! - Enable the `client` feature to attach external local stdio and remote Streamable HTTP
//!   MCP servers to `axo` sessions through [`McpManager`].

#[cfg(feature = "client")]
pub mod client;
#[cfg(feature = "config")]
pub mod config;
#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "server")]
mod transport;

#[cfg(feature = "client")]
pub use client::{
    McpEvent, McpIconTheme, McpManager, McpManagerOptions, McpProbeCapabilities, McpProbeResult,
    McpScope, McpScopeOptions, McpServerIcon, McpServerInfo, McpServerMemory, McpServerPhase,
    McpServerStatus, McpTarget, McpToolSummary, SessionMcpOverrides,
};
#[cfg(feature = "config")]
pub use config::{
    McpConfig, McpDiagnostic, McpOAuthConfig, McpProblem, McpProblemKind, McpProtocolMode,
    McpServerConfig, McpServerSource, McpTransportConfig, ProjectMcpDiscovery,
    discover_project_mcp, parse_mcp_config_json, parse_mcp_server_entry, validate_server_config,
};
#[cfg(feature = "server")]
pub use server::{
    CallIdResolver, LoopbackMcpServer, McpServerOptions, McpSessionTarget, SessionMcpServer,
    router, router_with_cancel, serve_io, serve_io_with_cancel, serve_loopback, serve_stdio,
};

/// Errors returned by `axo-mcp` transports and setup routines.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Axo(#[from] axo::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[cfg(feature = "server")]
    #[error("MCP server initialization failed: {0}")]
    Initialize(#[from] Box<rmcp::service::ServerInitializeError>),

    #[cfg(any(feature = "server", feature = "client"))]
    #[error("MCP service task failed: {0}")]
    Join(#[from] tokio::task::JoinError),

    #[cfg(feature = "client")]
    #[error("MCP client initialization failed: {0}")]
    ClientInit(String),

    #[cfg(feature = "client")]
    #[error("Invalid MCP configuration: {0}")]
    Config(String),

    #[cfg(feature = "client")]
    #[error("MCP server not found: {0}")]
    ServerNotFound(String),

    #[cfg(feature = "client")]
    #[error("MCP session not attached: {0}")]
    SessionNotAttached(String),

    #[cfg(feature = "client")]
    #[error("MCP scope not found or closed: {0}")]
    ScopeNotFound(String),

    #[cfg(feature = "client")]
    #[error("MCP authentication error: {0}")]
    Auth(String),

    #[cfg(feature = "client")]
    #[error("MCP transport error: {0}")]
    Transport(String),

    #[cfg(feature = "client")]
    #[error("MCP operation cancelled")]
    Cancelled,

    #[cfg(feature = "client")]
    #[error("MCP manager shut down")]
    ShutDown,
}
