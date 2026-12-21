//! Model Context Protocol (MCP) server over `axo` sessions.
//!
//! Enable the `server` feature (enabled by default) to expose an [`axo::Session`] or
//! [`axo::DriverInitContext`] over Streamable HTTP ([`server::router`],
//! [`server::serve_loopback`]) or stdio/async-I/O ([`server::serve_stdio`],
//! [`server::serve_io`]).
//!
//! A future `client` feature (Track 5) will connect `axo` sessions to external MCP tool
//! servers alongside this server surface.

#[cfg(feature = "server")]
pub mod server;
#[cfg(feature = "server")]
mod transport;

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

    #[cfg(feature = "server")]
    #[error("MCP service task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
}
