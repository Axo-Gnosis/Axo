//! Host-owned MCP client manager (`McpManager`) attaching external MCP servers to `axo` sessions.

mod auth;
mod cache;
pub(crate) use crate::config;
mod http;
mod naming;
mod pool;
mod prompts;
mod resources;
mod skills;
mod stdio;
mod tool;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axo::context::Diagnostic;
use axo::exec::host::ProcessSupervisor;
use axo::{EnvMap, Exposure, Session};
use axo_ai::{CredentialStore, LoginInteraction};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::Error;
use config::{McpConfig, McpDiagnostic, McpProblem, McpProtocolMode, McpServerSource};

use pool::ManagerInner;

/// Maps an [`McpProtocolMode`] to the corresponding `rmcp` client lifecycle mode.
pub(crate) fn lifecycle_for_mode(mode: McpProtocolMode) -> rmcp::service::ClientLifecycleMode {
    use rmcp::model::ProtocolVersion;
    use rmcp::service::ClientLifecycleMode;
    match mode {
        McpProtocolMode::Default | McpProtocolMode::Legacy => ClientLifecycleMode::Initialize,
        McpProtocolMode::V20260728 => ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        },
        McpProtocolMode::Auto => ClientLifecycleMode::Auto {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            legacy_version: Some(ProtocolVersion::V_2025_11_25),
        },
    }
}

/// Construction options for [`McpManager`].
pub struct McpManagerOptions {
    pub supervisor: Arc<ProcessSupervisor>,
    /// Optional disk directory for secret-free catalog & negotiated-protocol caching (`None` disables).
    pub cache_dir: Option<PathBuf>,
    /// Optional host credential store for OAuth 2.1 tokens.
    pub credentials: Option<Arc<dyn CredentialStore>>,
    /// Optional Client ID Metadata Document (CIMD) URL advertised during OAuth 2.1.
    pub oauth_client_metadata_url: Option<String>,
    /// Optional fixed loopback port for the OAuth callback listener (`None` uses an ephemeral port).
    pub oauth_callback_port: Option<u16>,
    /// Host base environment used when expanding non-session server configs.
    pub base_env: Arc<EnvMap>,
    /// Client implementation name sent in MCP handshakes (e.g. `"axo"` or host name).
    pub client_name: String,
    /// Client implementation version sent in MCP handshakes.
    pub client_version: String,
    /// Allow non-loopback private/RFC1918 HTTP targets (default `false`; explicit loopback still allowed).
    pub allow_private_http: bool,
    /// Optional startup connect timeout override (default 15 s).
    pub connect_timeout: Option<Duration>,
    /// Optional idle-reaper poll interval override (default 15 s; lower in tests).
    pub idle_check_interval: Option<Duration>,
}

impl McpManagerOptions {
    /// Creates options with safe defaults (`allow_private_http: false`, host env snapshot).
    pub fn new(supervisor: Arc<ProcessSupervisor>) -> Self {
        Self {
            supervisor,
            cache_dir: None,
            credentials: None,
            oauth_client_metadata_url: None,
            oauth_callback_port: None,
            base_env: Arc::new(std::env::vars_os().collect()),
            client_name: "axo".into(),
            client_version: env!("CARGO_PKG_VERSION").into(),
            allow_private_http: false,
            connect_timeout: None,
            idle_check_interval: None,
        }
    }
}

/// Optional per-session MCP server overrides supplied to [`McpManager::attach_with`].
#[derive(Debug, Clone, Default)]
pub struct SessionMcpOverrides {
    pub servers: McpConfig,
    pub disabled_servers: Vec<String>,
}

/// Lifecycle phase of an MCP server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpServerPhase {
    /// Configured, never connected yet, no cached catalog on disk.
    Cold,
    /// Configured with a valid disk catalog cache; process/connection not yet open.
    Cached,
    /// Handshake or transport startup in progress.
    Connecting,
    /// Connected and serving calls.
    Ready,
    /// Remote server returned 401/403 and awaits user OAuth sign-in / scope upgrade.
    NeedsAuth,
    /// Discovered in a project `.mcp.json` while `ProjectAccess::Read` (not started).
    Untrusted,
    /// Explicitly disabled by user/host config.
    Disabled,
    /// Last connect attempt failed.
    Error,
}

/// Typed status snapshot of one configured MCP server for host UIs and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerStatus {
    pub name: String,
    pub source: McpServerSource,
    pub phase: McpServerPhase,
    pub protocol_version: Option<String>,
    pub tool_count: usize,
    pub resource_count: usize,
    pub prompt_count: usize,
    pub skill_count: usize,
    pub pooled: bool,
    pub required_scope: Option<String>,
    pub problem: Option<McpProblem>,
}

/// Summary of one normalized tool registered by an MCP server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolSummary {
    pub name: String,
    pub raw_name: String,
    pub description: String,
    pub exposure: Exposure,
}

/// Memory usage (PSS) of one supervised stdio MCP server process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerMemory {
    pub server: String,
    pub session_id: Option<String>,
    pub pss_bytes: Option<u64>,
}

/// Live events emitted by [`McpManager`] for host UIs and logging.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum McpEvent {
    ServerStatusChanged(McpServerStatus),
    ToolsUpdated {
        server: String,
        tool_count: usize,
    },
    AuthRequired {
        server: String,
        required_scope: Option<String>,
    },
    Diagnostic(McpDiagnostic),
}

/// Host-owned MCP client manager that attaches external MCP servers to `axo` sessions via
/// `Session::set_layer("mcp", ...)`.
#[derive(Clone)]
pub struct McpManager {
    pub(crate) inner: Arc<ManagerInner>,
}

impl McpManager {
    pub fn new(options: McpManagerOptions) -> Result<Self, Error> {
        Ok(Self {
            inner: ManagerInner::new(options)?,
        })
    }

    /// Replaces the server configuration for `source` (e.g. `User`, `Host("app")`,
    /// `Extension("linear")`), tears down changed/removed/disabled connections, and live-updates
    /// all attached sessions.
    pub async fn set_servers(
        &self,
        source: McpServerSource,
        config: McpConfig,
    ) -> Vec<McpDiagnostic> {
        self.inner.set_servers(source, config).await
    }

    /// Removes a previously registered server source, tears down obsolete or unshadowed
    /// connections, and updates all attached sessions.
    pub async fn remove_source(&self, source: &McpServerSource) {
        self.inner.remove_source(source).await;
    }

    /// Attaches this manager to `session` (call on `create_session`, `open_session`, and `fork`).
    pub async fn attach(&self, session: &Arc<Session>) -> Result<Vec<Diagnostic>, Error> {
        self.attach_with(session, SessionMcpOverrides::default())
            .await
    }

    /// Attaches this manager to `session` with optional session-specific overrides.
    pub async fn attach_with(
        &self,
        session: &Arc<Session>,
        overrides: SessionMcpOverrides,
    ) -> Result<Vec<Diagnostic>, Error> {
        self.inner.attach_session(session, overrides).await
    }

    /// Detaches a session by id, removing its `"mcp"` layer and closing its per-session servers.
    pub async fn detach(&self, session_id: &str) {
        self.inner.detach_session(session_id, true).await;
    }

    /// Connects (or ensures connected) `server` in `session_id` (or globally when `None`) and
    /// ensures its catalog is loaded.
    pub async fn connect(
        &self,
        session_id: Option<&str>,
        server: &str,
    ) -> Result<McpServerStatus, Error> {
        self.inner.connect_server(session_id, server).await
    }

    /// Disconnects live connection(s) for `server` in `session_id` (or matching the global
    /// configuration when `None`).
    pub async fn disconnect(&self, session_id: Option<&str>, server: &str) -> Result<(), Error> {
        self.inner.disconnect_server(session_id, server).await
    }

    /// Disconnects and reconnects `server` in `session_id` (or globally when `None`),
    /// refreshing its catalog.
    pub async fn reconnect(
        &self,
        session_id: Option<&str>,
        server: &str,
    ) -> Result<McpServerStatus, Error> {
        let _ = self.inner.disconnect_server(session_id, server).await;
        self.inner.refresh_server(session_id, server).await
    }

    /// Reconnects every enabled server in `session_id` (or globally when `None`) concurrently.
    pub async fn reconnect_all(
        &self,
        session_id: Option<&str>,
    ) -> Vec<(String, Result<McpServerStatus, Error>)> {
        let names = self.inner.active_server_names(session_id);
        futures::future::join_all(names.into_iter().map(|name| async move {
            let res = self.reconnect(session_id, &name).await;
            (name, res)
        }))
        .await
    }

    /// Re-fetches tools/resources/prompts/skills for `server` in `session_id` (or globally when
    /// `None`) and updates disk cache + affected sessions.
    pub async fn refresh(
        &self,
        session_id: Option<&str>,
        server: &str,
    ) -> Result<McpServerStatus, Error> {
        self.inner.refresh_server(session_id, server).await
    }

    /// Runs interactive OAuth 2.1 sign-in (or 403 `insufficient_scope` upgrade) for a remote
    /// HTTP MCP server using browser loopback callback + SSH paste-URL fallback.
    pub async fn login(
        &self,
        session_id: Option<&str>,
        server: &str,
        interaction: Arc<dyn LoginInteraction>,
    ) -> Result<McpServerStatus, Error> {
        self.inner
            .login_server(session_id, server, interaction)
            .await
    }

    /// Signs out of a remote HTTP MCP server, clearing stored OAuth tokens, disk catalog cache,
    /// and live connections.
    pub async fn logout(&self, session_id: Option<&str>, server: &str) -> Result<(), Error> {
        self.inner.logout_server(session_id, server).await
    }

    /// Stops all live MCP connections and background tasks cleanly.
    pub async fn shutdown(&self) {
        self.inner.shutdown().await;
    }

    /// Snapshot of all manager-global servers' statuses (no project or session overrides).
    pub fn global_servers(&self) -> Vec<McpServerStatus> {
        self.inner.global_servers()
    }

    /// Snapshot of one attached session's effective servers (global + `.mcp.json` + overrides).
    pub fn session_servers(&self, session_id: &str) -> Vec<McpServerStatus> {
        self.inner.session_servers(session_id)
    }

    /// Snapshot of one server's status in `session_id` (or globally when `None`).
    pub fn server_status(&self, session_id: Option<&str>, server: &str) -> Option<McpServerStatus> {
        self.inner.server_status(session_id, server)
    }

    /// Normalized tool summaries currently registered for `server` in `session_id` (or globally
    /// when `None`).
    pub fn server_tools(&self, session_id: Option<&str>, server: &str) -> Vec<McpToolSummary> {
        self.inner.server_tools(session_id, server)
    }

    /// Bounded stderr tail captured from a local stdio server in `session_id` (or globally when
    /// `None`).
    pub fn server_stderr(&self, session_id: Option<&str>, server: &str) -> Vec<String> {
        self.inner.server_stderr(session_id, server)
    }

    /// Manager-wide diagnostics.
    pub fn diagnostics(&self) -> Vec<McpDiagnostic> {
        self.inner.diagnostics()
    }

    /// Per-session diagnostics (e.g. untrusted `.mcp.json` or shadowing warnings).
    pub fn session_diagnostics(&self, session_id: &str) -> Vec<String> {
        self.inner.session_diagnostics(session_id)
    }

    /// PSS memory usage of live supervised stdio MCP server processes.
    pub fn process_memory(&self) -> Vec<McpServerMemory> {
        self.inner.process_memory()
    }

    /// Subscribes to live [`McpEvent`] updates.
    pub fn subscribe(&self) -> broadcast::Receiver<McpEvent> {
        self.inner.events.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn mcp_event_serializes_camel_case_fields() {
        let ev_tools = serde_json::to_value(McpEvent::ToolsUpdated {
            server: "s".into(),
            tool_count: 3,
        })
        .unwrap();
        assert_eq!(ev_tools["value"]["toolCount"], json!(3));
        let ev_auth = serde_json::to_value(McpEvent::AuthRequired {
            server: "s".into(),
            required_scope: Some("read".into()),
        })
        .unwrap();
        assert_eq!(ev_auth["value"]["requiredScope"], json!("read"));
    }
}
