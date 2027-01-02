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

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axo::context::Diagnostic;
use axo::exec::host::ProcessSupervisor;
use axo::{EnvMap, ExecEnv, Exposure, ProjectAccess, Session};
use axo_ai::{CredentialStore, LoginInteraction};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::Error;
use config::{McpConfig, McpDiagnostic, McpProblem, McpProtocolMode, McpServerConfig, McpServerSource};

use pool::{ManagerInner, TargetRef};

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

/// Optional per-session MCP server overrides supplied to [`McpManager::attach_with`],
/// [`McpScope::attach_with`], or [`McpManager::set_session_overrides`].
#[derive(Debug, Clone, Default)]
pub struct SessionMcpOverrides {
    pub servers: McpConfig,
    /// Server names explicitly disabled for this session (overrides lower-precedence servers).
    pub disabled_servers: Vec<String>,
    /// Server names explicitly enabled for this session (overrides lower-precedence
    /// `enabled: false` or `disabled_servers` while preserving their original config and source;
    /// never bypasses `ProjectAccess::Read` untrusted project servers).
    pub enabled_servers: Vec<String>,
}

/// Construction options for an isolated workspace/project [`McpScope`] created by
/// [`McpManager::scope`].
pub struct McpScopeOptions {
    /// Stable, non-empty key identifying this scope (unique among live scopes on the same
    /// [`McpManager`]).
    pub key: String,
    /// Project directory used for `.mcp.json` / `mcp.json` discovery and local stdio working
    /// directory.
    pub cwd: PathBuf,
    /// Project trust level governing `.mcp.json` admission (`Read` / `Trust` / `Ignore`).
    pub access: ProjectAccess,
    /// Whether `.mcp.json` / `mcp.json` discovery is enabled (mirrors `ProjectFiles::mcp`).
    pub allow_project_mcp: bool,
    /// Optional execution environment used to resolve project devshell variables when connecting
    /// stdio servers directly on this scope without an open session.
    pub exec: Option<Arc<dyn ExecEnv>>,
}

impl McpScopeOptions {
    /// Creates scope options with safe defaults (`ProjectAccess::Read`, `allow_project_mcp: true`,
    /// `exec: None`).
    pub fn new(key: impl Into<String>, cwd: impl Into<PathBuf>) -> Self {
        Self {
            key: key.into(),
            cwd: cwd.into(),
            access: ProjectAccess::Read,
            allow_project_mcp: true,
            exec: None,
        }
    }
}

/// Target scope for an [`McpEvent`] or [`McpServerMemory`] entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "camelCase")]
pub enum McpTarget {
    Global,
    Scope(String),
    Session(String),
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

/// Theme hint advertised on an MCP server icon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpIconTheme {
    Light,
    Dark,
}

/// Sanitized icon advertised by an MCP server in `InitializeResult.serverInfo.icons`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerIcon {
    pub src: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sizes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub theme: Option<McpIconTheme>,
}

/// Sanitized identity metadata advertised by an MCP server during `initialize`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub website_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub icons: Vec<McpServerIcon>,
}

const MAX_ICON_COUNT: usize = 8;
const MAX_ICON_SRC_BYTES: usize = 128 * 1024;
const MAX_ICON_SIZES: usize = 8;

fn trim_capped(input: &str, max_chars: usize) -> Option<String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return None;
    }
    let out: String = trimmed.chars().take(max_chars).collect();
    Some(out)
}

fn sanitize_website_url(input: &str) -> Option<String> {
    let trimmed = input.trim();
    if trimmed.is_empty() || trimmed.len() > 1024 {
        return None;
    }
    let parsed = url::Url::parse(trimmed).ok()?;
    matches!(parsed.scheme(), "https" | "http").then(|| parsed.to_string())
}

fn is_safe_icon_src(src: &str) -> bool {
    if src.is_empty() || src.len() > MAX_ICON_SRC_BYTES {
        return false;
    }
    if let Ok(parsed) = url::Url::parse(src) {
        if parsed.scheme() == "https" {
            return true;
        }
    }
    // Allow inline `data:image/...` URIs for standard image formats only.
    let Some(rest) = src
        .strip_prefix("data:")
        .or_else(|| src.strip_prefix("DATA:"))
    else {
        return false;
    };
    let Some((meta, _payload)) = rest.split_once(',') else {
        return false;
    };
    let mime = meta
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    matches!(
        mime.as_str(),
        "image/png"
            | "image/jpeg"
            | "image/jpg"
            | "image/webp"
            | "image/gif"
            | "image/avif"
            | "image/x-icon"
            | "image/vnd.microsoft.icon"
            | "image/svg+xml"
    )
}

impl McpServerInfo {
    pub(crate) fn from_implementation(info: &rmcp::model::Implementation) -> Self {
        let icons = info
            .icons
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter_map(|icon| {
                let src = icon.src.trim();
                if !is_safe_icon_src(src) {
                    return None;
                }
                let mime_type = icon
                    .mime_type
                    .as_deref()
                    .and_then(|m| trim_capped(m, 64));
                let sizes = icon
                    .sizes
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .filter_map(|s| trim_capped(s, 32))
                    .take(MAX_ICON_SIZES)
                    .collect();
                let theme = icon.theme.as_ref().and_then(|t| match t {
                    rmcp::model::IconTheme::Light => Some(McpIconTheme::Light),
                    rmcp::model::IconTheme::Dark => Some(McpIconTheme::Dark),
                    _ => None,
                });
                Some(McpServerIcon {
                    src: src.to_owned(),
                    mime_type,
                    sizes,
                    theme,
                })
            })
            .take(MAX_ICON_COUNT)
            .collect();

        Self {
            name: trim_capped(&info.name, 256).unwrap_or_default(),
            title: info.title.as_deref().and_then(|t| trim_capped(t, 256)),
            version: trim_capped(&info.version, 128),
            description: info
                .description
                .as_deref()
                .and_then(|d| trim_capped(d, 2048)),
            website_url: info
                .website_url
                .as_deref()
                .and_then(sanitize_website_url),
            icons,
        }
    }
}

/// Capabilities advertised by an MCP server during a one-shot [`McpManager::probe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpProbeCapabilities {
    pub tools: bool,
    pub resources: bool,
    pub prompts: bool,
    pub skills: bool,
}

/// Result of a one-shot [`McpManager::probe`] handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum McpProbeResult {
    Ready {
        protocol_version: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        server_info: Option<McpServerInfo>,
        capabilities: McpProbeCapabilities,
    },
    NeedsAuth {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        required_scope: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
}

/// Typed status snapshot of one configured MCP server for host UIs and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerStatus {
    pub name: String,
    pub source: McpServerSource,
    pub phase: McpServerPhase,
    pub protocol_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_info: Option<McpServerInfo>,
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
    pub target: McpTarget,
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
    ServerStatusChanged {
        target: McpTarget,
        status: McpServerStatus,
    },
    ServerRemoved {
        target: McpTarget,
        server: String,
    },
    ToolsUpdated {
        target: McpTarget,
        server: String,
        tool_count: usize,
    },
    AuthRequired {
        target: McpTarget,
        server: String,
        required_scope: Option<String>,
    },
    Diagnostic {
        target: McpTarget,
        diagnostic: McpDiagnostic,
    },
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

    /// Creates an isolated workspace/project [`McpScope`] backed by this manager, discovering
    /// `.mcp.json` / `mcp.json` off-lock and loading disk catalog caches without starting any
    /// server processes.
    pub async fn scope(&self, options: McpScopeOptions) -> Result<McpScope, Error> {
        let key = options.key.clone();
        let cwd = options.cwd.clone();
        let id = self.inner.create_scope(options).await?;
        Ok(McpScope {
            handle: Arc::new(ScopeHandle {
                inner: Arc::clone(&self.inner),
                id,
                key,
                cwd,
                closed: AtomicBool::new(false),
            }),
        })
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
        self.inner.attach_session(session, None, overrides).await
    }

    /// Updates per-session MCP overrides on an already-attached session without re-discovering
    /// `.mcp.json`, rebuilding its static prompt section, or restarting its watcher.
    pub async fn set_session_overrides(
        &self,
        session_id: &str,
        overrides: SessionMcpOverrides,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        self.inner
            .set_session_overrides(session_id, overrides)
            .await
    }

    /// Re-discovers `.mcp.json` / `mcp.json` on disk for an attached session (or for its owning
    /// [`McpScope`] when attached through a scope) and reconciles live without rebuilding static
    /// prompt sections.
    pub async fn reload_session_project(
        &self,
        session_id: &str,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        self.inner.reload_session_project(session_id).await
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
        self.inner
            .connect_server(TargetRef::from_session_opt(session_id), server)
            .await
    }

    /// Disconnects live connection(s) for `server` in `session_id` (or matching the global
    /// configuration when `None`).
    pub async fn disconnect(&self, session_id: Option<&str>, server: &str) -> Result<(), Error> {
        self.inner
            .disconnect_server(TargetRef::from_session_opt(session_id), server)
            .await
    }

    /// Disconnects and reconnects `server` in `session_id` (or globally when `None`),
    /// refreshing its catalog.
    pub async fn reconnect(
        &self,
        session_id: Option<&str>,
        server: &str,
    ) -> Result<McpServerStatus, Error> {
        self.inner
            .reconnect_server(TargetRef::from_session_opt(session_id), server)
            .await
    }

    /// Reconnects every enabled server in `session_id` (or globally when `None`) concurrently.
    pub async fn reconnect_all(
        &self,
        session_id: Option<&str>,
    ) -> Vec<(String, Result<McpServerStatus, Error>)> {
        self.inner
            .reconnect_all(TargetRef::from_session_opt(session_id))
            .await
    }

    /// Re-fetches tools/resources/prompts/skills for `server` in `session_id` (or globally when
    /// `None`) and updates disk cache + affected sessions.
    pub async fn refresh(
        &self,
        session_id: Option<&str>,
        server: &str,
    ) -> Result<McpServerStatus, Error> {
        self.inner
            .refresh_server(TargetRef::from_session_opt(session_id), server)
            .await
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
            .login_server(TargetRef::from_session_opt(session_id), server, interaction)
            .await
    }

    /// Signs out of a remote HTTP MCP server, clearing stored OAuth tokens, disk catalog cache,
    /// and live connections.
    pub async fn logout(&self, session_id: Option<&str>, server: &str) -> Result<(), Error> {
        self.inner
            .logout_server(TargetRef::from_session_opt(session_id), server)
            .await
    }

    /// Performs a one-shot MCP handshake against `config` (respecting SSRF policy, timeouts, and
    /// cached OAuth credentials) to discover server identity (`server_info`, icons, protocol
    /// version, advertised capabilities) or whether OAuth sign-in is required, then closes the
    /// temporary connection cleanly.
    pub async fn probe(
        &self,
        config: &McpServerConfig,
        cwd: Option<&Path>,
    ) -> Result<McpProbeResult, Error> {
        self.inner.probe_server(config, cwd).await
    }

    /// Stops all live MCP connections and background tasks cleanly.
    pub async fn shutdown(&self) {
        self.inner.shutdown().await;
    }

    /// Returns whether non-loopback private/RFC1918 HTTP MCP targets are currently permitted.
    pub fn allow_private_http(&self) -> bool {
        self.inner.allow_private_http()
    }

    /// Updates whether non-loopback private/RFC1918 HTTP MCP targets are permitted live.
    ///
    /// Resets cached OAuth managers and, when tightening from `true` to `false`, rebuilds the HTTP
    /// client pool and closes live HTTP MCP connections so no private-network sockets stay open.
    pub async fn set_allow_private_http(&self, allow: bool) -> Result<(), Error> {
        self.inner.set_allow_private_http(allow).await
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
        self.inner
            .server_status(TargetRef::from_session_opt(session_id), server)
    }

    /// Normalized tool summaries currently registered for `server` in `session_id` (or globally
    /// when `None`).
    pub fn server_tools(&self, session_id: Option<&str>, server: &str) -> Vec<McpToolSummary> {
        self.inner
            .server_tools(TargetRef::from_session_opt(session_id), server)
    }

    /// Bounded stderr tail captured from a local stdio server in `session_id` (or globally when
    /// `None`).
    pub fn server_stderr(&self, session_id: Option<&str>, server: &str) -> Vec<String> {
        self.inner
            .server_stderr(TargetRef::from_session_opt(session_id), server)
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

struct ScopeHandle {
    inner: Arc<ManagerInner>,
    id: u64,
    key: String,
    cwd: PathBuf,
    closed: AtomicBool,
}

impl Drop for ScopeHandle {
    fn drop(&mut self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let inner = Arc::clone(&self.inner);
        let key = self.key.clone();
        let id = self.id;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                inner.close_scope(&key, id).await;
            });
        } else {
            inner.close_scope_sync(&key, id);
        }
    }
}

/// An isolated workspace/project MCP scope backed by an [`McpManager`] (mirroring
/// `axo_extensions::ExtensionScope`).
///
/// Holds scoped server sources (such as project-extension `mcpServers`), owns `.mcp.json` /
/// `mcp.json` discovery and live reloads for its folder, supports inspecting, test-connecting,
/// and OAuth sign-in/out before any session exists, and attaches sessions into the scope.
///
/// Cloning shares the same scope; dropping the last clone shuts down scope-exclusive connections
/// asynchronously. Call [`Self::shutdown`] to await teardown deterministically.
#[derive(Clone)]
pub struct McpScope {
    handle: Arc<ScopeHandle>,
}

impl McpScope {
    fn target(&self) -> TargetRef<'_> {
        TargetRef::Scope {
            key: &self.handle.key,
            id: Some(self.handle.id),
        }
    }

    fn ensure_open(&self) -> Result<(), Error> {
        if self.handle.closed.load(Ordering::Acquire) {
            return Err(Error::ScopeNotFound(self.handle.key.clone()));
        }
        Ok(())
    }

    /// The unique key supplied in [`McpScopeOptions::key`].
    pub fn key(&self) -> &str {
        &self.handle.key
    }

    /// The project working directory supplied in [`McpScopeOptions::cwd`].
    pub fn cwd(&self) -> &Path {
        &self.handle.cwd
    }

    /// Replaces the server configuration for `source` in this scope only (e.g. a project
    /// extension's `McpServerSource::Extension(id)` or scoped `McpServerSource::Host(name)`),
    /// keeping strict precedence below `User` and `.mcp.json` and updating this scope and every
    /// session attached to it live.
    ///
    /// Only `McpServerSource::Host(_)` and `McpServerSource::Extension(_)` are accepted; passing
    /// `User`, `Project(_)`, or `Session(_)` returns [`Error::Config`].
    pub async fn set_servers(
        &self,
        source: McpServerSource,
        config: McpConfig,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .set_scope_servers(&self.handle.key, self.handle.id, source, config)
            .await
    }

    /// Removes a previously registered scoped server source and reconciles this scope and its
    /// attached sessions.
    pub async fn remove_source(&self, source: &McpServerSource) -> Result<(), Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .remove_scope_source(&self.handle.key, self.handle.id, source)
            .await
    }

    /// Re-discovers `.mcp.json` / `mcp.json` from disk for this scope and reconciles this scope
    /// and every open session attached to it without rebuilding static prompt sections.
    pub async fn reload_project(&self) -> Result<Vec<McpDiagnostic>, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .reload_scope_project(&self.handle.key, Some(self.handle.id), None, None)
            .await
    }

    /// Updates this scope's [`ProjectAccess`] trust level (e.g. promoting `Read` to `Trust`),
    /// re-discovers `.mcp.json`, and reconciles this scope and its open sessions live.
    pub async fn set_project_access(
        &self,
        access: ProjectAccess,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .reload_scope_project(&self.handle.key, Some(self.handle.id), Some(access), None)
            .await
    }

    /// Updates whether `.mcp.json` / `mcp.json` discovery is enabled for this scope,
    /// re-discovers, and reconciles this scope and its open sessions live.
    pub async fn set_allow_project_mcp(
        &self,
        allow_project_mcp: bool,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .reload_scope_project(
                &self.handle.key,
                Some(self.handle.id),
                None,
                Some(allow_project_mcp),
            )
            .await
    }

    /// Attaches `session` to this scope so it inherits this scope's `.mcp.json` and scoped
    /// sources (and receives live updates when either changes).
    pub async fn attach(&self, session: &Arc<Session>) -> Result<Vec<Diagnostic>, Error> {
        self.attach_with(session, SessionMcpOverrides::default())
            .await
    }

    /// Attaches `session` to this scope with optional session-specific overrides.
    pub async fn attach_with(
        &self,
        session: &Arc<Session>,
        overrides: SessionMcpOverrides,
    ) -> Result<Vec<Diagnostic>, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .attach_session(session, Some((&self.handle.key, self.handle.id)), overrides)
            .await
    }

    /// Connects (or ensures connected) `server` in this scope and ensures its catalog is loaded.
    pub async fn connect(&self, server: &str) -> Result<McpServerStatus, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .connect_server(self.target(), server)
            .await
    }

    /// Disconnects live connection(s) for `server` in this scope and its attached sessions.
    pub async fn disconnect(&self, server: &str) -> Result<(), Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .disconnect_server(self.target(), server)
            .await
    }

    /// Disconnects and reconnects `server` in this scope, refreshing its catalog.
    pub async fn reconnect(&self, server: &str) -> Result<McpServerStatus, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .reconnect_server(self.target(), server)
            .await
    }

    /// Reconnects every enabled server in this scope concurrently.
    pub async fn reconnect_all(&self) -> Vec<(String, Result<McpServerStatus, Error>)> {
        if self.handle.closed.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.handle.inner.reconnect_all(self.target()).await
    }

    /// Re-fetches tools/resources/prompts/skills for `server` in this scope and updates disk
    /// cache + affected sessions.
    pub async fn refresh(&self, server: &str) -> Result<McpServerStatus, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .refresh_server(self.target(), server)
            .await
    }

    /// Runs interactive OAuth 2.1 sign-in (or 403 `insufficient_scope` upgrade) for a remote
    /// HTTP MCP server in this scope without requiring an open session.
    pub async fn login(
        &self,
        server: &str,
        interaction: Arc<dyn LoginInteraction>,
    ) -> Result<McpServerStatus, Error> {
        self.ensure_open()?;
        self.handle
            .inner
            .login_server(self.target(), server, interaction)
            .await
    }

    /// Signs out of a remote HTTP MCP server in this scope, clearing stored OAuth tokens, disk
    /// catalog cache, and live connections.
    pub async fn logout(&self, server: &str) -> Result<(), Error> {
        self.ensure_open()?;
        self.handle.inner.logout_server(self.target(), server).await
    }

    /// Explicitly shuts down this scope, tearing down scope-exclusive connections, detaching its
    /// sessions back to manager-global config, and removing the scope from the manager. Idempotent.
    pub async fn shutdown(&self) {
        self.handle.closed.store(true, Ordering::Release);
        self.handle
            .inner
            .close_scope(&self.handle.key, self.handle.id)
            .await;
    }

    /// Snapshot of this scope's effective servers (global + scoped sources + `.mcp.json`).
    pub fn servers(&self) -> Vec<McpServerStatus> {
        if self.handle.closed.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.handle
            .inner
            .scope_servers(&self.handle.key, self.handle.id)
    }

    /// Snapshot of one server's status in this scope.
    pub fn server_status(&self, server: &str) -> Option<McpServerStatus> {
        if self.handle.closed.load(Ordering::Acquire) {
            return None;
        }
        self.handle.inner.server_status(self.target(), server)
    }

    /// Normalized tool summaries currently registered for `server` in this scope.
    pub fn server_tools(&self, server: &str) -> Vec<McpToolSummary> {
        if self.handle.closed.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.handle.inner.server_tools(self.target(), server)
    }

    /// Bounded stderr tail captured from a local stdio server in this scope.
    pub fn server_stderr(&self, server: &str) -> Vec<String> {
        if self.handle.closed.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.handle.inner.server_stderr(self.target(), server)
    }

    /// Diagnostics produced for this scope (`.mcp.json` parsing, shadowing, schema issues).
    pub fn diagnostics(&self) -> Vec<McpDiagnostic> {
        if self.handle.closed.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.handle
            .inner
            .scope_diagnostics(&self.handle.key, self.handle.id)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn mcp_event_serializes_camel_case_fields() {
        let ev_tools = serde_json::to_value(McpEvent::ToolsUpdated {
            target: McpTarget::Scope("proj".into()),
            server: "s".into(),
            tool_count: 3,
        })
        .unwrap();
        assert_eq!(ev_tools["value"]["toolCount"], json!(3));
        assert_eq!(ev_tools["value"]["target"]["kind"], json!("scope"));
        assert_eq!(ev_tools["value"]["target"]["id"], json!("proj"));
        let ev_removed = serde_json::to_value(McpEvent::ServerRemoved {
            target: McpTarget::Scope("proj".into()),
            server: "s".into(),
        })
        .unwrap();
        assert_eq!(ev_removed["type"], json!("serverRemoved"));
        assert_eq!(ev_removed["value"]["server"], json!("s"));
        assert_eq!(ev_removed["value"]["target"]["kind"], json!("scope"));
        let ev_auth = serde_json::to_value(McpEvent::AuthRequired {
            target: McpTarget::Global,
            server: "s".into(),
            required_scope: Some("read".into()),
        })
        .unwrap();
        assert_eq!(ev_auth["value"]["requiredScope"], json!("read"));
        assert_eq!(ev_auth["value"]["target"]["kind"], json!("global"));
    }

    #[test]
    fn server_info_sanitizes_icons_and_website_url() {
        let mut imp = rmcp::model::Implementation::new("  my-mcp  ", "1.2.3");
        imp.title = Some("  My MCP  ".into());
        imp.description = Some("  Helpful tools  ".into());
        imp.website_url = Some("javascript:alert(1)".into());
        let mut dark_icon = rmcp::model::Icon::new("https://example.com/logo.svg");
        dark_icon.mime_type = Some("image/svg+xml".into());
        dark_icon.sizes = Some(vec!["any".into()]);
        dark_icon.theme = Some(rmcp::model::IconTheme::Dark);
        imp.icons = Some(vec![
            dark_icon,
            rmcp::model::Icon::new("data:image/png;base64,AAAA"),
            rmcp::model::Icon::new("http://insecure.example.com/logo.png"),
            rmcp::model::Icon::new("javascript:alert(1)"),
            rmcp::model::Icon::new("data:text/html,<script>alert(1)</script>"),
        ]);

        let info = McpServerInfo::from_implementation(&imp);
        assert_eq!(info.name, "my-mcp");
        assert_eq!(info.title.as_deref(), Some("My MCP"));
        assert_eq!(info.version.as_deref(), Some("1.2.3"));
        assert_eq!(info.description.as_deref(), Some("Helpful tools"));
        assert_eq!(info.website_url, None);
        assert_eq!(info.icons.len(), 2);
        assert_eq!(info.icons[0].src, "https://example.com/logo.svg");
        assert_eq!(info.icons[0].theme, Some(McpIconTheme::Dark));
        assert_eq!(info.icons[1].src, "data:image/png;base64,AAAA");

        imp.website_url = Some("https://example.com/docs".into());
        let info2 = McpServerInfo::from_implementation(&imp);
        assert_eq!(
            info2.website_url.as_deref(),
            Some("https://example.com/docs")
        );
    }
}
