//! MCP server configuration, `.mcp.json` project discovery, and safe `${VAR}` expansion.

#[cfg(feature = "client")]
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

#[cfg(feature = "client")]
use axo::EnvMap;
use axo::context::project_root;
use axo::{Exposure, ProjectAccess};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[cfg(feature = "client")]
use sha2::{Digest, Sha256};

/// Default per-tool call timeout in milliseconds (120 seconds).
const DEFAULT_TOOL_TIMEOUT_MS: u64 = 120_000;
/// Default idle shutdown timeout in seconds for local stdio servers (5 minutes).
const DEFAULT_IDLE_STOP_SECS: u64 = 300;
/// Startup connect timeout in seconds.
#[cfg(feature = "client")]
pub(crate) const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 15;

fn default_true() -> bool {
    true
}

fn default_hidden() -> Exposure {
    Exposure::Hidden
}

/// Top-level MCP configuration matching `.mcp.json` / `mcp.json` (`{ "mcpServers": ... }`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct McpConfig {
    pub mcp_servers: IndexMap<String, McpServerConfig>,
    pub disabled_servers: Vec<String>,
}

/// Protocol negotiation mode for a server.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpProtocolMode {
    /// Transport-specific default: `Auto` for HTTP, `Legacy` (`initialize`) for stdio.
    #[default]
    Default,
    /// Probe MCP `2026-07-28` (`server/discover`), falling back to legacy `initialize`.
    Auto,
    /// Use legacy `initialize` (`2025-11-25`) first without probing `server/discover`.
    Legacy,
    /// Require MCP `2026-07-28` (`server/discover`) without legacy fallback.
    #[serde(rename = "2026-07-28")]
    V20260728,
}

/// Optional OAuth 2.1 configuration for a remote Streamable HTTP server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct McpOAuthConfig {
    /// Pre-registered OAuth client ID (skips CIMD / DCR when set).
    pub client_id: Option<String>,
    /// Pre-registered OAuth client secret (supports `${VAR}` expansion; scrubbed for sensitive vars).
    pub client_secret: Option<String>,
    /// Explicit OAuth scopes to request; when non-empty, overrides server-advertised default scope selection.
    pub scopes: Vec<String>,
    /// Per-server Client ID Metadata Document URL (overrides `McpManagerOptions::oauth_client_metadata_url`).
    pub client_metadata_url: Option<String>,
}

/// Configuration for one MCP server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerConfig {
    #[serde(flatten)]
    pub transport: McpTransportConfig,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_hidden")]
    pub exposure: Exposure,
    #[serde(default)]
    pub protocol: McpProtocolMode,
    /// Whether this server's connection may be pooled across sessions.
    /// Defaults to `true` for stateless `2026-07-28` HTTP servers and `false` for local stdio.
    #[serde(default)]
    pub shared: Option<bool>,
    /// Per-tool call timeout in milliseconds (`0` disables timeout; `None` uses 120,000 ms).
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Idle shutdown timeout in seconds for local stdio (`0` disables; `None` uses 300 s).
    #[serde(default)]
    pub idle_stop_secs: Option<u64>,
    /// Optional tool allowlist (raw MCP tool names).
    #[serde(default)]
    pub enabled_tools: Option<Vec<String>>,
    /// Raw MCP tool names excluded from registration.
    #[serde(default)]
    pub disabled_tools: Vec<String>,
    /// Allow concurrent tool calls against this server (`false` uses a Sequential barrier).
    #[serde(default)]
    pub parallel_tool_calls: bool,
    /// Include server `instructions` in the static session guidance (capped & escaped).
    #[serde(default = "default_true")]
    pub include_instructions: bool,
}

impl<'de> Deserialize<'de> for McpServerConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        RawMcpServerEntry::deserialize(deserializer)?
            .into_config(None, false)
            .map_err(serde::de::Error::custom)
    }
}

impl McpServerConfig {
    fn with_transport(transport: McpTransportConfig) -> Self {
        Self {
            transport,
            enabled: true,
            exposure: Exposure::Hidden,
            protocol: McpProtocolMode::Default,
            shared: None,
            timeout_ms: None,
            idle_stop_secs: None,
            enabled_tools: None,
            disabled_tools: Vec::new(),
            parallel_tool_calls: false,
            include_instructions: true,
        }
    }

    /// Creates a minimal local stdio server configuration with axo's defaults (`Exposure::Hidden`).
    pub fn stdio(command: impl Into<String>, args: Vec<String>) -> Self {
        Self::with_transport(McpTransportConfig::Stdio {
            command: command.into(),
            args,
            env: IndexMap::new(),
            cwd: None,
        })
    }

    /// Creates a minimal remote Streamable HTTP server configuration with axo's defaults (`Exposure::Hidden`).
    pub fn http(url: impl Into<String>) -> Self {
        Self::with_transport(McpTransportConfig::Http {
            url: url.into(),
            headers: IndexMap::new(),
            oauth: None,
        })
    }

    /// Interpolates literal placeholder tokens (such as `${EXTENSION_ROOT}` and `${EXTENSION_DATA}`)
    /// into local stdio fields (`command`, `args`, `cwd`, `env`). Remote HTTP fields are left untouched.
    pub fn interpolate_stdio_vars(&mut self, vars: &[(&str, &str)]) {
        let replace_all = |mut s: String| -> String {
            for (needle, replacement) in vars {
                s = s.replace(needle, replacement);
            }
            s
        };
        if let McpTransportConfig::Stdio {
            command,
            args,
            env,
            cwd,
        } = &mut self.transport
        {
            *command = replace_all(std::mem::take(command));
            for arg in args.iter_mut() {
                *arg = replace_all(std::mem::take(arg));
            }
            for val in env.values_mut() {
                *val = replace_all(std::mem::take(val));
            }
            if let Some(dir) = cwd.as_mut() {
                let s = dir.to_string_lossy().into_owned();
                *dir = PathBuf::from(replace_all(s));
            }
        }
    }

    pub fn effective_protocol(&self) -> McpProtocolMode {
        match (self.protocol, &self.transport) {
            (McpProtocolMode::Default, McpTransportConfig::Http { .. }) => McpProtocolMode::Auto,
            (McpProtocolMode::Default, McpTransportConfig::Stdio { .. }) => McpProtocolMode::Legacy,
            (explicit, _) => explicit,
        }
    }

    pub fn effective_timeout_ms(&self) -> Option<u64> {
        match self.timeout_ms {
            Some(0) => None,
            Some(ms) => Some(ms),
            None => Some(DEFAULT_TOOL_TIMEOUT_MS),
        }
    }

    pub fn effective_idle_stop_secs(&self) -> Option<u64> {
        match (&self.transport, self.idle_stop_secs) {
            (McpTransportConfig::Http { .. }, _) => None,
            (McpTransportConfig::Stdio { .. }, Some(0)) => None,
            (McpTransportConfig::Stdio { .. }, Some(secs)) => Some(secs),
            (McpTransportConfig::Stdio { .. }, None) => Some(DEFAULT_IDLE_STOP_SECS),
        }
    }

    /// Whether raw MCP tool `raw_name` passes `enabled_tools` and `disabled_tools`.
    pub fn permits_raw_tool(&self, raw_name: &str) -> bool {
        if let Some(allow) = &self.enabled_tools
            && !allow.iter().any(|name| name == raw_name)
        {
            return false;
        }
        !self.disabled_tools.iter().any(|name| name == raw_name)
    }

    /// Stable, secret-free canonical hash used for disk catalog cache keys.
    /// Does NOT include header values, env values, or OAuth secrets.
    #[cfg(feature = "client")]
    pub(crate) fn cache_identity_hash(&self, server_name: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(server_name.as_bytes());
        hasher.update(b"\0");
        match &self.transport {
            McpTransportConfig::Stdio {
                command,
                args,
                env,
                cwd,
            } => {
                hasher.update(b"stdio\0");
                hasher.update(command.as_bytes());
                for arg in args {
                    hasher.update(b"\0");
                    hasher.update(arg.as_bytes());
                }
                if let Some(cwd) = cwd {
                    hasher.update(b"\0cwd=");
                    hasher.update(cwd.to_string_lossy().as_bytes());
                }
                // Hash env keys only (never secret values) so shape changes bust cache safely.
                for key in env.keys() {
                    hasher.update(b"\0envk=");
                    hasher.update(key.as_bytes());
                }
            }
            McpTransportConfig::Http {
                url,
                headers,
                oauth,
            } => {
                hasher.update(b"http\0");
                hasher.update(canonical_url_key(url).as_bytes());
                for key in headers.keys() {
                    hasher.update(b"\0hdrk=");
                    hasher.update(key.to_ascii_lowercase().as_bytes());
                }
                if let Some(oauth) = oauth
                    && let Some(cid) = &oauth.client_id
                {
                    hasher.update(b"\0cid=");
                    hasher.update(cid.as_bytes());
                }
            }
        }
        hex_prefix(&hasher.finalize(), 16)
    }
}

/// Transport-specific MCP server configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum McpTransportConfig {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: IndexMap<String, String>,
        #[serde(default)]
        cwd: Option<PathBuf>,
    },
    Http {
        url: String,
        #[serde(default)]
        headers: IndexMap<String, String>,
        #[serde(default)]
        oauth: Option<McpOAuthConfig>,
    },
}

/// Where an MCP server definition originated, ordered by precedence:
/// `Session` > `User` > `Project` > `Host` > `Extension` (lower [`Self::rank`] wins).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "label", rename_all = "camelCase")]
pub enum McpServerSource {
    User,
    Project(PathBuf),
    Host(String),
    Extension(String),
    Session(String),
}

impl McpServerSource {
    /// Precedence rank (lower number wins on name collision).
    pub fn rank(&self) -> u8 {
        match self {
            Self::Session(_) => 0,
            Self::User => 1,
            Self::Project(_) => 2,
            Self::Host(_) => 3,
            Self::Extension(_) => 4,
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::User => "user".into(),
            Self::Project(path) => format!("project:{}", path.display()),
            Self::Host(name) => format!("host:{name}"),
            Self::Extension(id) => format!("extension:{id}"),
            Self::Session(id) => format!("session:{id}"),
        }
    }
}

/// Classification of an MCP server or config problem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpProblemKind {
    InvalidConfig,
    Shadowed,
    UntrustedProject,
    InvalidSchema,
    Transport,
    AuthRequired,
}

/// A structured problem attached to a server's status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpProblem {
    pub kind: McpProblemKind,
    pub message: String,
}

/// A diagnostic emitted during config parsing, merging, or tool registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpDiagnostic {
    pub server: Option<String>,
    pub source: Option<McpServerSource>,
    pub kind: McpProblemKind,
    pub message: String,
}

/// Result of inspecting a session's project directory for `.mcp.json` / `mcp.json`.
#[derive(Debug, Clone, Default)]
pub struct ProjectMcpDiscovery {
    /// Path of the discovered project config file, if any.
    pub path: Option<PathBuf>,
    /// Admitted server definitions (only populated when `ProjectAccess::Trust`).
    pub config: McpConfig,
    /// Server names found while `ProjectAccess::Read` (blocked from starting).
    pub untrusted_servers: Vec<String>,
    /// Diagnostics encountered while reading or validating the file.
    pub diagnostics: Vec<McpDiagnostic>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct RawMcpConfig {
    mcp_servers: IndexMap<String, Value>,
    disabled_servers: Vec<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct UntrustedMcpConfig {
    mcp_servers: IndexMap<String, serde::de::IgnoredAny>,
}

#[derive(Clone, Copy)]
enum DeclaredTransport {
    Stdio,
    Http,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawMcpServerEntry {
    #[serde(rename = "type", default)]
    kind: Option<Value>,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default = "default_hidden")]
    exposure: Exposure,
    #[serde(default)]
    protocol: McpProtocolMode,
    #[serde(default)]
    shared: Option<bool>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    idle_stop_secs: Option<u64>,
    #[serde(default)]
    enabled_tools: Option<Vec<String>>,
    #[serde(default)]
    disabled_tools: Vec<String>,
    #[serde(default)]
    parallel_tool_calls: bool,
    #[serde(default = "default_true")]
    include_instructions: bool,
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    args: Option<Vec<String>>,
    #[serde(default)]
    env: Option<IndexMap<String, String>>,
    #[serde(default)]
    cwd: Option<PathBuf>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    headers: Option<IndexMap<String, String>>,
    #[serde(default)]
    oauth: Option<McpOAuthConfig>,
    #[serde(flatten)]
    unknown: IndexMap<String, Value>,
}

impl RawMcpServerEntry {
    fn into_config(self, name: Option<&str>, strict: bool) -> Result<McpServerConfig, String> {
        let Self {
            kind,
            enabled,
            exposure,
            protocol,
            shared,
            timeout_ms,
            idle_stop_secs,
            enabled_tools,
            disabled_tools,
            parallel_tool_calls,
            include_instructions,
            command,
            args,
            env,
            cwd,
            url,
            headers,
            oauth,
            unknown,
        } = self;

        let prefix = match name {
            Some(n) => {
                validate_server_name(n)?;
                format!("MCP server '{n}'")
            }
            None => "MCP server".to_owned(),
        };

        let declared = match kind {
            None => None,
            Some(Value::String(s)) if s.eq_ignore_ascii_case("sse") => {
                return Err(format!(
                    "{prefix} uses legacy HTTP+SSE transport (\"type\": \"sse\"), which is unsupported; migrate to Streamable HTTP."
                ));
            }
            Some(Value::String(s)) if s.eq_ignore_ascii_case("stdio") => {
                Some(DeclaredTransport::Stdio)
            }
            Some(Value::String(s))
                if s.eq_ignore_ascii_case("http")
                    || s.eq_ignore_ascii_case("streamableHttp")
                    || s.eq_ignore_ascii_case("streamable-http") =>
            {
                Some(DeclaredTransport::Http)
            }
            Some(Value::String(s)) => {
                return Err(format!("{prefix}: unsupported transport type {s:?}"));
            }
            Some(other) => {
                return Err(format!(
                    "{prefix}: field \"type\" must be a string, got {other}"
                ));
            }
        };

        if strict && let Some(key) = unknown.keys().next() {
            return Err(format!("{prefix}: unknown field {key:?}"));
        }

        let transport = match (declared, command, url) {
            (_, Some(_), Some(_)) => {
                return Err(format!(
                    "{prefix}: cannot specify both \"command\" and \"url\""
                ));
            }
            (Some(DeclaredTransport::Stdio), None, Some(_)) => {
                return Err(format!(
                    "{prefix}: \"type\": \"stdio\" cannot be used with \"url\""
                ));
            }
            (Some(DeclaredTransport::Http), Some(_), None) => {
                return Err(format!(
                    "{prefix}: \"type\": \"http\" cannot be used with \"command\""
                ));
            }
            (Some(DeclaredTransport::Stdio), None, None) => {
                return Err(format!(
                    "{prefix}: \"type\": \"stdio\" requires \"command\""
                ));
            }
            (Some(DeclaredTransport::Http), None, None) => {
                return Err(format!("{prefix}: \"type\": \"http\" requires \"url\""));
            }
            (None, None, None) => {
                return Err(format!(
                    "{prefix}: must specify either \"command\" or \"url\""
                ));
            }
            (Some(DeclaredTransport::Stdio) | None, Some(command), None) => {
                if strict {
                    if headers.is_some() {
                        return Err(format!("{prefix}: unknown field \"headers\""));
                    }
                    if oauth.is_some() {
                        return Err(format!("{prefix}: unknown field \"oauth\""));
                    }
                }
                McpTransportConfig::Stdio {
                    command,
                    args: args.unwrap_or_default(),
                    env: env.unwrap_or_default(),
                    cwd,
                }
            }
            (Some(DeclaredTransport::Http) | None, None, Some(url)) => {
                if strict {
                    if args.is_some() {
                        return Err(format!("{prefix}: unknown field \"args\""));
                    }
                    if env.is_some() {
                        return Err(format!("{prefix}: unknown field \"env\""));
                    }
                    if cwd.is_some() {
                        return Err(format!("{prefix}: unknown field \"cwd\""));
                    }
                }
                McpTransportConfig::Http {
                    url,
                    headers: headers.unwrap_or_default(),
                    oauth,
                }
            }
        };

        let config = McpServerConfig {
            transport,
            enabled,
            exposure,
            protocol,
            shared,
            timeout_ms,
            idle_stop_secs,
            enabled_tools,
            disabled_tools,
            parallel_tool_calls,
            include_instructions,
        };
        if let Some(n) = name {
            validate_server_config(n, &config)?;
        }
        Ok(config)
    }
}

/// Discovers `.mcp.json` or `mcp.json` anchored at a session's `cwd`, obeying `ProjectAccess`
/// and `ProjectFiles::mcp`.
pub fn discover_project_mcp(
    cwd: &Path,
    access: ProjectAccess,
    allow_project_mcp: bool,
) -> ProjectMcpDiscovery {
    if !allow_project_mcp || access == ProjectAccess::Ignore {
        return ProjectMcpDiscovery::default();
    }
    let root = project_root(cwd);
    let mut candidates = vec![root.join(".mcp.json"), root.join("mcp.json")];
    if cwd != root {
        candidates.push(cwd.join(".mcp.json"));
    }
    let Some(path) = candidates.into_iter().find(|p| p.is_file()) else {
        return ProjectMcpDiscovery::default();
    };
    let source = McpServerSource::Project(path.clone());
    let raw = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            return ProjectMcpDiscovery {
                path: Some(path.clone()),
                diagnostics: vec![McpDiagnostic {
                    server: None,
                    source: Some(source),
                    kind: McpProblemKind::InvalidConfig,
                    message: format!("Failed to read {}: {err}", path.display()),
                }],
                ..Default::default()
            };
        }
    };

    if access == ProjectAccess::Read {
        // Parse server names only; never admit or execute untrusted project MCP servers.
        let mut discovery = ProjectMcpDiscovery {
            path: Some(path.clone()),
            ..Default::default()
        };
        match serde_json::from_str::<UntrustedMcpConfig>(&raw) {
            Ok(untrusted) => {
                for name in untrusted.mcp_servers.into_keys() {
                    discovery.diagnostics.push(McpDiagnostic {
                        server: Some(name.clone()),
                        source: Some(source.clone()),
                        kind: McpProblemKind::UntrustedProject,
                        message: format!(
                            "Project MCP server '{name}' in {} skipped because project access is read-only (trust the project to enable).",
                            path.display()
                        ),
                    });
                    discovery.untrusted_servers.push(name);
                }
            }
            Err(err) => {
                discovery.diagnostics.push(McpDiagnostic {
                    server: None,
                    source: Some(source),
                    kind: McpProblemKind::InvalidConfig,
                    message: format!("Invalid JSON in {}: {err}", path.display()),
                });
            }
        }
        return discovery;
    }

    // ProjectAccess::Trust — parse server-by-server so one bad entry doesn't drop others.
    let (config, diagnostics) = parse_mcp_config_json(&raw, Some(source));
    ProjectMcpDiscovery {
        path: Some(path),
        config,
        untrusted_servers: Vec::new(),
        diagnostics,
    }
}

/// Parses and validates one JSON server object (`mcpServers.<name>`), rejecting legacy
/// `"type": "sse"`, unsupported `"type"` values, dual `"command"`+`"url"` objects, and leading
/// `!` command-execution syntax. When `strict_unknown_fields` is true (used for `extension.json`
/// manifests), unrecognized top-level keys are rejected as well.
pub fn parse_mcp_server_entry(
    name: &str,
    entry: &Value,
    strict_unknown_fields: bool,
) -> Result<McpServerConfig, String> {
    validate_server_name(name)?;
    if !entry.is_object() {
        return Err(format!("MCP server '{name}': must be a JSON object"));
    }
    RawMcpServerEntry::deserialize(entry)
        .map_err(|err| format!("Invalid MCP server '{name}': {err}"))?
        .into_config(Some(name), strict_unknown_fields)
}

/// Parses an `.mcp.json` document server-by-server, explicitly rejecting legacy `"type": "sse"`
/// entries and leading `!` shell command values while preserving valid entries.
pub fn parse_mcp_config_json(
    raw: &str,
    source: Option<McpServerSource>,
) -> (McpConfig, Vec<McpDiagnostic>) {
    let mut config = McpConfig::default();
    let mut diagnostics = Vec::new();
    let raw_cfg: RawMcpConfig = match serde_json::from_str(raw) {
        Ok(cfg) => cfg,
        Err(err) => {
            diagnostics.push(McpDiagnostic {
                server: None,
                source,
                kind: McpProblemKind::InvalidConfig,
                message: format!("Invalid MCP JSON: {err}"),
            });
            return (config, diagnostics);
        }
    };
    config.disabled_servers = raw_cfg.disabled_servers;
    for (name, entry) in raw_cfg.mcp_servers {
        match parse_mcp_server_entry(&name, &entry, false) {
            Ok(server) => {
                config.mcp_servers.insert(name, server);
            }
            Err(message) => {
                diagnostics.push(McpDiagnostic {
                    server: Some(name),
                    source: source.clone(),
                    kind: McpProblemKind::InvalidConfig,
                    message,
                });
            }
        }
    }
    (config, diagnostics)
}

fn validate_server_name(name: &str) -> Result<(), String> {
    if name.trim().is_empty() || name.contains('\0') {
        return Err(format!("invalid MCP server name {name:?}"));
    }
    Ok(())
}

/// Validates static invariants on a parsed [`McpServerConfig`].
pub fn validate_server_config(name: &str, server: &McpServerConfig) -> Result<(), String> {
    validate_server_name(name)?;
    match &server.transport {
        McpTransportConfig::Stdio {
            command,
            args,
            env,
            cwd,
        } => {
            if command.trim().is_empty() {
                return Err(format!("MCP server '{name}': command must not be empty"));
            }
            reject_bang_command(name, "command", command)?;
            for arg in args {
                reject_bang_command(name, "args", arg)?;
            }
            for (k, v) in env {
                reject_bang_command(name, &format!("env.{k}"), v)?;
            }
            if let Some(dir) = cwd {
                reject_bang_command(name, "cwd", &dir.to_string_lossy())?;
            }
        }
        McpTransportConfig::Http {
            url,
            headers,
            oauth,
        } => {
            if url.trim().is_empty() {
                return Err(format!("MCP server '{name}': url must not be empty"));
            }
            reject_bang_command(name, "url", url)?;
            for (k, v) in headers {
                reject_bang_command(name, &format!("headers.{k}"), v)?;
            }
            if let Some(oauth) = oauth
                && let Some(secret) = &oauth.client_secret
            {
                reject_bang_command(name, "oauth.clientSecret", secret)?;
            }
        }
    }
    Ok(())
}

fn reject_bang_command(server: &str, field: &str, value: &str) -> Result<(), String> {
    if value.trim_start().starts_with('!') {
        return Err(format!(
            "MCP server '{server}' field '{field}' starts with '!'; shell command expansion is not permitted"
        ));
    }
    Ok(())
}

/// Returns true if `key` is a sensitive host environment variable that must be scrubbed
/// before expanding remote HTTP URLs/headers and before spawning default stdio servers.
#[cfg(feature = "client")]
fn is_sensitive_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    const PREFIXES: &[&str] = &[
        "ANTHROPIC_",
        "OPENAI_",
        "GEMINI_",
        "AWS_",
        "AZURE_",
        "GCP_",
        "DYLD_",
    ];
    if PREFIXES.iter().any(|p| upper.starts_with(p)) {
        return true;
    }
    matches!(
        upper.as_str(),
        "GOOGLE_API_KEY"
            | "NPM_TOKEN"
            | "GH_TOKEN"
            | "GITHUB_TOKEN"
            | "GITLAB_TOKEN"
            | "HTTPS_PROXY"
            | "HTTP_PROXY"
            | "ALL_PROXY"
            | "LD_PRELOAD"
            | "LD_LIBRARY_PATH"
            | "SSH_AUTH_SOCK"
            | "NODE_OPTIONS"
    )
}

/// Scrubs sensitive host environment variables from `env`.
#[cfg(feature = "client")]
pub(crate) fn scrub_env(env: &EnvMap) -> EnvMap {
    env.iter()
        .filter(|(k, _)| k.to_str().is_none_or(|s| !is_sensitive_env_key(s)))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Expands `${VAR}` and `${VAR:-default}` references (never bare `$VAR`).
/// When `scrub_sensitive` is true, sensitive env vars are treated as unset and return an error
/// if referenced without a default.
#[cfg(feature = "client")]
pub(crate) fn expand_env_vars(
    input: &str,
    env: &EnvMap,
    scrub_sensitive: bool,
) -> Result<String, String> {
    if input.trim_start().starts_with('!') {
        return Err("Leading '!' shell command syntax is not permitted".into());
    }
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            let start = i + 2;
            let Some(rel_end) = input[start..].find('}') else {
                // Unclosed `${` — keep literal.
                out.push_str(&input[i..]);
                break;
            };
            let expr = &input[start..start + rel_end];
            let (var_name, default_val) = match expr.split_once(":-") {
                Some((name, def)) => (name, Some(def)),
                None => (expr, None),
            };
            if var_name.is_empty()
                || !var_name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                // Not a valid `${VAR}` reference; preserve verbatim.
                out.push_str(&input[i..start + rel_end + 1]);
                i = start + rel_end + 1;
                continue;
            }
            let looked_up = if scrub_sensitive && is_sensitive_env_key(var_name) {
                None
            } else {
                env.get(OsStr::new(var_name))
                    .and_then(|v| v.to_str())
                    .filter(|v| !v.is_empty())
            };
            match (looked_up, default_val) {
                (Some(val), _) => out.push_str(val),
                (None, Some(def)) => out.push_str(def),
                (None, None) => {
                    if scrub_sensitive && is_sensitive_env_key(var_name) {
                        return Err(format!(
                            "Environment variable '{var_name}' is scrubbed for remote MCP servers"
                        ));
                    }
                    return Err(format!("Environment variable '{var_name}' is not set"));
                }
            }
            i = start + rel_end + 1;
        } else {
            let ch = input[i..].chars().next().expect("valid char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    Ok(out)
}

/// Normalizes an HTTP URL for cache/auth slot keys (lowercased scheme + host, explicit port if
/// non-default, fragment stripped, trailing `/` trimmed on non-root paths while preserving root `/`).
#[cfg(feature = "client")]
pub(crate) fn canonical_url_key(raw: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(raw) else {
        return raw.trim().to_owned();
    };
    parsed.set_fragment(None);
    let trimmed = parsed.path().trim_end_matches('/');
    let path = if trimmed.is_empty() { "/" } else { trimmed };
    if path.len() != parsed.path().len() {
        let owned = path.to_owned();
        parsed.set_path(&owned);
    }
    parsed.to_string()
}

/// Canonical auth slot key for a remote MCP server (`"mcp:<16-hex>"`).
#[cfg(feature = "client")]
pub(crate) fn auth_slot_key(url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(canonical_url_key(url).as_bytes());
    format!("mcp:{}", hex_prefix(&hasher.finalize(), 8))
}

/// Hex-encodes the first `byte_count` bytes of `digest`.
#[cfg(feature = "client")]
pub(crate) fn hex_prefix(digest: &[u8], byte_count: usize) -> String {
    let mut out = String::with_capacity(byte_count * 2);
    for b in digest.iter().take(byte_count) {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_rejects_legacy_sse_while_keeping_valid_servers() {
        let json = r#"{
            "mcpServers": {
                "old": { "type": "sse", "url": "https://old.example/sse" },
                "good": { "url": "https://good.example/mcp" }
            }
        }"#;
        let (cfg, diags) = parse_mcp_config_json(json, Some(McpServerSource::User));
        assert!(cfg.mcp_servers.contains_key("good"));
        assert!(!cfg.mcp_servers.contains_key("old"));
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].kind, McpProblemKind::InvalidConfig);
        assert!(diags[0].message.contains("HTTP+SSE"));
    }

    #[test]
    fn parse_rejects_non_string_type_and_transport_mismatches() {
        let non_string_type = serde_json::json!({ "type": 123, "url": "https://x.test/mcp" });
        let err = parse_mcp_server_entry("bad", &non_string_type, false).unwrap_err();
        assert!(err.contains("must be a string"), "got: {err}");

        let stdio_with_url = serde_json::json!({ "type": "stdio", "url": "https://x.test/mcp" });
        let err = parse_mcp_server_entry("bad", &stdio_with_url, false).unwrap_err();
        assert!(
            err.contains("\"stdio\"") && err.contains("\"url\""),
            "got: {err}"
        );

        let http_with_cmd = serde_json::json!({ "type": "http", "command": "bin" });
        let err = parse_mcp_server_entry("bad", &http_with_cmd, false).unwrap_err();
        assert!(
            err.contains("\"http\"") && err.contains("\"command\""),
            "got: {err}"
        );

        let missing = serde_json::json!({ "enabled": true });
        let err = parse_mcp_server_entry("bad", &missing, false).unwrap_err();
        assert!(err.contains("must specify either"), "got: {err}");

        let strict_wrong_transport = serde_json::json!({ "command": "bin", "headers": {} });
        let err = parse_mcp_server_entry("bad", &strict_wrong_transport, true).unwrap_err();
        assert!(err.contains("unknown field"), "got: {err}");
    }

    #[test]
    fn direct_deserialize_rejects_sse_and_dual_transport() {
        let sse =
            r#"{ "mcpServers": { "old": { "type": "SSE", "url": "https://old.example/sse" } } }"#;
        let err = serde_json::from_str::<McpConfig>(sse)
            .unwrap_err()
            .to_string();
        assert!(err.contains("HTTP+SSE"), "got: {err}");

        let dual =
            r#"{ "mcpServers": { "both": { "command": "bin", "url": "https://x.test/mcp" } } }"#;
        let err = serde_json::from_str::<McpConfig>(dual)
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot specify both"), "got: {err}");
    }

    #[test]
    fn camel_case_server_config_deserializes() {
        let json = r#"{
            "type": "streamable-http",
            "url": "https://example.com/mcp",
            "headers": { "X-Test": "1" },
            "oauth": {
                "clientId": "cid-1",
                "clientSecret": "${CLIENT_SECRET}",
                "scopes": ["read", "write"],
                "clientMetadataUrl": "https://client.example/meta.json"
            },
            "enabled": true,
            "exposure": "hidden",
            "protocol": "2026-07-28",
            "shared": true,
            "timeoutMs": 45000,
            "idleStopSecs": 120,
            "enabledTools": ["search"],
            "disabledTools": ["drop"],
            "parallelToolCalls": true,
            "includeInstructions": false
        }"#;
        let cfg: McpServerConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.protocol, McpProtocolMode::V20260728);
        assert_eq!(cfg.shared, Some(true));
        assert_eq!(cfg.timeout_ms, Some(45_000));
        assert_eq!(cfg.idle_stop_secs, Some(120));
        assert_eq!(
            cfg.enabled_tools.as_deref(),
            Some(&["search".to_owned()][..])
        );
        assert_eq!(cfg.disabled_tools, vec!["drop"]);
        assert!(cfg.parallel_tool_calls);
        assert!(!cfg.include_instructions);
        match cfg.transport {
            McpTransportConfig::Http {
                url,
                headers,
                oauth,
            } => {
                assert_eq!(url, "https://example.com/mcp");
                assert_eq!(headers.get("X-Test").map(String::as_str), Some("1"));
                let oauth = oauth.expect("oauth present");
                assert_eq!(oauth.client_id.as_deref(), Some("cid-1"));
                assert_eq!(oauth.client_secret.as_deref(), Some("${CLIENT_SECRET}"));
                assert_eq!(oauth.scopes, vec!["read", "write"]);
                assert_eq!(
                    oauth.client_metadata_url.as_deref(),
                    Some("https://client.example/meta.json")
                );
            }
            McpTransportConfig::Stdio { .. } => panic!("expected http transport"),
        }
    }

    #[cfg(feature = "client")]
    #[test]
    fn env_expansion_handles_defaults_scrubbing_and_literal_dollar() {
        let mut env = EnvMap::new();
        env.insert("API_HOST".into(), "example.com".into());
        env.insert("ANTHROPIC_API_KEY".into(), "sk-secret".into());

        assert_eq!(
            expand_env_vars("https://${API_HOST}/mcp?x=$LITERAL", &env, true).unwrap(),
            "https://example.com/mcp?x=$LITERAL"
        );
        assert_eq!(
            expand_env_vars("${MISSING:-fallback}", &env, true).unwrap(),
            "fallback"
        );
        assert!(expand_env_vars("${ANTHROPIC_API_KEY}", &env, true).is_err());
        assert_eq!(
            expand_env_vars("${ANTHROPIC_API_KEY:-none}", &env, true).unwrap(),
            "none"
        );
        assert!(expand_env_vars("!echo hi", &env, false).is_err());
        assert!(expand_env_vars("  \t!echo hi", &env, false).is_err());
    }

    #[cfg(feature = "client")]
    #[test]
    fn canonical_url_key_trims_path_slashes_with_query_and_fragment() {
        assert_eq!(
            canonical_url_key("https://Example.COM/mcp/?b=2&a=1#frag"),
            "https://example.com/mcp?b=2&a=1"
        );
        assert_eq!(
            canonical_url_key("https://Example.COM/mcp///"),
            "https://example.com/mcp"
        );
        assert_eq!(
            canonical_url_key("https://Example.COM:443///?q=1"),
            "https://example.com/?q=1"
        );
        assert_eq!(
            canonical_url_key("https://Example.COM:8443/"),
            "https://example.com:8443/"
        );
    }
}
