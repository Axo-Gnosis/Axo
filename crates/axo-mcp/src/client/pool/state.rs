//! Shared state types, lock helpers, connection wrappers, and server records for the MCP pool.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Instant;

use axo::exec::host::Container;
use axo::{EnvMap, ExecEnv, ProjectAccess, Session};
use axo_agent::ToolUpdates;
use axo_ai::now_ms;
use indexmap::IndexMap;
use rmcp::model::{ProgressToken, ProtocolVersion};
use rmcp::service::{RoleClient, RunningService};
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::super::auth::OAuthBearerProvider;
use super::super::cache::CachedCatalog;
use super::super::config::{
    McpConfig, McpDiagnostic, McpProblem, McpServerConfig, McpServerSource,
};
use super::super::http::HttpConnection;
use super::super::naming::NormalizedTool;
use super::super::stdio::StdioConnection;
use super::super::{
    McpServerPhase, McpServerStatus, McpTarget, McpToolSummary, SessionMcpOverrides,
};
use super::rpc::McpClientHandler;

/// Acquires a `std::sync::Mutex` even after a panic in another thread (we never leave invariants
/// half-written across mutex guards).
pub(crate) fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sink receiving progress updates for an active MCP `tools/call`.
pub(crate) type ProgressSink = ToolUpdates;

/// Borrowed target reference unifying manager-global, workspace-scope, and session operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TargetRef<'a> {
    Global,
    Scope { key: &'a str, id: Option<u64> },
    Session(&'a str),
}

impl<'a> TargetRef<'a> {
    pub(crate) fn from_session_opt(session_id: Option<&'a str>) -> Self {
        match session_id {
            Some(sid) => Self::Session(sid),
            None => Self::Global,
        }
    }

    pub(crate) fn scope(key: &'a str) -> Self {
        Self::Scope { key, id: None }
    }

    pub(crate) fn matches_scope(self, key: &str) -> bool {
        matches!(self, Self::Scope { key: k, .. } if k == key)
    }

    pub(crate) fn into_target(self) -> McpTarget {
        match self {
            Self::Global => McpTarget::Global,
            Self::Scope { key, .. } => McpTarget::Scope(key.to_owned()),
            Self::Session(sid) => McpTarget::Session(sid.to_owned()),
        }
    }

    pub(crate) fn as_borrowed(target: &'a McpTarget) -> Self {
        match target {
            McpTarget::Global => Self::Global,
            McpTarget::Scope(key) => Self::Scope {
                key: key.as_str(),
                id: None,
            },
            McpTarget::Session(sid) => Self::Session(sid.as_str()),
        }
    }

    pub(crate) fn connection_scope(self) -> ConnectionScope {
        match self {
            Self::Global => ConnectionScope::Global,
            Self::Scope { key, .. } => ConnectionScope::Scope(key.to_owned()),
            Self::Session(sid) => ConnectionScope::Session(sid.to_owned()),
        }
    }

    pub(crate) fn slot_prefix(self) -> String {
        match self {
            Self::Global => "__global__".to_owned(),
            Self::Scope { key, .. } => format!("scope:{key}"),
            Self::Session(sid) => format!("session:{sid}"),
        }
    }
}

/// Partitioning mode governing when a pooled connection's key can be shared across targets without
/// re-resolving `(cwd, env, access)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolPartition {
    /// Exclusively owned by one target (global, scope, or session).
    Exclusive,
    /// Stateless 2026 HTTP whose raw URL and headers contain zero `${...}` env references, so its
    /// pool key is invariant across all `(cwd, env, access)` contexts.
    ContextFreeHttp,
    /// Context-dependent pool (`stdio` with `shared: true`, or HTTP with `${...}` in URL/headers);
    /// each target must resolve its own `(cwd, env, access)` before binding `active_conn_key`.
    ContextDependent,
}

/// Ownership scope of a live MCP connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConnectionScope {
    /// Shared across any record with a matching pool key (`stdio` with `shared: true` or
    /// stateless `2026-07-28` HTTP without `shared: false`).
    Pooled,
    /// Owned exclusively by the manager-global scope (`McpTarget::Global`).
    Global,
    /// Owned exclusively by one workspace/project scope (`McpTarget::Scope`).
    Scope(String),
    /// Owned exclusively by one attached session (`McpTarget::Session`).
    Session(String),
}

impl ConnectionScope {
    pub(crate) fn is_pooled(&self) -> bool {
        matches!(self, Self::Pooled)
    }

    pub(crate) fn owner_target(&self) -> Option<TargetRef<'_>> {
        match self {
            Self::Pooled => None,
            Self::Global => Some(TargetRef::Global),
            Self::Scope(key) => Some(TargetRef::scope(key.as_str())),
            Self::Session(sid) => Some(TargetRef::Session(sid.as_str())),
        }
    }

    pub(crate) fn owner_session(&self) -> Option<&str> {
        match self {
            Self::Session(sid) => Some(sid.as_str()),
            Self::Pooled | Self::Global | Self::Scope(_) => None,
        }
    }

    pub(crate) fn owner_scope(&self) -> Option<&str> {
        match self {
            Self::Scope(key) => Some(key.as_str()),
            Self::Pooled | Self::Global | Self::Session(_) => None,
        }
    }

    /// Maps connection ownership to a reporting target for `process_memory()`.
    /// Pooled processes (`shared: true` stdio) have no single owning scope or session, so they are
    /// reported under `McpTarget::Global`.
    pub(crate) fn memory_target(&self) -> McpTarget {
        match self {
            Self::Pooled | Self::Global => McpTarget::Global,
            Self::Scope(key) => McpTarget::Scope(key.clone()),
            Self::Session(sid) => McpTarget::Session(sid.clone()),
        }
    }
}

/// Live connection behind a pool or session slot.
pub(crate) enum LiveConnection {
    Stdio(Box<StdioConnection>),
    Http(HttpConnection),
}

impl LiveConnection {
    pub(crate) fn service(&self) -> Option<&RunningService<RoleClient, McpClientHandler>> {
        match self {
            Self::Stdio(c) => c.service(),
            Self::Http(c) => c.service(),
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Self::Stdio(c) => c.is_closed(),
            Self::Http(c) => c.is_closed(),
        }
    }

    pub(crate) fn protocol_version(&self) -> &ProtocolVersion {
        match self {
            Self::Stdio(c) => &c.protocol_version,
            Self::Http(c) => &c.protocol_version,
        }
    }

    pub(crate) fn container(&self) -> Option<Container> {
        match self {
            Self::Stdio(c) => Some(c.container()),
            Self::Http(_) => None,
        }
    }

    pub(crate) fn stderr_lines(&self) -> Vec<String> {
        match self {
            Self::Stdio(c) => c.stderr_lines(),
            Self::Http(_) => Vec::new(),
        }
    }

    pub(crate) async fn close(self) {
        match self {
            Self::Stdio(c) => c.close().await,
            Self::Http(c) => c.close().await,
        }
    }
}

/// RAII guard tracking an active in-flight RPC on one [`ManagedConnection`].
pub(crate) struct InFlightGuard<'a>(&'a ManagedConnection);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.last_used_ms.store(now_ms(), Ordering::Relaxed);
        self.0.in_flight.fetch_sub(1, Ordering::Release);
    }
}

/// Managed wrapper tracking idle time, in-flight RPCs, container handle, and `2026-07-28`
/// subscription task.
pub(crate) struct ManagedConnection {
    pub(crate) key: String,
    pub(crate) server_name: String,
    pub(crate) is_http: bool,
    pub(crate) scope: ConnectionScope,
    pub(crate) partition: PoolPartition,
    pub(crate) idle_stop_secs: Option<u64>,
    /// Full config digest of the server definition that opened this connection.
    pub(crate) config_digest: String,
    /// Unique id matching this connection's `McpClientHandler` for exact progress/refresh routing.
    pub(crate) handler_id: u64,
    last_used_ms: AtomicI64,
    in_flight: AtomicUsize,
    /// Cancelled first during [`Self::close`] to immediately unblock any wedged RPC holding a
    /// read guard on [`Self::conn`].
    pub(crate) conn_cancel: CancellationToken,
    pub(crate) conn: RwLock<Option<LiveConnection>>,
    subscription_task: Mutex<Option<JoinHandle<()>>>,
}

impl ManagedConnection {
    pub(crate) fn new(
        key: String,
        server_name: String,
        scope: ConnectionScope,
        partition: PoolPartition,
        configured: &ConfiguredServer,
        handler_id: u64,
        live: LiveConnection,
    ) -> Self {
        Self {
            key,
            server_name,
            is_http: matches!(live, LiveConnection::Http(_)),
            scope,
            partition,
            idle_stop_secs: configured.config.effective_idle_stop_secs(),
            config_digest: configured.config_digest.clone(),
            handler_id,
            last_used_ms: AtomicI64::new(now_ms()),
            in_flight: AtomicUsize::new(0),
            conn_cancel: CancellationToken::new(),
            conn: RwLock::new(Some(live)),
            subscription_task: Mutex::new(None),
        }
    }

    pub(crate) fn is_pooled(&self) -> bool {
        self.scope.is_pooled()
    }

    pub(crate) fn owner_target(&self) -> Option<TargetRef<'_>> {
        self.scope.owner_target()
    }

    pub(crate) fn owner_session(&self) -> Option<&str> {
        self.scope.owner_session()
    }

    pub(crate) fn owner_scope(&self) -> Option<&str> {
        self.scope.owner_scope()
    }

    pub(crate) fn memory_target(&self) -> McpTarget {
        self.scope.memory_target()
    }

    pub(crate) fn touch(&self) {
        self.last_used_ms.store(now_ms(), Ordering::Relaxed);
    }

    pub(crate) fn enter_rpc(&self) -> InFlightGuard<'_> {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        self.touch();
        InFlightGuard(self)
    }

    pub(crate) fn is_idle_reapable(&self, now: i64) -> bool {
        if self.in_flight.load(Ordering::Acquire) > 0 {
            return false;
        }
        self.idle_stop_secs.is_some_and(|secs| {
            secs > 0
                && (now
                    .saturating_sub(self.last_used_ms.load(Ordering::Relaxed))
                    .max(0) as u64)
                    >= secs.saturating_mul(1000)
        })
    }

    pub(crate) fn set_subscription_task(&self, handle: JoinHandle<()>) {
        if let Some(prev) = lock_unpoisoned(&self.subscription_task).replace(handle) {
            prev.abort();
        }
    }

    pub(crate) async fn close(&self) {
        // Cancel first so any in-flight RPC holding `conn.read().await` immediately exits its
        // `select!` and releases the read lock before we acquire `conn.write().await`.
        self.conn_cancel.cancel();
        let task = lock_unpoisoned(&self.subscription_task).take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        let live = self.conn.write().await.take();
        if let Some(live) = live {
            live.close().await;
        }
    }
}

impl Drop for ManagedConnection {
    fn drop(&mut self) {
        self.conn_cancel.cancel();
        if let Some(task) = lock_unpoisoned(&self.subscription_task).take() {
            task.abort();
        }
        if let Some(live) = self.conn.get_mut().take() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    live.close().await;
                });
            } else if let Some(container) = live.container() {
                container.kill();
            }
        }
    }
}

/// Immutable pairing of an effective `McpServerConfig` and its SHA-256 digest prefix.
pub(crate) struct ConfiguredServer {
    pub(crate) config: McpServerConfig,
    pub(crate) config_digest: String,
}

/// Resolved server entry after merging sources according to precedence.
#[derive(Clone)]
pub(crate) struct EffectiveServer {
    pub(crate) source: McpServerSource,
    pub(crate) config: McpServerConfig,
    pub(crate) config_digest: String,
}

/// Snapshot returned by `ManagerInner::get_effective_record`.
#[derive(Clone)]
pub(crate) struct ResolvedRecord {
    pub(crate) configured: Arc<ConfiguredServer>,
    pub(crate) active_conn_key: Option<String>,
    pub(crate) protocol_version: Option<String>,
}

/// Runtime state per server name (scoped either globally or to one attached session).
#[derive(Clone)]
pub(crate) struct ServerRecord {
    pub(crate) name: String,
    pub(crate) source: McpServerSource,
    pub(crate) configured: Option<Arc<ConfiguredServer>>,
    pub(crate) active_conn_key: Option<String>,
    pub(crate) phase: McpServerPhase,
    pub(crate) protocol_version: Option<String>,
    pub(crate) catalog: Option<Arc<CachedCatalog>>,
    pub(crate) pooled: bool,
    pub(crate) required_scope: Option<String>,
    pub(crate) last_www_authenticate: Option<String>,
    pub(crate) problem: Option<McpProblem>,
    pub(crate) last_stderr: Vec<String>,
    pub(crate) normalized_tools: Arc<[Arc<NormalizedTool>]>,
    /// True once `sync_session_layer` has installed this record's current catalog into the
    /// session's `"mcp"` layer (prevents concurrent lazy `load_group` callers from racing ahead).
    pub(crate) layer_synced: bool,
}

impl ServerRecord {
    fn base(name: String, source: McpServerSource, phase: McpServerPhase) -> Self {
        Self {
            name,
            source,
            configured: None,
            active_conn_key: None,
            phase,
            protocol_version: None,
            catalog: None,
            pooled: false,
            required_scope: None,
            last_www_authenticate: None,
            problem: None,
            last_stderr: Vec::new(),
            normalized_tools: Arc::from([]),
            layer_synced: false,
        }
    }

    pub(crate) fn from_config(
        name: String,
        source: McpServerSource,
        configured: Arc<ConfiguredServer>,
        cached: Option<Arc<CachedCatalog>>,
    ) -> Self {
        let phase = if cached.is_some() {
            McpServerPhase::Cached
        } else {
            McpServerPhase::Cold
        };
        let protocol_version = cached.as_ref().and_then(|c| c.negotiated_protocol.clone());
        let mut rec = Self::base(name, source, phase);
        rec.configured = Some(configured);
        rec.protocol_version = protocol_version;
        rec.catalog = cached;
        rec
    }

    pub(crate) fn untrusted(name: String, source: McpServerSource) -> Self {
        let mut rec = Self::base(name, source, McpServerPhase::Untrusted);
        rec.problem = Some(McpProblem {
            kind: super::super::config::McpProblemKind::UntrustedProject,
            message: "Project access is read-only; trust the project to start this server.".into(),
        });
        rec
    }

    pub(crate) fn disabled(name: String, source: McpServerSource) -> Self {
        Self::base(name, source, McpServerPhase::Disabled)
    }

    pub(crate) fn is_active(&self) -> bool {
        self.configured.is_some()
            && !matches!(
                self.phase,
                McpServerPhase::Untrusted | McpServerPhase::Disabled
            )
    }

    pub(crate) fn idle_phase(&self) -> McpServerPhase {
        if self.catalog.is_some() {
            McpServerPhase::Cached
        } else {
            McpServerPhase::Cold
        }
    }

    pub(crate) fn matches_digest(&self, digest: &str) -> bool {
        self.configured
            .as_ref()
            .is_some_and(|c| c.config_digest == digest)
    }

    pub(crate) fn status_eq(&self, other: &Self) -> bool {
        let counts = |rec: &Self| match &rec.catalog {
            Some(c) => (
                c.resources.len() + c.resource_templates.len(),
                c.prompts.len(),
                c.skills.len(),
            ),
            None => (0, 0, 0),
        };
        let self_info = self.catalog.as_ref().and_then(|c| c.server_info.as_ref());
        let other_info = other.catalog.as_ref().and_then(|c| c.server_info.as_ref());
        self.name == other.name
            && self.source == other.source
            && self.phase == other.phase
            && self.protocol_version == other.protocol_version
            && self_info == other_info
            && self.normalized_tools.len() == other.normalized_tools.len()
            && counts(self) == counts(other)
            && self.pooled == other.pooled
            && self.required_scope == other.required_scope
            && self.problem == other.problem
    }

    pub(crate) fn status(&self) -> McpServerStatus {
        let (resource_count, prompt_count, skill_count) = match &self.catalog {
            Some(c) => (
                c.resources.len() + c.resource_templates.len(),
                c.prompts.len(),
                c.skills.len(),
            ),
            None => (0, 0, 0),
        };
        let server_info = self.catalog.as_ref().and_then(|c| c.server_info.clone());
        McpServerStatus {
            name: self.name.clone(),
            source: self.source.clone(),
            phase: self.phase,
            protocol_version: self.protocol_version.clone(),
            server_info,
            tool_count: self.normalized_tools.len(),
            resource_count,
            prompt_count,
            skill_count,
            pooled: self.pooled,
            required_scope: self.required_scope.clone(),
            problem: self.problem.clone(),
        }
    }

    pub(crate) fn tool_summaries(&self) -> Vec<McpToolSummary> {
        self.normalized_tools
            .iter()
            .map(|t| McpToolSummary {
                name: t.normalized_name.clone(),
                raw_name: t.raw_name.clone(),
                description: t.description.clone(),
                exposure: t.exposure,
            })
            .collect()
    }
}

/// Isolated workspace/project scope tracked by `McpManager`.
pub(crate) struct ProjectScope {
    /// Monotonic instance ID so closing and reusing a scope key cannot be hijacked or torn down by
    /// an earlier `McpScope` handle.
    pub(crate) id: u64,
    pub(crate) cwd: PathBuf,
    pub(crate) access: ProjectAccess,
    pub(crate) allow_project_mcp: bool,
    pub(crate) exec: Option<Arc<dyn ExecEnv>>,
    /// Scoped server configs (e.g. project `Extension(id)`, scoped `Host(..)`).
    pub(crate) sources: IndexMap<McpServerSource, Arc<McpConfig>>,
    pub(crate) project_config: Arc<McpConfig>,
    pub(crate) project_source: Option<McpServerSource>,
    pub(crate) untrusted_servers: Vec<String>,
    /// Effective servers resolved for this scope (global + scoped sources + `.mcp.json`).
    pub(crate) records: IndexMap<String, ServerRecord>,
    /// Cached `exec.resolve()` environment for warm connects from this scope.
    pub(crate) resolved_env_cache: Option<(Instant, Arc<EnvMap>)>,
    /// Diagnostics produced by `.mcp.json` disk discovery (preserved across source updates).
    pub(crate) discovery_diagnostics: Vec<McpDiagnostic>,
    /// Diagnostics produced by layer merging and schema normalization (recomputed on reconcile).
    pub(crate) derived_diagnostics: Vec<McpDiagnostic>,
}

impl ProjectScope {
    pub(crate) fn all_diagnostics(&self) -> Vec<McpDiagnostic> {
        let mut out = self.discovery_diagnostics.clone();
        for d in &self.derived_diagnostics {
            if !out.iter().any(|existing| existing.message == d.message) {
                out.push(d.clone());
            }
        }
        out
    }
}

/// Attached session entry tracked by `McpManager`, holding its own isolated server records and
/// virtual skill readers.
pub(crate) struct AttachedSession {
    pub(crate) session: Weak<Session>,
    /// Owning workspace/project scope key when attached via [`crate::McpScope::attach`].
    pub(crate) scope_key: Option<String>,
    pub(crate) cwd: PathBuf,
    pub(crate) access: ProjectAccess,
    pub(crate) allow_project_mcp: bool,
    pub(crate) overrides: SessionMcpOverrides,
    pub(crate) project_config: Arc<McpConfig>,
    pub(crate) project_source: Option<McpServerSource>,
    pub(crate) untrusted_servers: Vec<String>,
    /// Effective servers resolved specifically for this session (never shared with other sessions).
    pub(crate) records: IndexMap<String, ServerRecord>,
    /// Cached `Session::exec().resolve()` environment for warm calls.
    pub(crate) resolved_env_cache: Option<(Instant, Arc<EnvMap>)>,
    /// Hidden server groups already known to the model (attach-time section or prior notice).
    pub(crate) known_hidden_groups: HashSet<String>,
    /// Cached virtual `SkillReader` handles keyed by `(server_name, skill_uri)`.
    pub(crate) skill_readers: HashMap<(String, String), Arc<dyn axo::SkillReader>>,
    /// Diagnostics from unscoped `.mcp.json` discovery (empty when attached via an `McpScope`).
    pub(crate) discovery_diagnostics: Vec<McpDiagnostic>,
    /// Diagnostics from layer merging and schema normalization (recomputed on every reconcile).
    pub(crate) derived_diagnostics: Vec<McpDiagnostic>,
    /// Static `"mcp"` prompt section built once at attach time to preserve prompt caches.
    pub(crate) static_section: Option<String>,
    pub(crate) watcher_task: Option<JoinHandle<()>>,
}

impl Drop for AttachedSession {
    fn drop(&mut self) {
        if let Some(task) = self.watcher_task.take() {
            task.abort();
        }
    }
}

/// Per-key async mutex registry that prunes entries once no caller holds a reference.
#[derive(Default)]
pub(crate) struct KeyedLocks(HashMap<String, Arc<tokio::sync::Mutex<()>>>);

impl KeyedLocks {
    pub(crate) fn get_or_insert(&mut self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            self.0
                .entry(key.to_owned())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    pub(crate) fn prune(&mut self) {
        self.0.retain(|_, lock| Arc::strong_count(lock) > 1);
    }
}

/// Parameters describing one server phase transition.
pub(crate) struct PhaseUpdate<'a> {
    pub(crate) target: TargetRef<'a>,
    pub(crate) server_name: &'a str,
    pub(crate) digest: Option<&'a str>,
    pub(crate) phase: McpServerPhase,
    pub(crate) problem: Option<McpProblem>,
    pub(crate) required_scope: Option<String>,
    pub(crate) www_authenticate: Option<String>,
    pub(crate) propagate_pooled: bool,
}

impl<'a> PhaseUpdate<'a> {
    pub(crate) fn simple(
        target: TargetRef<'a>,
        server_name: &'a str,
        digest: Option<&'a str>,
        phase: McpServerPhase,
    ) -> Self {
        Self {
            target,
            server_name,
            digest,
            phase,
            problem: None,
            required_scope: None,
            www_authenticate: None,
            propagate_pooled: matches!(target, TargetRef::Global),
        }
    }

    pub(crate) fn error(
        target: TargetRef<'a>,
        server_name: &'a str,
        digest: Option<&'a str>,
        kind: super::super::config::McpProblemKind,
        message: String,
    ) -> Self {
        Self {
            target,
            server_name,
            digest,
            phase: McpServerPhase::Error,
            problem: Some(McpProblem { kind, message }),
            required_scope: None,
            www_authenticate: None,
            propagate_pooled: matches!(target, TargetRef::Global),
        }
    }
}

/// All mutable manager state guarded by a single short-held `std::sync::Mutex` (never held across
/// `.await`).
pub(crate) struct ManagerState {
    /// Layered manager-global server configs keyed by source (`User`, `Host(..)`, `Extension(..)`).
    pub(crate) sources: IndexMap<McpServerSource, Arc<McpConfig>>,
    /// Merged manager-global server records (no project or session overrides).
    pub(crate) global_records: IndexMap<String, ServerRecord>,
    /// Workspace/project scopes keyed by `McpScopeOptions::key`, in insertion order.
    pub(crate) scopes: IndexMap<String, ProjectScope>,
    /// Live connections keyed by pool key (`http_pool:...`, `stdio_pool:...`, or
    /// `slot:<prefix>|<srv>|<cfg_digest>`).
    pub(crate) connections: HashMap<String, Arc<ManagedConnection>>,
    /// Attached sessions keyed by `session.id()`, in deterministic insertion order.
    pub(crate) sessions: IndexMap<String, AttachedSession>,
    /// Global diagnostics (config/shadowing/schema issues).
    pub(crate) diagnostics: Vec<McpDiagnostic>,
    /// Active progress sinks keyed directly by `(handler_id, ProgressToken)`.
    pub(crate) progress_sinks: HashMap<(u64, ProgressToken), ProgressSink>,
    /// Per-slot async locks serializing concurrent connect/refresh attempts.
    pub(crate) connect_locks: KeyedLocks,
    /// Per-target async locks coalescing concurrent `ExecEnv::resolve` calls.
    pub(crate) exec_resolve_locks: KeyedLocks,
    /// Per-session async locks serializing `sync_session_layer` calls.
    pub(crate) layer_sync_locks: KeyedLocks,
    /// Cached per-slot OAuth bearer providers (reset in place on login/logout).
    pub(crate) oauth_providers: HashMap<String, Arc<OAuthBearerProvider>>,
    /// Background idle-reaper task handle.
    pub(crate) reaper_task: Option<JoinHandle<()>>,
}

impl ManagerState {
    pub(crate) fn new() -> Self {
        Self {
            sources: IndexMap::new(),
            global_records: IndexMap::new(),
            scopes: IndexMap::new(),
            connections: HashMap::new(),
            sessions: IndexMap::new(),
            diagnostics: Vec::new(),
            progress_sinks: HashMap::new(),
            connect_locks: KeyedLocks::default(),
            exec_resolve_locks: KeyedLocks::default(),
            layer_sync_locks: KeyedLocks::default(),
            oauth_providers: HashMap::new(),
            reaper_task: None,
        }
    }

    pub(crate) fn scope_matching(&self, key: &str, id: Option<u64>) -> Option<&ProjectScope> {
        let scope = self.scopes.get(key)?;
        if id.is_some_and(|expected| scope.id != expected) {
            return None;
        }
        Some(scope)
    }

    pub(crate) fn scope_matching_mut(
        &mut self,
        key: &str,
        id: Option<u64>,
    ) -> Option<&mut ProjectScope> {
        let scope = self.scopes.get_mut(key)?;
        if id.is_some_and(|expected| scope.id != expected) {
            return None;
        }
        Some(scope)
    }

    pub(crate) fn target_exists(&self, target: TargetRef<'_>) -> bool {
        match target {
            TargetRef::Global => true,
            TargetRef::Scope { key, id } => self.scope_matching(key, id).is_some(),
            TargetRef::Session(sid) => self.sessions.contains_key(sid),
        }
    }

    pub(crate) fn records(&self, target: TargetRef<'_>) -> Option<&IndexMap<String, ServerRecord>> {
        match target {
            TargetRef::Global => Some(&self.global_records),
            TargetRef::Scope { key, id } => self.scope_matching(key, id).map(|s| &s.records),
            TargetRef::Session(sid) => self.sessions.get(sid).map(|a| &a.records),
        }
    }

    pub(crate) fn record(&self, target: TargetRef<'_>, server: &str) -> Option<&ServerRecord> {
        self.records(target)?.get(server)
    }

    pub(crate) fn record_mut(
        &mut self,
        target: TargetRef<'_>,
        server: &str,
    ) -> Option<&mut ServerRecord> {
        match target {
            TargetRef::Global => self.global_records.get_mut(server),
            TargetRef::Scope { key, id } => {
                self.scope_matching_mut(key, id)?.records.get_mut(server)
            }
            TargetRef::Session(sid) => self.sessions.get_mut(sid)?.records.get_mut(server),
        }
    }

    pub(crate) fn all_records_mut(&mut self) -> impl Iterator<Item = &mut ServerRecord> {
        self.global_records
            .values_mut()
            .chain(
                self.scopes
                    .values_mut()
                    .flat_map(|s| s.records.values_mut()),
            )
            .chain(
                self.sessions
                    .values_mut()
                    .flat_map(|a| a.records.values_mut()),
            )
    }

    /// Removes every connection matching `predicate` and clears `active_conn_key` on any global,
    /// scope, or session record that pointed to a removed connection.
    pub(crate) fn remove_connections(
        &mut self,
        predicate: impl Fn(&ManagedConnection) -> bool,
    ) -> Vec<Arc<ManagedConnection>> {
        let keys: HashSet<String> = self
            .connections
            .iter()
            .filter(|(_, conn)| predicate(conn))
            .map(|(k, _)| k.clone())
            .collect();
        if keys.is_empty() {
            return Vec::new();
        }
        for rec in self.all_records_mut() {
            if rec
                .active_conn_key
                .as_deref()
                .is_some_and(|k| keys.contains(k))
            {
                rec.active_conn_key = None;
            }
        }
        keys.iter()
            .filter_map(|k| self.connections.remove(k))
            .collect()
    }

    pub(crate) fn prune_stale_locks(&mut self) {
        self.connect_locks.prune();
        self.exec_resolve_locks.prune();
        self.layer_sync_locks.prune();
    }
}
