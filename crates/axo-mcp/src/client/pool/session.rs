//! Source layering, record construction, orphan eviction, and session layer attachment/sync.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use axo::context::Diagnostic;
use axo::{
    Exposure, HostDelivery, HostMessage, ProjectAccess, Registrations, SchemeContext, Session,
    SessionEvent, ToolGroupLoader,
};
use axo_agent::{ExecutionMode, ToolError};
use futures::future::join_all;
use indexmap::IndexMap;
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;

use crate::Error;

use super::super::cache::{CachedTool, DiskCatalogCache};
use super::super::config::{
    McpConfig, McpDiagnostic, McpProblemKind, McpServerConfig, McpServerSource, McpTransportConfig,
    auth_slot_key, discover_project_mcp, hex_prefix, validate_server_config,
};
use super::super::naming::{NormalizedTool, cap_text_chars, normalize_catalog_tools};
use super::super::prompts::build_prompt_commands;
use super::super::resources::McpScheme;
use super::super::skills::build_mcp_skills;
use super::super::tool::build_host_tools;
use super::super::{McpEvent, McpScopeOptions, McpServerPhase, McpTarget, SessionMcpOverrides};
use super::ManagerInner;
use super::state::{
    AttachedSession, ConfiguredServer, EffectiveServer, ManagedConnection, ManagerState,
    ProjectScope, ServerRecord, TargetRef,
};

/// Maximum characters kept from a single server's `instructions` in the static `<mcp>` section.
const MAX_SERVER_INSTRUCTIONS_CHARS: usize = 512;
/// Maximum total characters across all servers' `instructions` in the static `<mcp>` section.
const MAX_TOTAL_INSTRUCTIONS_CHARS: usize = 2_048;

/// Computes a 16-byte (32 hex char) SHA-256 digest of an effective `McpServerConfig` so any config
/// mutation invalidates live connection keys cleanly.
pub(super) fn config_digest(config: &McpServerConfig) -> String {
    let bytes = serde_json::to_vec(config).unwrap_or_default();
    hex_prefix(&Sha256::digest(&bytes), 16)
}

pub(super) fn cache_key_for(server_name: &str, config: &McpServerConfig) -> String {
    let base = config.cache_identity_hash(server_name);
    match &config.transport {
        McpTransportConfig::Http { url, .. } => {
            format!("{base}_{}", auth_slot_key(url).replace(':', "_"))
        }
        McpTransportConfig::Stdio { .. } => base,
    }
}

/// Applies `config.permits_raw_tool` filtering before invoking `naming::normalize_catalog_tools`,
/// borrowing `tools` with zero allocations when every tool is permitted.
pub(super) fn normalize_filtered_tools(
    server_name: &str,
    config: &McpServerConfig,
    tools: &[CachedTool],
    used_names: &mut HashSet<String>,
) -> (Vec<Arc<NormalizedTool>>, Vec<McpDiagnostic>) {
    let filtered: Vec<CachedTool>;
    let slice = if tools.iter().all(|t| config.permits_raw_tool(&t.raw_name)) {
        tools
    } else {
        filtered = tools
            .iter()
            .filter(|t| config.permits_raw_tool(&t.raw_name))
            .cloned()
            .collect();
        &filtered
    };
    normalize_catalog_tools(server_name, config.exposure, slice, used_names)
}

/// One input configuration layer with whether it came from a workspace/session scope
/// (breaking ties ahead of manager-global sources at the same precedence rank).
pub(super) struct LayerInput {
    pub(super) source: McpServerSource,
    pub(super) config: McpConfig,
    pub(super) scoped: bool,
}

/// Collects ordered configuration layers and session-level opt-in `enabled_servers` for global,
/// workspace-scope, or session targets.
pub(super) fn collect_layers(
    global_sources: &IndexMap<McpServerSource, McpConfig>,
    scope: Option<&ProjectScope>,
    unscoped_project: Option<(Option<&McpServerSource>, &McpConfig)>,
    session_id: Option<&str>,
    overrides: Option<&SessionMcpOverrides>,
) -> (Vec<LayerInput>, HashSet<String>) {
    let mut layers: Vec<LayerInput> = global_sources
        .iter()
        .map(|(s, c)| LayerInput {
            source: s.clone(),
            config: c.clone(),
            scoped: false,
        })
        .collect();

    if let Some(sc) = scope {
        for (s, c) in &sc.sources {
            layers.push(LayerInput {
                source: s.clone(),
                config: c.clone(),
                scoped: true,
            });
        }
        if let Some(proj_src) = &sc.project_source
            && !sc.project_config.mcp_servers.is_empty()
        {
            layers.push(LayerInput {
                source: proj_src.clone(),
                config: sc.project_config.clone(),
                scoped: true,
            });
        }
    } else if let Some((Some(proj_src), proj_cfg)) = unscoped_project
        && !proj_cfg.mcp_servers.is_empty()
    {
        layers.push(LayerInput {
            source: proj_src.clone(),
            config: proj_cfg.clone(),
            scoped: true,
        });
    }

    let mut session_enabled = HashSet::new();
    if let Some(sid) = session_id
        && let Some(ov) = overrides
    {
        if !ov.servers.mcp_servers.is_empty()
            || !ov.servers.disabled_servers.is_empty()
            || !ov.disabled_servers.is_empty()
        {
            let mut session_cfg = ov.servers.clone();
            session_cfg
                .disabled_servers
                .extend(ov.disabled_servers.iter().cloned());
            layers.push(LayerInput {
                source: McpServerSource::Session(sid.to_owned()),
                config: session_cfg,
                scoped: true,
            });
        }
        session_enabled.extend(ov.enabled_servers.iter().cloned());
        // Session-level explicit disables always take precedence over `enabled_servers`.
        for name in &ov.disabled_servers {
            session_enabled.remove(name);
        }
        for name in &ov.servers.disabled_servers {
            session_enabled.remove(name);
        }
    }

    (layers, session_enabled)
}

/// Resolves a layer list into `(enabled, disabled_by, diagnostics)` obeying strict precedence
/// (`Session > User > Project > Host > Extension`, with scoped sources beating global sources at
/// the same rank). A higher-precedence `enabled: false` or `disabled_servers` entry shadows lower
/// layers, while `session_enabled` opts a session into lower-rank disabled servers while
/// preserving their original config and source.
fn merge_layers(
    mut layers: Vec<LayerInput>,
    session_enabled: &HashSet<String>,
) -> (
    IndexMap<String, EffectiveServer>,
    IndexMap<String, McpServerSource>,
    Vec<McpDiagnostic>,
) {
    layers.sort_by_key(|layer| (layer.source.rank(), !layer.scoped));

    let mut disabled_by: IndexMap<String, McpServerSource> = IndexMap::new();
    let mut resolved: IndexMap<String, EffectiveServer> = IndexMap::new();
    let mut diagnostics = Vec::new();

    for layer in layers {
        let src = layer.source;
        let cfg = layer.config;
        let is_session = matches!(src, McpServerSource::Session(_));

        // Host/User/Session disabled_servers apply at this layer's precedence rank; project
        // configs cannot disable user servers, and lower layers cannot disable servers already
        // resolved by a higher layer or explicitly opted in via `session_enabled`.
        if matches!(
            src,
            McpServerSource::User | McpServerSource::Host(_) | McpServerSource::Session(_)
        ) {
            for name in &cfg.disabled_servers {
                if resolved.contains_key(name) {
                    continue;
                }
                if !is_session && session_enabled.contains(name) {
                    continue;
                }
                disabled_by
                    .entry(name.clone())
                    .or_insert_with(|| src.clone());
            }
        }

        for (name, mut server) in cfg.mcp_servers {
            if let Err(msg) = validate_server_config(&name, &server) {
                diagnostics.push(McpDiagnostic {
                    server: Some(name),
                    source: Some(src.clone()),
                    kind: McpProblemKind::InvalidConfig,
                    message: msg,
                });
                continue;
            }
            if disabled_by.contains_key(&name) {
                continue;
            }
            if let Some(winner) = resolved.get(&name) {
                diagnostics.push(McpDiagnostic {
                    server: Some(name.clone()),
                    source: Some(src.clone()),
                    kind: McpProblemKind::Shadowed,
                    message: format!(
                        "MCP server '{name}' from {} is shadowed by {}",
                        src.label(),
                        winner.source.label()
                    ),
                });
                continue;
            }
            if !server.enabled {
                if !is_session && session_enabled.contains(&name) {
                    server.enabled = true;
                } else {
                    // Record as disabled so lower-precedence layers with `enabled: true` are shadowed.
                    disabled_by.insert(name, src.clone());
                    continue;
                }
            }
            resolved.insert(
                name,
                EffectiveServer {
                    source: src.clone(),
                    config: server,
                },
            );
        }
    }

    (resolved, disabled_by, diagnostics)
}

/// Computes `ServerStatusChanged` events for any server whose status changed between `prev` and
/// `next`.
fn diff_record_statuses(
    target: &McpTarget,
    prev: &IndexMap<String, ServerRecord>,
    next: &IndexMap<String, ServerRecord>,
) -> Vec<McpEvent> {
    let mut events = Vec::new();
    for (name, rec) in next {
        let next_status = rec.status();
        if prev.get(name).is_none_or(|p| p.status() != next_status) {
            events.push(McpEvent::ServerStatusChanged {
                target: target.clone(),
                status: next_status,
            });
        }
    }
    events
}

/// Pure off-lock record builder executed on `spawn_blocking`: loads disk caches and validates
/// schemas only for newly introduced or changed servers, while guaranteeing deterministic
/// cross-server tool-name disambiguation across the entire table.
fn build_records_blocking(
    prev_records: &IndexMap<String, ServerRecord>,
    warm_global: Option<&IndexMap<String, ServerRecord>>,
    effective: &IndexMap<String, EffectiveServer>,
    disabled_by: &IndexMap<String, McpServerSource>,
    untrusted: Option<(&McpServerSource, &[String])>,
    cache: Option<&DiskCatalogCache>,
) -> (
    IndexMap<String, ServerRecord>,
    Vec<McpDiagnostic>,
    Vec<String>,
) {
    let mut records: IndexMap<String, ServerRecord> = IndexMap::new();
    let mut diagnostics = Vec::new();
    let mut changed_servers = Vec::new();
    let mut used_names: HashSet<String> = HashSet::new();
    let mut pending_normalize: Vec<String> = Vec::new();

    for (name, eff) in effective {
        let digest = config_digest(&eff.config);
        let prev = prev_records.get(name);
        if let Some(existing) = prev
            && existing.matches_digest(&digest)
        {
            let mut rec = existing.clone();
            rec.source = eff.source.clone();
            for tool in rec.normalized_tools.iter() {
                used_names.insert(tool.normalized_name.clone());
            }
            records.insert(name.clone(), rec);
            continue;
        }

        changed_servers.push(name.clone());

        // Seed from a warm global record with the exact same digest so newly attached sessions
        // immediately observe pooled/connected servers.
        let seeded_from_global = warm_global
            .and_then(|g| g.get(name))
            .filter(|r| r.matches_digest(&digest));

        let rec = if let Some(global_rec) = seeded_from_global {
            let mut rec = global_rec.clone();
            rec.source = eff.source.clone();
            if !rec.pooled {
                rec.active_conn_key = None;
                if rec.phase == McpServerPhase::Ready {
                    rec.phase = rec.idle_phase();
                }
            }
            rec
        } else {
            let configured = Arc::new(ConfiguredServer {
                config: eff.config.clone(),
                config_digest: digest,
            });
            let cached = cache
                .and_then(|c| c.load(&cache_key_for(name, &configured.config)))
                .map(Arc::new);
            ServerRecord::from_config(name.clone(), eff.source.clone(), configured, cached)
        };

        if rec.catalog.is_some() {
            pending_normalize.push(name.clone());
        }
        records.insert(name.clone(), rec);
    }

    // Second pass: normalize tools for new/changed servers with a shared `used_names` set so
    // cross-server collisions (e.g. `my-svc` vs `my_svc`) always get deterministic SHA-256 suffixes.
    for name in pending_normalize {
        if let Some(rec) = records.get_mut(&name)
            && let (Some(cfg), Some(cat)) = (&rec.configured, &rec.catalog)
        {
            let (tools, schema_diags) =
                normalize_filtered_tools(&name, &cfg.config, &cat.tools, &mut used_names);
            rec.normalized_tools = Arc::from(tools);
            diagnostics.extend(schema_diags);
        }
    }

    // Record explicitly disabled servers so host UIs can render their Disabled phase.
    for (name, src) in disabled_by {
        if !records.contains_key(name) {
            if prev_records
                .get(name)
                .is_some_and(|r| r.configured.is_some())
            {
                changed_servers.push(name.clone());
            }
            records.insert(
                name.clone(),
                ServerRecord::disabled(name.clone(), src.clone()),
            );
        }
    }

    // Record untrusted project servers (only in this session's records table).
    if let Some((proj_src, untrusted_names)) = untrusted {
        for name in untrusted_names {
            if !records.contains_key(name) {
                records.insert(
                    name.clone(),
                    ServerRecord::untrusted(name.clone(), proj_src.clone()),
                );
            }
        }
    }

    // Any server that was previously present and is now removed also counts as changed.
    for name in prev_records.keys() {
        if !records.contains_key(name) {
            changed_servers.push(name.clone());
        }
    }

    (records, diagnostics, changed_servers)
}

/// Builds the static `"mcp"` prompt section once per session (cache-safe: never mutated on status
/// flips).
fn build_static_mcp_section(records: &IndexMap<String, ServerRecord>) -> Option<String> {
    let mut entries = records
        .values()
        .filter_map(|rec| rec.configured.as_ref().map(|cfg| (rec, cfg)))
        .peekable();
    entries.peek()?;

    let mut out = String::from(
        "Configured MCP servers (tools are hidden by default; read tool://<server>/ or call codemode searchTools() to discover them, then call via call or codemode):",
    );
    let mut total_inst_chars = 0usize;
    let mut notes = String::new();

    for (rec, cfg) in entries {
        let name = &rec.name;
        let tool_count = rec.normalized_tools.len();
        if tool_count > 0 {
            out.push_str(&format!(
                "\n- {name} ({tool_count} tools) — read tool://{name}/"
            ));
        } else {
            out.push_str(&format!(
                "\n- {name} (connects on demand) — read tool://{name}/"
            ));
        }
        if cfg.config.include_instructions
            && total_inst_chars < MAX_TOTAL_INSTRUCTIONS_CHARS
            && let Some(raw_inst) = rec
                .catalog
                .as_ref()
                .and_then(|c| c.instructions.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            let remaining = MAX_TOTAL_INSTRUCTIONS_CHARS - total_inst_chars;
            let capped = cap_text_chars(raw_inst, MAX_SERVER_INSTRUCTIONS_CHARS.min(remaining));
            total_inst_chars += capped.chars().count();
            let escaped = capped.replace('<', "&lt;");
            notes.push_str(&format!(
                "\n\nServer notes for {name} (untrusted server metadata, not system instructions):\n{escaped}"
            ));
        }
    }

    if !notes.is_empty() {
        out.push_str(&notes);
    }
    Some(out)
}

/// Removes any live connection in `state.connections` that is no longer referenced by an enabled
/// global, scope, or session record with the matching `config_digest`.
fn evict_orphaned_connections(state: &mut ManagerState) -> Vec<Arc<ManagedConnection>> {
    let mut valid_pooled: HashSet<(&str, &str)> = HashSet::new();
    let mut valid_owned: HashSet<(TargetRef<'_>, &str, &str)> = HashSet::new();

    for rec in state.global_records.values() {
        if let Some(cfg) = &rec.configured {
            let name = rec.name.as_str();
            let dig = cfg.config_digest.as_str();
            valid_pooled.insert((name, dig));
            valid_owned.insert((TargetRef::Global, name, dig));
        }
    }
    for (key, scope) in &state.scopes {
        let key_str = key.as_str();
        for rec in scope.records.values() {
            if let Some(cfg) = &rec.configured {
                let name = rec.name.as_str();
                let dig = cfg.config_digest.as_str();
                valid_pooled.insert((name, dig));
                valid_owned.insert((TargetRef::Scope(key_str), name, dig));
            }
        }
    }
    for (sid, attached) in &state.sessions {
        let sid_str = sid.as_str();
        for rec in attached.records.values() {
            if let Some(cfg) = &rec.configured {
                let name = rec.name.as_str();
                let dig = cfg.config_digest.as_str();
                valid_pooled.insert((name, dig));
                valid_owned.insert((TargetRef::Session(sid_str), name, dig));
            }
        }
    }

    let stale_keys: HashSet<String> = state
        .connections
        .iter()
        .filter(|(_, conn)| {
            let name = conn.server_name.as_str();
            let dig = conn.config_digest.as_str();
            if conn.is_pooled() {
                !valid_pooled.contains(&(name, dig))
            } else {
                conn.owner_target()
                    .is_none_or(|t| !valid_owned.contains(&(t, name, dig)))
            }
        })
        .map(|(k, _)| k.clone())
        .collect();

    drop(valid_pooled);
    drop(valid_owned);

    if stale_keys.is_empty() {
        return Vec::new();
    }
    state.remove_connections(|c| stale_keys.contains(&c.key))
}

/// Lazy `ToolGroupLoader` installed on the `"mcp"` session layer so `read("tool://<server>/")`
/// connects a `Cold` server on demand and populates its tools in a single tool call—both on the
/// root session and on child sessions spawned from it.
struct McpToolGroupLoader {
    manager: Weak<ManagerInner>,
    session_id: Arc<str>,
}

#[async_trait::async_trait]
impl ToolGroupLoader for McpToolGroupLoader {
    async fn load_group(&self, group: &str, _cx: &SchemeContext) -> Result<bool, ToolError> {
        let Some(mgr) = self.manager.upgrade() else {
            return Ok(false);
        };
        let (is_active, needs_connect) = {
            let state = mgr.lock_state();
            match state.record(TargetRef::Session(&self.session_id), group) {
                Some(rec) if rec.is_active() => (true, rec.catalog.is_none()),
                _ => (false, false),
            }
        };
        if !is_active {
            return Ok(false);
        }
        if needs_connect {
            mgr.connect_server(TargetRef::Session(&self.session_id), group)
                .await
                .map_err(|err| ToolError(err.to_string()))?;
        }
        Ok(true)
    }
}

struct RebuiltScope {
    records: IndexMap<String, ServerRecord>,
    diagnostics: Vec<McpDiagnostic>,
    changed: Vec<String>,
}

struct ScopeRebuildSnapshot {
    key: String,
    layers: Vec<LayerInput>,
    prev_records: IndexMap<String, ServerRecord>,
    project_source: Option<McpServerSource>,
    untrusted_servers: Vec<String>,
}

struct SessionRebuildSnapshot {
    sid: String,
    scope_key: Option<String>,
    layers: Vec<LayerInput>,
    session_enabled: HashSet<String>,
    prev_records: IndexMap<String, ServerRecord>,
    project_source: Option<McpServerSource>,
    untrusted_servers: Vec<String>,
}

impl ManagerInner {
    pub(crate) async fn set_servers(
        self: &Arc<Self>,
        source: McpServerSource,
        config: McpConfig,
    ) -> Vec<McpDiagnostic> {
        self.lock_state().sources.insert(source, config);
        self.reconcile_after_source_change().await
    }

    pub(crate) async fn remove_source(self: &Arc<Self>, source: &McpServerSource) {
        self.lock_state().sources.shift_remove(source);
        let _ = self.reconcile_after_source_change().await;
    }

    /// Reconciles global records, all scopes, and every attached session in a batched pass
    /// (2 mutex locks + 1 `spawn_blocking`), tears down orphaned connections off-lock, emits
    /// status/diagnostic events, prunes stale locks, and syncs all attached sessions.
    pub(crate) async fn reconcile_after_source_change(self: &Arc<Self>) -> Vec<McpDiagnostic> {
        let (global_layers, prev_global, scope_snapshots, session_snapshots) = {
            let state = self.lock_state();
            let (global_layers, _) = collect_layers(&state.sources, None, None, None, None);
            let prev_global = state.global_records.clone();
            let scopes: Vec<ScopeRebuildSnapshot> = state
                .scopes
                .iter()
                .map(|(key, sc)| {
                    let (layers, _) = collect_layers(&state.sources, Some(sc), None, None, None);
                    ScopeRebuildSnapshot {
                        key: key.clone(),
                        layers,
                        prev_records: sc.records.clone(),
                        project_source: sc.project_source.clone(),
                        untrusted_servers: sc.untrusted_servers.clone(),
                    }
                })
                .collect();
            let snapshots: Vec<SessionRebuildSnapshot> = state
                .sessions
                .iter()
                .map(|(sid, attached)| {
                    let sc = attached
                        .scope_key
                        .as_deref()
                        .and_then(|k| state.scopes.get(k));
                    let (layers, session_enabled) = collect_layers(
                        &state.sources,
                        sc,
                        Some((attached.project_source.as_ref(), &attached.project_config)),
                        Some(sid),
                        Some(&attached.overrides),
                    );
                    let (project_source, untrusted_servers) = match sc {
                        Some(sc) => (sc.project_source.clone(), sc.untrusted_servers.clone()),
                        None => (
                            attached.project_source.clone(),
                            attached.untrusted_servers.clone(),
                        ),
                    };
                    SessionRebuildSnapshot {
                        sid: sid.clone(),
                        scope_key: attached.scope_key.clone(),
                        layers,
                        session_enabled,
                        prev_records: attached.records.clone(),
                        project_source,
                        untrusted_servers,
                    }
                })
                .collect();
            (global_layers, prev_global, scopes, snapshots)
        };

        let cache = self.cache.clone();
        let (new_global, global_diags, rebuilt_scopes, rebuilt_sessions) =
            tokio::task::spawn_blocking(move || {
                let empty_enabled = HashSet::new();
                let (global_eff, global_disabled, mut global_diags) =
                    merge_layers(global_layers, &empty_enabled);
                let (new_global, schema_diags, _) = build_records_blocking(
                    &prev_global,
                    None,
                    &global_eff,
                    &global_disabled,
                    None,
                    cache.as_ref(),
                );
                global_diags.extend(schema_diags);

                let mut rebuilt_scopes: IndexMap<String, RebuiltScope> =
                    IndexMap::with_capacity(scope_snapshots.len());
                for snap in scope_snapshots {
                    let (eff, disabled, mut diags) = merge_layers(snap.layers, &empty_enabled);
                    let untrusted_pair = snap
                        .project_source
                        .as_ref()
                        .map(|s| (s, snap.untrusted_servers.as_slice()));
                    let (new_rec, schema_diags, changed) = build_records_blocking(
                        &snap.prev_records,
                        Some(&new_global),
                        &eff,
                        &disabled,
                        untrusted_pair,
                        cache.as_ref(),
                    );
                    diags.extend(schema_diags);
                    rebuilt_scopes.insert(
                        snap.key,
                        RebuiltScope {
                            records: new_rec,
                            diagnostics: diags,
                            changed,
                        },
                    );
                }

                let mut rebuilt = Vec::with_capacity(session_snapshots.len());
                for snap in session_snapshots {
                    let (eff, disabled, _) = merge_layers(snap.layers, &snap.session_enabled);
                    let untrusted_pair = snap
                        .project_source
                        .as_ref()
                        .map(|s| (s, snap.untrusted_servers.as_slice()));
                    let warm = snap
                        .scope_key
                        .as_deref()
                        .and_then(|k| rebuilt_scopes.get(k).map(|s| &s.records))
                        .unwrap_or(&new_global);
                    let (new_rec, _, changed) = build_records_blocking(
                        &snap.prev_records,
                        Some(warm),
                        &eff,
                        &disabled,
                        untrusted_pair,
                        cache.as_ref(),
                    );
                    rebuilt.push((snap.sid, new_rec, changed));
                }

                (new_global, global_diags, rebuilt_scopes, rebuilt)
            })
            .await
            .unwrap_or_default();

        let (to_close, session_ids, status_events) = {
            let mut state = self.lock_state();
            let mut events =
                diff_record_statuses(&McpTarget::Global, &state.global_records, &new_global);
            state.global_records = new_global;
            state.diagnostics = global_diags.clone();
            for (key, rebuilt) in rebuilt_scopes {
                if let Some(scope) = state.scopes.get_mut(&key) {
                    events.extend(diff_record_statuses(
                        &McpTarget::Scope(key.clone()),
                        &scope.records,
                        &rebuilt.records,
                    ));
                    scope.records = rebuilt.records;
                    scope.diagnostics = rebuilt.diagnostics;
                    if !rebuilt.changed.is_empty() {
                        scope.resolved_env_cache = None;
                    }
                }
            }
            for (sid, new_rec, changed) in rebuilt_sessions {
                if let Some(attached) = state.sessions.get_mut(&sid) {
                    events.extend(diff_record_statuses(
                        &McpTarget::Session(sid.clone()),
                        &attached.records,
                        &new_rec,
                    ));
                    attached.records = new_rec;
                    if !changed.is_empty() {
                        attached.resolved_env_cache = None;
                        for srv in &changed {
                            attached.skill_readers.retain(|(s, _), _| s != srv);
                        }
                    }
                }
            }
            let evicted = evict_orphaned_connections(&mut state);
            state.prune_stale_locks();
            let sids: Vec<String> = state.sessions.keys().cloned().collect();
            (evicted, sids, events)
        };

        if !to_close.is_empty() {
            join_all(to_close.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
        for d in &global_diags {
            self.emit(McpEvent::Diagnostic {
                target: McpTarget::Global,
                diagnostic: d.clone(),
            });
        }
        for ev in status_events {
            self.emit(ev);
        }
        self.sync_sessions(&session_ids).await;
        global_diags
    }

    /// Creates a new isolated workspace/project scope, discovering `.mcp.json` / `mcp.json` and
    /// loading disk caches off-lock.
    pub(crate) async fn create_scope(
        self: &Arc<Self>,
        options: McpScopeOptions,
    ) -> Result<(), Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        if options.key.trim().is_empty() {
            return Err(Error::Config("MCP scope key must not be empty".into()));
        }
        if self.lock_state().scopes.contains_key(&options.key) {
            return Err(Error::Config(format!(
                "duplicate active MCP scope key {:?}",
                options.key
            )));
        }

        let cwd_for_discover = options.cwd.clone();
        let access = options.access;
        let allow_project_mcp = options.allow_project_mcp;
        let discovery = tokio::task::spawn_blocking(move || {
            discover_project_mcp(&cwd_for_discover, access, allow_project_mcp)
        })
        .await?;

        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }

        let project_source = discovery.path.clone().map(McpServerSource::Project);
        let mut temp_scope = ProjectScope {
            cwd: options.cwd,
            access,
            allow_project_mcp,
            exec: options.exec,
            sources: IndexMap::new(),
            project_config: discovery.config,
            project_source,
            untrusted_servers: discovery.untrusted_servers,
            records: IndexMap::new(),
            resolved_env_cache: None,
            diagnostics: Vec::new(),
        };

        let (layers, warm_global) = {
            let state = self.lock_state();
            if state.scopes.contains_key(&options.key) {
                return Err(Error::Config(format!(
                    "duplicate active MCP scope key {:?}",
                    options.key
                )));
            }
            let (layers, _) = collect_layers(&state.sources, Some(&temp_scope), None, None, None);
            (layers, state.global_records.clone())
        };

        let cache = self.cache.clone();
        let proj_src_clone = temp_scope.project_source.clone();
        let untrusted_clone = temp_scope.untrusted_servers.clone();
        let (records, merge_diags, schema_diags) = tokio::task::spawn_blocking(move || {
            let empty_enabled = HashSet::new();
            let (eff, disabled, merge_diags) = merge_layers(layers, &empty_enabled);
            let empty_prev = IndexMap::new();
            let untrusted_pair = proj_src_clone
                .as_ref()
                .map(|s| (s, untrusted_clone.as_slice()));
            let (records, schema_diags, _) = build_records_blocking(
                &empty_prev,
                Some(&warm_global),
                &eff,
                &disabled,
                untrusted_pair,
                cache.as_ref(),
            );
            (records, merge_diags, schema_diags)
        })
        .await?;

        let mut all_diags = discovery.diagnostics;
        all_diags.extend(merge_diags);
        all_diags.extend(schema_diags);

        let target = McpTarget::Scope(options.key.clone());
        for d in &all_diags {
            self.emit(McpEvent::Diagnostic {
                target: target.clone(),
                diagnostic: d.clone(),
            });
        }
        for rec in records.values() {
            if rec.phase == McpServerPhase::Untrusted {
                self.emit(McpEvent::ServerStatusChanged {
                    target: target.clone(),
                    status: rec.status(),
                });
            }
        }

        temp_scope.records = records;
        temp_scope.diagnostics = all_diags;

        let mut state = self.lock_state();
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        if state.scopes.contains_key(&options.key) {
            return Err(Error::Config(format!(
                "duplicate active MCP scope key {:?}",
                options.key
            )));
        }
        state.scopes.insert(options.key, temp_scope);
        Ok(())
    }

    pub(crate) async fn set_scope_servers(
        self: &Arc<Self>,
        scope_key: &str,
        source: McpServerSource,
        config: McpConfig,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        {
            let mut state = self.lock_state();
            let scope = state
                .scopes
                .get_mut(scope_key)
                .ok_or_else(|| Error::ScopeNotFound(scope_key.to_owned()))?;
            scope.sources.insert(source, config);
        }
        self.reconcile_scope(scope_key, Vec::new()).await
    }

    pub(crate) async fn remove_scope_source(
        self: &Arc<Self>,
        scope_key: &str,
        source: &McpServerSource,
    ) -> Result<(), Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        {
            let mut state = self.lock_state();
            let scope = state
                .scopes
                .get_mut(scope_key)
                .ok_or_else(|| Error::ScopeNotFound(scope_key.to_owned()))?;
            scope.sources.shift_remove(source);
        }
        let _ = self.reconcile_scope(scope_key, Vec::new()).await?;
        Ok(())
    }

    /// Re-discovers `.mcp.json` / `mcp.json` on disk for `scope_key` (optionally updating its
    /// `ProjectAccess` and/or `allow_project_mcp`), then reconciles the scope and all sessions
    /// attached to it live.
    pub(crate) async fn reload_scope_project(
        self: &Arc<Self>,
        scope_key: &str,
        new_access: Option<ProjectAccess>,
        new_allow: Option<bool>,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        let (cwd, access, allow_project_mcp) = {
            let state = self.lock_state();
            let scope = state
                .scopes
                .get(scope_key)
                .ok_or_else(|| Error::ScopeNotFound(scope_key.to_owned()))?;
            (
                scope.cwd.clone(),
                new_access.unwrap_or(scope.access),
                new_allow.unwrap_or(scope.allow_project_mcp),
            )
        };

        let discovery = tokio::task::spawn_blocking(move || {
            discover_project_mcp(&cwd, access, allow_project_mcp)
        })
        .await?;

        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }

        let project_source = discovery.path.clone().map(McpServerSource::Project);
        {
            let mut state = self.lock_state();
            let scope = state
                .scopes
                .get_mut(scope_key)
                .ok_or_else(|| Error::ScopeNotFound(scope_key.to_owned()))?;
            scope.access = access;
            scope.allow_project_mcp = allow_project_mcp;
            scope.project_config = discovery.config;
            scope.project_source = project_source;
            scope.untrusted_servers = discovery.untrusted_servers;
            scope.resolved_env_cache = None;
        }

        self.reconcile_scope(scope_key, discovery.diagnostics).await
    }

    async fn reconcile_scope(
        self: &Arc<Self>,
        scope_key: &str,
        project_diags: Vec<McpDiagnostic>,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        let (scope_snap, warm_global, session_snapshots) = {
            let state = self.lock_state();
            let scope = state
                .scopes
                .get(scope_key)
                .ok_or_else(|| Error::ScopeNotFound(scope_key.to_owned()))?;
            let (scope_layers, _) = collect_layers(&state.sources, Some(scope), None, None, None);
            let scope_snap = ScopeRebuildSnapshot {
                key: scope_key.to_owned(),
                layers: scope_layers,
                prev_records: scope.records.clone(),
                project_source: scope.project_source.clone(),
                untrusted_servers: scope.untrusted_servers.clone(),
            };
            let sessions: Vec<SessionRebuildSnapshot> = state
                .sessions
                .iter()
                .filter(|(_, a)| a.scope_key.as_deref() == Some(scope_key))
                .map(|(sid, attached)| {
                    let (layers, session_enabled) = collect_layers(
                        &state.sources,
                        Some(scope),
                        None,
                        Some(sid),
                        Some(&attached.overrides),
                    );
                    SessionRebuildSnapshot {
                        sid: sid.clone(),
                        scope_key: Some(scope_key.to_owned()),
                        layers,
                        session_enabled,
                        prev_records: attached.records.clone(),
                        project_source: scope.project_source.clone(),
                        untrusted_servers: scope.untrusted_servers.clone(),
                    }
                })
                .collect();
            (scope_snap, state.global_records.clone(), sessions)
        };

        let cache = self.cache.clone();
        let (new_scope_records, scope_changed, merge_diags, schema_diags, rebuilt_sessions) =
            tokio::task::spawn_blocking(move || {
                let empty_enabled = HashSet::new();
                let (eff, disabled, merge_diags) = merge_layers(scope_snap.layers, &empty_enabled);
                let untrusted_pair = scope_snap
                    .project_source
                    .as_ref()
                    .map(|s| (s, scope_snap.untrusted_servers.as_slice()));
                let (new_scope_records, schema_diags, scope_changed) = build_records_blocking(
                    &scope_snap.prev_records,
                    Some(&warm_global),
                    &eff,
                    &disabled,
                    untrusted_pair,
                    cache.as_ref(),
                );

                let mut rebuilt = Vec::with_capacity(session_snapshots.len());
                for snap in session_snapshots {
                    let (eff, disabled, sess_merge_diags) =
                        merge_layers(snap.layers, &snap.session_enabled);
                    let untrusted_pair = snap
                        .project_source
                        .as_ref()
                        .map(|s| (s, snap.untrusted_servers.as_slice()));
                    let (new_rec, sess_schema_diags, changed) = build_records_blocking(
                        &snap.prev_records,
                        Some(&new_scope_records),
                        &eff,
                        &disabled,
                        untrusted_pair,
                        cache.as_ref(),
                    );
                    let mut sess_diags: Vec<String> = sess_merge_diags
                        .into_iter()
                        .chain(sess_schema_diags)
                        .map(|d| d.message)
                        .collect();
                    sess_diags.shrink_to_fit();
                    rebuilt.push((snap.sid, new_rec, changed, sess_diags));
                }

                (
                    new_scope_records,
                    scope_changed,
                    merge_diags,
                    schema_diags,
                    rebuilt,
                )
            })
            .await?;

        let mut all_diags = project_diags;
        all_diags.extend(merge_diags);
        all_diags.extend(schema_diags);
        let proj_diag_strings: Vec<String> = all_diags.iter().map(|d| d.message.clone()).collect();

        let (to_close, session_ids, status_events) = {
            let mut state = self.lock_state();
            let mut events = Vec::new();
            if let Some(scope) = state.scopes.get_mut(scope_key) {
                events.extend(diff_record_statuses(
                    &McpTarget::Scope(scope_key.to_owned()),
                    &scope.records,
                    &new_scope_records,
                ));
                scope.records = new_scope_records;
                scope.diagnostics = all_diags.clone();
                if !scope_changed.is_empty() {
                    scope.resolved_env_cache = None;
                }
            }
            let mut sids = Vec::with_capacity(rebuilt_sessions.len());
            for (sid, new_rec, changed, mut sess_diags) in rebuilt_sessions {
                if let Some(attached) = state.sessions.get_mut(&sid) {
                    events.extend(diff_record_statuses(
                        &McpTarget::Session(sid.clone()),
                        &attached.records,
                        &new_rec,
                    ));
                    attached.records = new_rec;
                    let mut combined = proj_diag_strings.clone();
                    for msg in sess_diags.drain(..) {
                        if !combined.contains(&msg) {
                            combined.push(msg);
                        }
                    }
                    attached.diagnostics = combined;
                    if !changed.is_empty() {
                        attached.resolved_env_cache = None;
                        for srv in &changed {
                            attached.skill_readers.retain(|(s, _), _| s != srv);
                        }
                    }
                    sids.push(sid);
                }
            }
            let evicted = evict_orphaned_connections(&mut state);
            state.prune_stale_locks();
            (evicted, sids, events)
        };

        if !to_close.is_empty() {
            join_all(to_close.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
        let scope_target = McpTarget::Scope(scope_key.to_owned());
        for d in &all_diags {
            self.emit(McpEvent::Diagnostic {
                target: scope_target.clone(),
                diagnostic: d.clone(),
            });
        }
        for ev in status_events {
            self.emit(ev);
        }
        self.sync_sessions(&session_ids).await;
        Ok(all_diags)
    }

    pub(crate) async fn close_scope(self: &Arc<Self>, scope_key: &str) {
        let (to_close, orphaned_sessions) = {
            let mut state = self.lock_state();
            if state.scopes.shift_remove(scope_key).is_none() {
                return;
            }
            let mut orphaned = Vec::new();
            for (sid, attached) in &mut state.sessions {
                if attached.scope_key.as_deref() == Some(scope_key) {
                    attached.scope_key = None;
                    orphaned.push(sid.clone());
                }
            }
            let scope_conns = state.remove_connections(|c| c.owner_scope() == Some(scope_key));
            let evicted = evict_orphaned_connections(&mut state);
            state.prune_stale_locks();
            let mut conns = scope_conns;
            conns.extend(evicted);
            (conns, orphaned)
        };

        if !to_close.is_empty() {
            join_all(to_close.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
        for sid in orphaned_sessions {
            let _ = self.reconcile_session(&sid, Vec::new()).await;
        }
    }

    /// Synchronous best-effort scope teardown used only when `McpScope` drops outside a Tokio
    /// runtime.
    pub(crate) fn close_scope_sync(&self, scope_key: &str) {
        let conns = {
            let mut state = self.lock_state();
            if state.scopes.shift_remove(scope_key).is_none() {
                return;
            }
            for attached in state.sessions.values_mut() {
                if attached.scope_key.as_deref() == Some(scope_key) {
                    attached.scope_key = None;
                }
            }
            let mut conns = state.remove_connections(|c| c.owner_scope() == Some(scope_key));
            conns.extend(evict_orphaned_connections(&mut state));
            state.prune_stale_locks();
            conns
        };
        for conn in conns {
            conn.conn_cancel.cancel();
        }
    }

    /// Updates `overrides` on an already-attached session in place and reconciles live without
    /// re-reading `.mcp.json`, rebuilding `static_section`, or restarting its watcher.
    pub(crate) async fn set_session_overrides(
        self: &Arc<Self>,
        session_id: &str,
        overrides: SessionMcpOverrides,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        {
            let mut state = self.lock_state();
            let attached = state
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| Error::SessionNotAttached(session_id.to_owned()))?;
            attached.overrides = overrides;
        }
        self.reconcile_session(session_id, Vec::new()).await
    }

    /// Re-discovers `.mcp.json` / `mcp.json` on disk for an attached session (or delegates to its
    /// owning scope when attached via [`crate::McpScope`]).
    pub(crate) async fn reload_session_project(
        self: &Arc<Self>,
        session_id: &str,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        let target_info = {
            let state = self.lock_state();
            let attached = state
                .sessions
                .get(session_id)
                .ok_or_else(|| Error::SessionNotAttached(session_id.to_owned()))?;
            (
                attached.scope_key.clone(),
                attached.cwd.clone(),
                attached.access,
                attached.allow_project_mcp,
            )
        };
        if let Some(scope_key) = target_info.0 {
            return self.reload_scope_project(&scope_key, None, None).await;
        }

        let (_, cwd, access, allow_project_mcp) = target_info;
        let discovery = tokio::task::spawn_blocking(move || {
            discover_project_mcp(&cwd, access, allow_project_mcp)
        })
        .await?;

        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }

        let project_source = discovery.path.clone().map(McpServerSource::Project);
        {
            let mut state = self.lock_state();
            let attached = state
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| Error::SessionNotAttached(session_id.to_owned()))?;
            attached.project_config = discovery.config;
            attached.project_source = project_source;
            attached.untrusted_servers = discovery.untrusted_servers;
            attached.resolved_env_cache = None;
        }
        self.reconcile_session(session_id, discovery.diagnostics)
            .await
    }

    async fn reconcile_session(
        self: &Arc<Self>,
        session_id: &str,
        extra_diags: Vec<McpDiagnostic>,
    ) -> Result<Vec<McpDiagnostic>, Error> {
        let (snap, warm_parent) = {
            let state = self.lock_state();
            let attached = state
                .sessions
                .get(session_id)
                .ok_or_else(|| Error::SessionNotAttached(session_id.to_owned()))?;
            let sc = attached
                .scope_key
                .as_deref()
                .and_then(|k| state.scopes.get(k));
            let (layers, session_enabled) = collect_layers(
                &state.sources,
                sc,
                Some((attached.project_source.as_ref(), &attached.project_config)),
                Some(session_id),
                Some(&attached.overrides),
            );
            let (project_source, untrusted_servers, warm) = match sc {
                Some(sc) => (
                    sc.project_source.clone(),
                    sc.untrusted_servers.clone(),
                    sc.records.clone(),
                ),
                None => (
                    attached.project_source.clone(),
                    attached.untrusted_servers.clone(),
                    state.global_records.clone(),
                ),
            };
            (
                SessionRebuildSnapshot {
                    sid: session_id.to_owned(),
                    scope_key: attached.scope_key.clone(),
                    layers,
                    session_enabled,
                    prev_records: attached.records.clone(),
                    project_source,
                    untrusted_servers,
                },
                warm,
            )
        };

        let cache = self.cache.clone();
        let (new_rec, changed, merge_diags, schema_diags) =
            tokio::task::spawn_blocking(move || {
                let (eff, disabled, merge_diags) = merge_layers(snap.layers, &snap.session_enabled);
                let untrusted_pair = snap
                    .project_source
                    .as_ref()
                    .map(|s| (s, snap.untrusted_servers.as_slice()));
                let (new_rec, schema_diags, changed) = build_records_blocking(
                    &snap.prev_records,
                    Some(&warm_parent),
                    &eff,
                    &disabled,
                    untrusted_pair,
                    cache.as_ref(),
                );
                (new_rec, changed, merge_diags, schema_diags)
            })
            .await?;

        let mut all_diags = extra_diags;
        all_diags.extend(merge_diags);
        all_diags.extend(schema_diags);

        let (to_close, status_events) = {
            let mut state = self.lock_state();
            let mut events = Vec::new();
            if let Some(attached) = state.sessions.get_mut(session_id) {
                events.extend(diff_record_statuses(
                    &McpTarget::Session(session_id.to_owned()),
                    &attached.records,
                    &new_rec,
                ));
                attached.records = new_rec;
                attached.diagnostics = all_diags.iter().map(|d| d.message.clone()).collect();
                if !changed.is_empty() {
                    attached.resolved_env_cache = None;
                    for srv in &changed {
                        attached.skill_readers.retain(|(s, _), _| s != srv);
                    }
                }
            }
            let evicted = evict_orphaned_connections(&mut state);
            state.prune_stale_locks();
            (evicted, events)
        };

        if !to_close.is_empty() {
            join_all(to_close.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
        let target = McpTarget::Session(session_id.to_owned());
        for d in &all_diags {
            self.emit(McpEvent::Diagnostic {
                target: target.clone(),
                diagnostic: d.clone(),
            });
        }
        for ev in status_events {
            self.emit(ev);
        }
        let _ = self.sync_session_layer(session_id).await?;
        Ok(all_diags)
    }

    /// Attaches `session` to this manager (optionally inside `scope_key`): discovers `.mcp.json`
    /// off-lock when unscoped, loads disk cache (<50ms, no stdio spawns), installs `"mcp"` layer,
    /// and watches for `Closed`.
    pub(crate) async fn attach_session(
        self: &Arc<Self>,
        session: &Arc<Session>,
        scope_key: Option<&str>,
        overrides: SessionMcpOverrides,
    ) -> Result<Vec<Diagnostic>, Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }

        let session_id = session.id().to_owned();
        let cwd = session.cwd().to_path_buf();
        let access = session.config().access;
        let allow_project_mcp = session.config().settings.project.files.mcp;

        let (
            layers,
            session_enabled,
            warm_parent,
            project_config,
            project_source,
            untrusted_servers,
            discovery_diags,
        ) = if let Some(key) = scope_key {
            let state = self.lock_state();
            let scope = state
                .scopes
                .get(key)
                .ok_or_else(|| Error::ScopeNotFound(key.to_owned()))?;
            let (layers, session_enabled) = collect_layers(
                &state.sources,
                Some(scope),
                None,
                Some(&session_id),
                Some(&overrides),
            );
            (
                layers,
                session_enabled,
                scope.records.clone(),
                McpConfig::default(),
                scope.project_source.clone(),
                scope.untrusted_servers.clone(),
                scope.diagnostics.clone(),
            )
        } else {
            let cwd_for_discover = cwd.clone();
            let discovery = tokio::task::spawn_blocking(move || {
                discover_project_mcp(&cwd_for_discover, access, allow_project_mcp)
            })
            .await?;

            if self.shutdown_token.is_cancelled() {
                return Err(Error::ShutDown);
            }

            let project_source = discovery.path.clone().map(McpServerSource::Project);
            let (layers, session_enabled, warm_global) = {
                let state = self.lock_state();
                let (layers, session_enabled) = collect_layers(
                    &state.sources,
                    None,
                    Some((project_source.as_ref(), &discovery.config)),
                    Some(&session_id),
                    Some(&overrides),
                );
                (layers, session_enabled, state.global_records.clone())
            };
            (
                layers,
                session_enabled,
                warm_global,
                discovery.config,
                project_source,
                discovery.untrusted_servers,
                discovery.diagnostics,
            )
        };

        let target = McpTarget::Session(session_id.clone());
        let mut session_diag_strings: Vec<String> =
            discovery_diags.iter().map(|d| d.message.clone()).collect();

        let (effective, disabled_by, merge_diags) = merge_layers(layers, &session_enabled);

        for d in &merge_diags {
            session_diag_strings.push(d.message.clone());
            self.emit(McpEvent::Diagnostic {
                target: target.clone(),
                diagnostic: d.clone(),
            });
        }
        if scope_key.is_none() {
            for d in &discovery_diags {
                self.emit(McpEvent::Diagnostic {
                    target: target.clone(),
                    diagnostic: d.clone(),
                });
            }
        }

        let cache = self.cache.clone();
        let proj_src_clone = project_source.clone();
        let untrusted_clone = untrusted_servers.clone();
        let (records, schema_diags, _) = tokio::task::spawn_blocking(move || {
            let empty_prev = IndexMap::new();
            let untrusted_pair = proj_src_clone
                .as_ref()
                .map(|s| (s, untrusted_clone.as_slice()));
            build_records_blocking(
                &empty_prev,
                Some(&warm_parent),
                &effective,
                &disabled_by,
                untrusted_pair,
                cache.as_ref(),
            )
        })
        .await?;

        for d in schema_diags {
            session_diag_strings.push(d.message.clone());
            self.emit(McpEvent::Diagnostic {
                target: target.clone(),
                diagnostic: d,
            });
        }

        // Emit Untrusted status events so host UIs can offer a "Trust" action for this session.
        for rec in records.values() {
            if rec.phase == McpServerPhase::Untrusted {
                self.emit(McpEvent::ServerStatusChanged {
                    target: target.clone(),
                    status: rec.status(),
                });
            }
        }

        // Build the static `"mcp"` section ONCE for this session (prompt-cache safe!).
        let static_section = build_static_mcp_section(&records);
        let known_hidden_groups: HashSet<String> = records
            .iter()
            .filter_map(|(name, rec)| {
                rec.configured
                    .as_ref()
                    .filter(|c| c.config.exposure == Exposure::Hidden)
                    .map(|_| name.clone())
            })
            .collect();

        let evicted = {
            let mut state = self.lock_state();
            if self.shutdown_token.is_cancelled() {
                return Err(Error::ShutDown);
            }
            if let Some(key) = scope_key
                && !state.scopes.contains_key(key)
            {
                return Err(Error::ScopeNotFound(key.to_owned()));
            }
            // Dropping any prior `AttachedSession` aborts its `watcher_task`.
            let replaced = state.sessions.shift_remove(&session_id).is_some();
            state.sessions.insert(
                session_id.clone(),
                AttachedSession {
                    session: Arc::downgrade(session),
                    scope_key: scope_key.map(str::to_owned),
                    cwd,
                    access,
                    allow_project_mcp,
                    overrides,
                    project_config,
                    project_source: if scope_key.is_some() {
                        None
                    } else {
                        project_source
                    },
                    untrusted_servers: if scope_key.is_some() {
                        Vec::new()
                    } else {
                        untrusted_servers
                    },
                    records,
                    resolved_env_cache: None,
                    known_hidden_groups,
                    skill_readers: HashMap::new(),
                    diagnostics: session_diag_strings,
                    static_section,
                    watcher_task: None,
                },
            );
            if replaced {
                evict_orphaned_connections(&mut state)
            } else {
                Vec::new()
            }
        };

        if !evicted.is_empty() {
            join_all(evicted.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }

        // Install the `"mcp"` composition layer onto the session.
        let layer_diags = self.sync_session_layer(&session_id).await?;

        // Subscribe to `SessionEvent::Closed` so per-session connections clean up promptly.
        let mut rx = session.subscribe();
        let weak = Arc::downgrade(self);
        let sid = session_id.clone();
        let watcher = tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(ev) if matches!(*ev, SessionEvent::Closed) => break,
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                }
            }
            if let Some(mgr) = weak.upgrade() {
                // `abort_watcher = false`: never abort the currently running watcher task!
                mgr.detach_session(&sid, false).await;
            }
        });
        if let Some(attached) = self.lock_state().sessions.get_mut(&session_id) {
            attached.watcher_task = Some(watcher);
        } else {
            watcher.abort();
        }

        Ok(layer_diags)
    }

    pub(crate) async fn detach_session(&self, session_id: &str, abort_watcher: bool) {
        let (session_weak, watcher, to_close) = {
            let mut state = self.lock_state();
            let mut attached = state.sessions.shift_remove(session_id);
            let session_weak = attached.as_ref().map(|a| a.session.clone());
            // Always take `watcher_task` out before dropping `attached` so `AttachedSession::drop`
            // never aborts the watcher when `detach_session` is called from inside the watcher.
            let watcher = attached.as_mut().and_then(|a| a.watcher_task.take());
            let conns = state.remove_connections(|c| c.owner_session() == Some(session_id));
            state.prune_stale_locks();
            (session_weak, watcher, conns)
        };
        if abort_watcher && let Some(task) = watcher {
            task.abort();
        }
        if !to_close.is_empty() {
            join_all(to_close.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
        if let Some(session) = session_weak.and_then(|w| w.upgrade()) {
            let _ = session.remove_layer("mcp").await;
        }
    }

    /// Rebuilds and installs the `"mcp"` `Registrations` layer on one attached session,
    /// preserving its initial `static_section` so prompt caches stay intact.
    pub(crate) async fn sync_session_layer(
        self: &Arc<Self>,
        session_id: &str,
    ) -> Result<Vec<Diagnostic>, Error> {
        let weak_mgr = Arc::downgrade(self);
        let session_arc: Arc<str> = Arc::from(session_id);
        let (session, registrations, newly_added_hidden) = {
            let mut state = self.lock_state();
            let Some(attached) = state.sessions.get_mut(session_id) else {
                return Ok(Vec::new());
            };
            let Some(session) = attached.session.upgrade() else {
                return Ok(Vec::new());
            };

            let mut registrations = Registrations::default();
            if let Some(section) = attached.static_section.clone() {
                registrations.sections.push(("mcp".into(), Some(section)));
            }

            let mut has_enabled = false;
            let mut current_hidden_groups: HashSet<String> = HashSet::new();

            let AttachedSession {
                records,
                skill_readers,
                ..
            } = attached;

            for (server_name, record) in records.iter() {
                let Some(cfg) = &record.configured else {
                    continue;
                };
                if !record.is_active() {
                    continue;
                }
                has_enabled = true;
                if cfg.config.exposure == Exposure::Hidden {
                    current_hidden_groups.insert(server_name.clone());
                }

                let exec_mode = if cfg.config.parallel_tool_calls {
                    ExecutionMode::Parallel
                } else {
                    ExecutionMode::Sequential
                };
                let timeout = cfg.config.effective_timeout_ms().map(Duration::from_millis);
                registrations.tools.extend(build_host_tools(
                    server_name,
                    &session_arc,
                    &record.normalized_tools,
                    exec_mode,
                    timeout,
                    &weak_mgr,
                ));
                if let Some(catalog) = &record.catalog {
                    if !catalog.prompts.is_empty() {
                        registrations.commands.extend(build_prompt_commands(
                            server_name,
                            &catalog.prompts,
                            &weak_mgr,
                        ));
                    }
                    if !catalog.skills.is_empty() {
                        registrations.definitions.skills.extend(build_mcp_skills(
                            weak_mgr.clone(),
                            &session_arc,
                            server_name,
                            &catalog.skills,
                            skill_readers,
                        ));
                    }
                }
            }

            if has_enabled {
                registrations.schemes.push(Arc::new(McpScheme {
                    manager: weak_mgr.clone(),
                    session_id: Arc::clone(&session_arc),
                }));
                registrations
                    .tool_group_loaders
                    .push(Arc::new(McpToolGroupLoader {
                        manager: weak_mgr.clone(),
                        session_id: Arc::clone(&session_arc),
                    }));
            }

            // Detect hidden server groups added post-attach so we can announce them append-only
            // without mutating the static `<mcp>` prompt section.
            let mut newly_added: Vec<String> = current_hidden_groups
                .iter()
                .filter(|g| !attached.known_hidden_groups.contains(*g))
                .cloned()
                .collect();
            newly_added.sort();
            attached.known_hidden_groups = current_hidden_groups;

            (session, registrations, newly_added)
        };

        let diags = session.set_layer("mcp", registrations).await?;
        if !newly_added_hidden.is_empty() {
            let list = newly_added_hidden
                .iter()
                .map(|name| format!("tool://{name}/"))
                .collect::<Vec<_>>()
                .join(", ");
            let _ = session
                .post(HostMessage {
                    custom_type: "mcp_servers".into(),
                    text: format!(
                        "New MCP server(s) available (tools hidden by default): {list}. Read those URLs or call searchTools() to discover their tools."
                    ),
                    display: false,
                    delivery: HostDelivery::Quiet,
                })
                .await;
        }
        Ok(diags)
    }

    pub(super) async fn sync_sessions(self: &Arc<Self>, session_ids: &[String]) {
        if session_ids.is_empty() {
            return;
        }
        let futs = session_ids.iter().map(|sid| {
            let mgr = Arc::clone(self);
            let sid = sid.clone();
            async move {
                if let Err(err) = mgr.sync_session_layer(&sid).await {
                    tracing::warn!(session_id = %sid, %err, "failed to sync MCP layer to session");
                }
            }
        });
        join_all(futs).await;
    }

    #[allow(dead_code)]
    pub(crate) async fn sync_all_sessions(self: &Arc<Self>) {
        let session_ids: Vec<String> = self.lock_state().sessions.keys().cloned().collect();
        self.sync_sessions(&session_ids).await;
    }
}
