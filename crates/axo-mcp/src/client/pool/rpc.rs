//! Catalog discovery, RPC execution, cancellation, progress routing, and `rmcp::ClientHandler`.

use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::future::BoxFuture;
use rmcp::handler::client::ClientHandler;
use rmcp::model::{
    CallToolRequest, CallToolRequestParams, CallToolResult, CancelledNotificationParam,
    ClientCapabilities, ClientConfig, ClientRequest, ErrorCode, GetPromptRequestParams,
    GetPromptResult, GetSkillRequestParams, GetSkillResult, Implementation,
    ProgressNotificationParam, ProgressToken, ReadResourceDirectoryRequestParams,
    ReadResourceDirectoryResult, ReadResourceRequestParams, ReadResourceResult, RequestId,
    ServerResult,
};
use rmcp::service::{
    NotificationContext, Peer, PeerRequestOptions, RoleClient, RunningService, ServiceError,
};
use tokio_util::sync::CancellationToken;

use crate::Error;

use super::super::cache::{CachedCatalog, DiscoveredCatalog};
use super::super::config::{McpProblemKind, McpServerConfig};
use super::super::{McpEvent, McpServerInfo, McpServerPhase, McpServerStatus, McpTarget};
use super::ManagerInner;
use super::session::{cache_key_for, normalize_filtered_tools};
use super::state::{
    ConfiguredServer, LiveConnection, ManagedConnection, PhaseUpdate, PoolPartition, ServerRecord,
    TargetRef,
};

/// Default timeout for metadata/resource/prompt/skill RPCs when the server disables tool timeouts.
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);
/// Upper bound on sending a best-effort `notifications/cancelled` notification.
const CANCEL_NOTIFY_TIMEOUT: Duration = Duration::from_millis(500);

async fn optional_cancel(cancel: Option<&CancellationToken>) {
    match cancel {
        Some(tok) => tok.cancelled().await,
        None => std::future::pending().await,
    }
}

async fn maybe_timeout<T>(
    dur: Option<Duration>,
    fut: impl Future<Output = T>,
) -> Result<T, tokio::time::error::Elapsed> {
    match dur {
        Some(d) => tokio::time::timeout(d, fut).await,
        None => Ok(fut.await),
    }
}

async fn send_best_effort_cancel(peer: &Peer<RoleClient>, request_id: RequestId, reason: &str) {
    let _ = tokio::time::timeout(
        CANCEL_NOTIFY_TIMEOUT,
        peer.notify_cancelled(CancelledNotificationParam::new(
            Some(request_id),
            Some(reason.into()),
        )),
    )
    .await;
}

async fn fetch_if<T, F>(enabled: bool, fut: F) -> Option<Result<Vec<T>, ServiceError>>
where
    F: Future<Output = Result<Vec<T>, ServiceError>>,
{
    if enabled { Some(fut.await) } else { None }
}

fn unwrap_list<T>(
    opt: Option<Result<Vec<T>, ServiceError>>,
    required: bool,
    on_err: &dyn Fn(ServiceError, bool) -> Result<(), Error>,
) -> Result<Vec<T>, Error> {
    match opt {
        Some(Ok(list)) => Ok(list),
        Some(Err(err)) => {
            on_err(err, required)?;
            Ok(Vec::new())
        }
        None => Ok(Vec::new()),
    }
}

fn collect_used_tool_names<'a>(
    records: impl Iterator<Item = &'a ServerRecord>,
    exclude_server: &str,
    out: &mut HashSet<String>,
) {
    for rec in records {
        if rec.name != exclude_server {
            for t in rec.normalized_tools.iter() {
                out.insert(t.normalized_name.clone());
            }
        }
    }
}

fn format_service_error(server_name: &str, err: &ServiceError) -> String {
    if err.is_authorization_required() || err.auth_challenge().is_some() {
        return format!(
            "MCP server '{server_name}' requires sign-in or additional permissions ({err}). Ask the user to sign in via the host MCP settings."
        );
    }
    format!("MCP server '{server_name}' error: {err}")
}

struct ProgressSinkGuard {
    manager: Weak<ManagerInner>,
    sink_key: (u64, ProgressToken),
}

impl Drop for ProgressSinkGuard {
    fn drop(&mut self) {
        if let Some(mgr) = self.manager.upgrade() {
            mgr.lock_state().progress_sinks.remove(&self.sink_key);
        }
    }
}

/// `rmcp::ClientHandler` for one MCP server connection.
#[derive(Clone)]
pub(crate) struct McpClientHandler {
    handler_id: u64,
    client_name: String,
    client_version: String,
    server_name: String,
    manager: Weak<ManagerInner>,
}

impl McpClientHandler {
    fn trigger_refresh(&self) {
        let Some(mgr) = self.manager.upgrade() else {
            return;
        };
        let handler_id = self.handler_id;
        tokio::spawn(async move {
            mgr.refresh_connection(handler_id).await;
        });
    }
}

impl ClientHandler for McpClientHandler {
    fn get_info(&self) -> ClientConfig {
        ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new(&self.client_name, &self.client_version),
        )
    }

    async fn on_progress(
        &self,
        params: ProgressNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        let Some(mgr) = self.manager.upgrade() else {
            return;
        };
        let msg = match (&params.message, params.total) {
            (Some(m), Some(t)) => {
                format!("MCP {}: {m} ({}/{t})", self.server_name, params.progress)
            }
            (Some(m), None) => format!("MCP {}: {m}", self.server_name),
            (None, Some(t)) => format!("MCP {}: {}/{t}", self.server_name, params.progress),
            (None, None) => format!("MCP {}: progress {}", self.server_name, params.progress),
        };
        let key = (self.handler_id, params.progress_token);
        let sink = {
            let state = mgr.lock_state();
            for conn in state.connections.values() {
                if conn.handler_id == self.handler_id {
                    conn.touch();
                    break;
                }
            }
            if let Some(s) = state.progress_sinks.get(&key) {
                Some(s.clone())
            } else {
                // Fallback for legacy servers that rewrite/omit the requested progressToken,
                // only when unambiguous (exactly one active call on this connection).
                let mut matching = state
                    .progress_sinks
                    .iter()
                    .filter(|((hid, _), _)| *hid == self.handler_id);
                match (matching.next(), matching.next()) {
                    (Some((_, s)), None) => Some(s.clone()),
                    _ => None,
                }
            }
        };
        if let Some(sink) = sink {
            sink.send(axo_agent::ToolUpdate {
                content: vec![axo_ai::UserBlock::Text { text: msg }],
                details: None,
            });
        }
    }

    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.trigger_refresh();
    }

    async fn on_resource_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.trigger_refresh();
    }

    async fn on_prompt_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.trigger_refresh();
    }
}

impl ManagerInner {
    pub(super) fn make_handler(
        self: &Arc<Self>,
        handler_id: u64,
        server_name: &str,
    ) -> McpClientHandler {
        McpClientHandler {
            handler_id,
            client_name: self.options.client_name.clone(),
            client_version: self.options.client_version.clone(),
            server_name: server_name.to_owned(),
            manager: Arc::downgrade(self),
        }
    }

    pub(super) async fn race_cancel<F, T>(
        &self,
        fut: F,
        cancel: Option<&CancellationToken>,
    ) -> Result<T, Error>
    where
        F: Future<Output = Result<T, Error>>,
    {
        tokio::select! {
            biased;
            _ = self.shutdown_token.cancelled() => Err(Error::ShutDown),
            _ = optional_cancel(cancel) => Err(Error::Cancelled),
            res = fut => res,
        }
    }

    /// Fetches tools, resources, resource templates, prompts, and SEP-2640 skills concurrently
    /// from a live connection, persists disk cache off-lock, updates matching record(s), and
    /// syncs affected sessions. Preserves any prior cached catalog on auth or transport errors.
    pub(super) async fn fetch_and_update_catalog(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
        configured: &ConfiguredServer,
        managed: &Arc<ManagedConnection>,
    ) -> Result<(), Error> {
        let _in_flight = managed.enter_rpc();
        let digest = configured.config_digest.as_str();
        let rpc_timeout = configured
            .config
            .effective_timeout_ms()
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_RPC_TIMEOUT);

        let guard = managed.conn.read().await;
        let Some(live) = guard.as_ref() else {
            return Err(Error::Transport(format!(
                "server '{server_name}' is not connected"
            )));
        };
        let Some(service) = live.service() else {
            return Err(Error::Transport(format!(
                "server '{server_name}' service closed"
            )));
        };

        let peer_info = service.peer_info();
        let protocol_version = live.protocol_version().as_str().to_owned();
        let server_info = peer_info
            .as_ref()
            .and_then(|i| i.server_info.as_ref())
            .map(McpServerInfo::from_implementation);
        let instructions = peer_info.as_ref().and_then(|i| i.instructions.clone());
        let caps = peer_info.as_ref().map(|i| i.capabilities.clone());
        let has_explicit_caps = caps.is_some();
        let supports_tools = caps.as_ref().is_none_or(|c| c.tools.is_some());
        let supports_resources = caps.as_ref().is_some_and(|c| c.resources.is_some());
        let supports_prompts = caps.as_ref().is_some_and(|c| c.prompts.is_some());
        let supports_skills = caps.as_ref().is_some_and(|c| c.supports_skills());

        let fetch_all = async {
            tokio::join!(
                fetch_if(supports_tools, service.list_all_tools()),
                fetch_if(supports_resources, service.list_all_resources()),
                fetch_if(supports_resources, service.list_all_resource_templates()),
                fetch_if(supports_prompts, service.list_all_prompts()),
                fetch_if(supports_skills, service.list_all_skills()),
            )
        };

        let fetched = tokio::select! {
            biased;
            _ = self.shutdown_token.cancelled() => {
                drop(guard);
                return Err(Error::ShutDown);
            }
            _ = managed.conn_cancel.cancelled() => {
                drop(guard);
                return Err(Error::Transport(format!("server '{server_name}' disconnected")));
            }
            timed = tokio::time::timeout(rpc_timeout, fetch_all) => match timed {
                Ok(res) => res,
                Err(_) => {
                    drop(guard);
                    let err = Error::Transport(format!(
                        "MCP catalog fetch on '{server_name}' timed out after {}s",
                        rpc_timeout.as_secs()
                    ));
                    self.update_server_phase(PhaseUpdate::error(
                        target,
                        server_name,
                        Some(digest),
                        McpProblemKind::Transport,
                        err.to_string(),
                    ));
                    return Err(err);
                }
            }
        };

        let stderr_lines = live.stderr_lines();
        drop(guard);

        let (tools_opt, resources_opt, templates_opt, prompts_opt, skills_opt) = fetched;

        let handle_list_err = |err: ServiceError, required: bool| -> Result<(), Error> {
            if err.is_authorization_required() || err.auth_challenge().is_some() {
                self.handle_service_error(target, server_name, Some(digest), &err);
                return Err(Error::Auth(format_service_error(server_name, &err)));
            }
            let is_method_not_found = matches!(
                &err,
                ServiceError::McpError(e) if e.code == ErrorCode::METHOD_NOT_FOUND
            );
            if required && !(is_method_not_found && !has_explicit_caps) {
                self.update_server_phase(PhaseUpdate::error(
                    target,
                    server_name,
                    Some(digest),
                    McpProblemKind::Transport,
                    err.to_string(),
                ));
                return Err(Error::Transport(format_service_error(server_name, &err)));
            }
            if !is_method_not_found
                && matches!(
                    err,
                    ServiceError::TransportClosed | ServiceError::TransportSend(_)
                )
            {
                self.update_server_phase(PhaseUpdate::error(
                    target,
                    server_name,
                    Some(digest),
                    McpProblemKind::Transport,
                    err.to_string(),
                ));
                return Err(Error::Transport(format_service_error(server_name, &err)));
            }
            tracing::debug!(server = %server_name, %err, "optional MCP list RPC failed");
            Ok(())
        };

        let tools_res = unwrap_list(tools_opt, true, &handle_list_err)?;
        let resources_res = unwrap_list(resources_opt, false, &handle_list_err)?;
        let templates_res = unwrap_list(templates_opt, false, &handle_list_err)?;
        let prompts_res = unwrap_list(prompts_opt, false, &handle_list_err)?;
        let skills_res = unwrap_list(skills_opt, false, &handle_list_err)?;

        let catalog = Arc::new(CachedCatalog::from_discovered(DiscoveredCatalog {
            negotiated_protocol: Some(protocol_version.clone()),
            server_info,
            instructions,
            supports_resources,
            tools: tools_res,
            resources: resources_res,
            resource_templates: templates_res,
            prompts: prompts_res,
            skills: skills_res,
        }));

        if let Some(cache) = &self.cache {
            cache.save_async(
                cache_key_for(server_name, &configured.config),
                Arc::clone(&catalog),
            );
        }

        // Collect existing normalized tool names in the target scope(s) off-lock before
        // running JSON Schema compilation on `spawn_blocking`.
        let (
            target_scopes,
            target_sessions,
            catalog_only_sessions,
            update_global,
            scope_used_names,
        ) = {
            let state = self.lock_state();
            let mut target_scopes = Vec::new();
            let mut target_sessions = Vec::new();
            let mut catalog_only_sessions = Vec::new();
            let mut used = HashSet::new();

            let matches_bound_conn = |rec: &ServerRecord| -> bool {
                rec.matches_digest(digest)
                    && (managed.partition == PoolPartition::ContextFreeHttp
                        || rec.active_conn_key.as_deref() == Some(managed.key.as_str()))
            };

            let update_global = state.global_records.get(server_name).is_some_and(|r| {
                r.matches_digest(digest)
                    && (matches!(target, TargetRef::Global)
                        || (managed.is_pooled() && matches_bound_conn(r)))
            });

            if update_global {
                collect_used_tool_names(state.global_records.values(), server_name, &mut used);
            }
            if managed.is_pooled() {
                for (key, scope) in &state.scopes {
                    if scope.records.get(server_name).is_some_and(|r| {
                        r.matches_digest(digest)
                            && (target.matches_scope(key) || matches_bound_conn(r))
                    }) {
                        target_scopes.push(key.clone());
                        collect_used_tool_names(scope.records.values(), server_name, &mut used);
                    }
                }
                for (sid, attached) in &state.sessions {
                    if attached.records.get(server_name).is_some_and(|r| {
                        r.matches_digest(digest)
                            && (target == TargetRef::Session(sid.as_str()) || matches_bound_conn(r))
                    }) {
                        target_sessions.push(sid.clone());
                        collect_used_tool_names(attached.records.values(), server_name, &mut used);
                    }
                }
            } else {
                match target {
                    TargetRef::Scope { key, id } => {
                        if let Some(scope) = state.scope_matching(key, id)
                            && scope
                                .records
                                .get(server_name)
                                .is_some_and(|r| r.matches_digest(digest))
                        {
                            target_scopes.push(key.to_owned());
                            collect_used_tool_names(scope.records.values(), server_name, &mut used);
                        }
                        // Propagate catalog/auth updates to attached sessions sharing this scope
                        // and digest without sharing the non-pooled `active_conn_key`.
                        for (sid, attached) in &state.sessions {
                            if attached.scope_key.as_deref() == Some(key)
                                && attached
                                    .records
                                    .get(server_name)
                                    .is_some_and(|r| r.matches_digest(digest))
                            {
                                catalog_only_sessions.push(sid.clone());
                                collect_used_tool_names(
                                    attached.records.values(),
                                    server_name,
                                    &mut used,
                                );
                            }
                        }
                    }
                    TargetRef::Session(sid) => {
                        if let Some(attached) = state.sessions.get(sid)
                            && attached
                                .records
                                .get(server_name)
                                .is_some_and(|r| r.matches_digest(digest))
                        {
                            target_sessions.push(sid.to_owned());
                            collect_used_tool_names(
                                attached.records.values(),
                                server_name,
                                &mut used,
                            );
                        }
                    }
                    TargetRef::Global => {}
                }
            }
            (
                target_scopes,
                target_sessions,
                catalog_only_sessions,
                update_global,
                used,
            )
        };

        let srv_owned = server_name.to_owned();
        let cfg_clone = configured.config.clone();
        let cat_for_norm = Arc::clone(&catalog);
        let mut used_for_norm = scope_used_names;
        let (norm_tools, schema_diags) = tokio::task::spawn_blocking(move || {
            normalize_filtered_tools(
                &srv_owned,
                &cfg_clone,
                &cat_for_norm.tools,
                &mut used_for_norm,
            )
        })
        .await?;

        let norm_tools: Arc<[Arc<super::super::naming::NormalizedTool>]> = Arc::from(norm_tools);
        let tool_count = norm_tools.len();
        let mut emitted_statuses: Vec<(McpTarget, McpServerStatus)> = Vec::new();

        {
            let mut state = self.lock_state();
            let apply_catalog = |record: &mut ServerRecord| {
                record.phase = McpServerPhase::Ready;
                record.protocol_version = Some(protocol_version.clone());
                record.catalog = Some(Arc::clone(&catalog));
                record.pooled = managed.is_pooled();
                record.active_conn_key = Some(managed.key.clone());
                record.required_scope = None;
                record.last_www_authenticate = None;
                record.problem = None;
                record.last_stderr = stderr_lines.clone();
                record.normalized_tools = Arc::clone(&norm_tools);
                record.layer_synced = false;
            };
            let apply_catalog_only = |record: &mut ServerRecord| {
                record.protocol_version = Some(protocol_version.clone());
                record.catalog = Some(Arc::clone(&catalog));
                record.required_scope = None;
                record.last_www_authenticate = None;
                record.problem = None;
                record.last_stderr = stderr_lines.clone();
                record.normalized_tools = Arc::clone(&norm_tools);
                record.layer_synced = false;
                if record.active_conn_key.is_none() {
                    record.phase = McpServerPhase::Cached;
                }
            };

            if update_global
                && let Some(rec) = state.global_records.get_mut(server_name)
                && rec.matches_digest(digest)
            {
                apply_catalog(rec);
                emitted_statuses.push((McpTarget::Global, rec.status()));
            }
            for key in &target_scopes {
                if let Some(scope) = state.scopes.get_mut(key)
                    && let Some(rec) = scope.records.get_mut(server_name)
                    && rec.matches_digest(digest)
                {
                    apply_catalog(rec);
                    emitted_statuses.push((McpTarget::Scope(key.clone()), rec.status()));
                }
            }
            for sid in &target_sessions {
                if let Some(attached) = state.sessions.get_mut(sid) {
                    // Invalidate cached SEP-2640 skill manifests whenever the catalog refreshes.
                    attached.skill_readers.retain(|(s, _), _| s != server_name);
                    if let Some(rec) = attached.records.get_mut(server_name)
                        && rec.matches_digest(digest)
                    {
                        apply_catalog(rec);
                        emitted_statuses.push((McpTarget::Session(sid.clone()), rec.status()));
                    }
                }
            }
            for sid in &catalog_only_sessions {
                if let Some(attached) = state.sessions.get_mut(sid) {
                    attached.skill_readers.retain(|(s, _), _| s != server_name);
                    if let Some(rec) = attached.records.get_mut(server_name)
                        && rec.matches_digest(digest)
                    {
                        apply_catalog_only(rec);
                        emitted_statuses.push((McpTarget::Session(sid.clone()), rec.status()));
                    }
                }
            }
        }

        if !emitted_statuses.is_empty() {
            let primary_target = target.into_target();
            for d in schema_diags {
                self.emit(McpEvent::Diagnostic {
                    target: primary_target.clone(),
                    diagnostic: d,
                });
            }
            for (ev_target, status) in &emitted_statuses {
                self.emit(McpEvent::ServerStatusChanged {
                    target: ev_target.clone(),
                    status: status.clone(),
                });
                self.emit(McpEvent::ToolsUpdated {
                    target: ev_target.clone(),
                    server: server_name.to_owned(),
                    tool_count,
                });
            }
        }

        let mut all_sync_sessions = target_sessions;
        for sid in catalog_only_sessions {
            if !all_sync_sessions.contains(&sid) {
                all_sync_sessions.push(sid);
            }
        }
        self.sync_sessions(&all_sync_sessions).await;
        Ok(())
    }

    /// Shared RPC wrapper handling lazy connect, in-flight accounting, `conn_cancel` /
    /// `shutdown_token` / caller cancellation, bounded timeout, and error classification.
    async fn run_rpc<T, F>(
        self: &Arc<Self>,
        session_id: &str,
        server_name: &str,
        cancel: Option<&CancellationToken>,
        invoke: F,
    ) -> Result<T, String>
    where
        F: for<'a> FnOnce(
            &'a RunningService<RoleClient, McpClientHandler>,
        ) -> BoxFuture<'a, Result<T, ServiceError>>,
    {
        let target = TargetRef::Session(session_id);
        let timeout = {
            let state = self.lock_state();
            state
                .record(target, server_name)
                .and_then(|r| r.configured.as_ref())
                .and_then(|c| McpServerConfig::effective_timeout_ms(&c.config))
                .map(Duration::from_millis)
                .unwrap_or(DEFAULT_RPC_TIMEOUT)
        };
        let (managed, _) = self
            .ensure_connected(target, server_name, cancel)
            .await
            .map_err(|err| err.to_string())?;
        let _in_flight = managed.enter_rpc();

        let guard = managed.conn.read().await;
        let Some(service) = guard.as_ref().and_then(LiveConnection::service) else {
            return Err(format!("MCP server '{server_name}' disconnected"));
        };
        let digest = managed.config_digest.clone();
        let rpc_fut = invoke(service);

        let outcome = tokio::select! {
            biased;
            _ = self.shutdown_token.cancelled() => return Err("MCP manager shut down".into()),
            _ = managed.conn_cancel.cancelled() => {
                return Err(format!("MCP server '{server_name}' disconnected"));
            }
            _ = optional_cancel(cancel) => return Err("Cancelled".into()),
            res = maybe_timeout(Some(timeout), rpc_fut) => match res {
                Ok(inner) => inner,
                Err(_) => {
                    return Err(format!(
                        "MCP request on '{server_name}' timed out after {}s",
                        timeout.as_secs()
                    ));
                }
            }
        };

        drop(guard);

        outcome.map_err(|err| {
            self.handle_service_error(target, server_name, Some(&digest), &err);
            format_service_error(server_name, &err)
        })
    }

    /// Calls a tool on `server_name` with lazy connect, exact `rmcp` `ProgressToken` routing,
    /// timeout, and bounded best-effort cancellation. Drops `managed.conn.read()` immediately
    /// after cloning `peer` to avoid ABBA deadlocks with `ManagedConnection::close()`.
    pub(crate) async fn call_tool(
        self: &Arc<Self>,
        session_id: &str,
        server_name: &str,
        params: CallToolRequestParams,
        timeout: Option<Duration>,
        cancel: &CancellationToken,
        updates: axo_agent::ToolUpdates,
    ) -> Result<CallToolResult, String> {
        let target = TargetRef::Session(session_id);
        let (managed, _) = self
            .ensure_connected(target, server_name, Some(cancel))
            .await
            .map_err(|err| err.to_string())?;
        let _in_flight = managed.enter_rpc();

        let peer = {
            let guard = managed.conn.read().await;
            let Some(service) = guard.as_ref().and_then(LiveConnection::service) else {
                return Err(format!("MCP server '{server_name}' disconnected"));
            };
            service.peer().clone()
        };
        let digest = managed.config_digest.clone();

        // Use `send_request_with_option` so we get the exact `ProgressToken` assigned by `rmcp`
        // (which overwrites any pre-populated `_meta.progressToken` before writing on the wire).
        let send_res = tokio::select! {
            biased;
            _ = self.shutdown_token.cancelled() => return Err("MCP manager shut down".into()),
            _ = managed.conn_cancel.cancelled() => {
                return Err(format!("MCP server '{server_name}' disconnected"));
            }
            _ = cancel.cancelled() => return Err("Cancelled".into()),
            res = peer.send_request_with_option(
                ClientRequest::CallToolRequest(CallToolRequest::new(params)),
                PeerRequestOptions::no_options(),
            ) => res,
        };
        let handle = send_res.map_err(|err| {
            self.handle_service_error(target, server_name, Some(&digest), &err);
            format_service_error(server_name, &err)
        })?;

        let sink_key = (managed.handler_id, handle.progress_token.clone());
        let request_id = handle.id.clone();
        self.lock_state()
            .progress_sinks
            .insert(sink_key.clone(), updates);
        let _sink_guard = ProgressSinkGuard {
            manager: Arc::downgrade(self),
            sink_key,
        };

        let outcome = tokio::select! {
            biased;
            _ = self.shutdown_token.cancelled() => return Err("MCP manager shut down".into()),
            _ = managed.conn_cancel.cancelled() => {
                return Err(format!("MCP server '{server_name}' disconnected"));
            }
            _ = cancel.cancelled() => {
                send_best_effort_cancel(&peer, request_id, "cancelled").await;
                return Err("Cancelled".into());
            }
            res = maybe_timeout(timeout, handle.await_response()) => match res {
                Ok(inner) => inner,
                Err(_) => {
                    send_best_effort_cancel(&peer, request_id, "timeout").await;
                    let secs = timeout.map_or(0, |d| d.as_secs());
                    return Err(format!(
                        "MCP request on '{server_name}' timed out after {secs}s"
                    ));
                }
            }
        };

        match outcome {
            Ok(ServerResult::CallToolResult(result)) => Ok(result),
            Ok(ServerResult::EmptyResult(_)) => Ok(CallToolResult::success(Vec::new())),
            Ok(_) => Err(format!(
                "MCP server '{server_name}' returned unexpected tool response"
            )),
            Err(err) => {
                self.handle_service_error(target, server_name, Some(&digest), &err);
                Err(format_service_error(server_name, &err))
            }
        }
    }

    /// Reads an MCP resource (`resources/read`) on `server_name`.
    pub(crate) async fn read_resource(
        self: &Arc<Self>,
        session_id: &str,
        server_name: &str,
        uri: &str,
    ) -> Result<ReadResourceResult, String> {
        let params = ReadResourceRequestParams::new(uri);
        self.run_rpc(session_id, server_name, None, move |service| {
            Box::pin(service.read_resource(params))
        })
        .await
    }

    /// Fetches an MCP prompt (`prompts/get`) via `RunningService::get_prompt`.
    pub(crate) async fn get_prompt(
        self: &Arc<Self>,
        session_id: &str,
        server_name: &str,
        params: GetPromptRequestParams,
    ) -> Result<GetPromptResult, String> {
        self.run_rpc(session_id, server_name, None, move |service| {
            Box::pin(service.get_prompt(params))
        })
        .await
    }

    /// Fetches an MCP SEP-2640 skill manifest (`skills/get`).
    pub(crate) async fn get_skill(
        self: &Arc<Self>,
        session_id: &str,
        server_name: &str,
        params: GetSkillRequestParams,
    ) -> Result<GetSkillResult, String> {
        self.run_rpc(session_id, server_name, None, move |service| {
            Box::pin(service.peer().get_skill(params))
        })
        .await
    }

    /// Reads an MCP resource directory (`resources/directory/read`) for dynamic SEP-2640 skills.
    pub(crate) async fn read_resource_directory(
        self: &Arc<Self>,
        session_id: &str,
        server_name: &str,
        params: ReadResourceDirectoryRequestParams,
    ) -> Result<ReadResourceDirectoryResult, String> {
        self.run_rpc(session_id, server_name, None, move |service| {
            Box::pin(service.peer().read_resource_directory(params))
        })
        .await
    }

    fn handle_service_error(
        &self,
        target: TargetRef<'_>,
        server_name: &str,
        digest: Option<&str>,
        err: &ServiceError,
    ) {
        if err.is_authorization_required() || err.auth_challenge().is_some() {
            self.record_auth_required(
                target,
                server_name,
                digest,
                err.auth_challenge().map(str::to_owned),
                err.to_string(),
            );
        }
    }
}
