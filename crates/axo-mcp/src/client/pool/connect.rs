//! Connection establishment, pooling lookup, auth lifecycle, idle reaping, and shutdown.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axo::exec::host::Container;
use axo::{EnvMap, ProjectAccess};
use axo_ai::{LoginInteraction, now_ms};
use futures::future::{BoxFuture, join_all};
use indexmap::IndexMap;
use rmcp::model::{ProtocolVersion, ServerNotification, SubscriptionFilterBuilder};
use tokio_util::sync::CancellationToken;

use crate::Error;

use super::super::auth::{
    InteractiveLoginParams, McpCredentialStore, OAuthBearerProvider,
    extract_scope_from_www_authenticate, run_interactive_login,
};
use super::super::config::{
    McpProblem, McpProblemKind, McpServerConfig, McpTransportConfig, auth_slot_key,
    canonical_url_key, validate_server_config,
};
use super::super::http::{
    AxoStreamableHttpClient, HttpConnectOutcome, ResolvedHttpTarget, connect_http,
    resolve_http_target,
};
use super::super::stdio::{StdioSpawnParams, connect_stdio, stdio_env_digest};
use super::super::{
    McpEvent, McpProbeCapabilities, McpProbeResult, McpServerInfo, McpServerMemory,
    McpServerPhase, McpServerStatus, McpTarget,
};
use super::ManagerInner;
use super::session::cache_key_for;

use super::state::{
    ConfiguredServer, ConnectionScope, LiveConnection, ManagedConnection, ManagerState,
    PhaseUpdate, PoolPartition, ResolvedRecord, ServerRecord, TargetRef,
};

/// Returns `true` when a server's pooled connection key depends on per-target execution context
/// (`cwd`, `ExecEnv`, or `ProjectAccess`): all `stdio` servers depend on `(cwd, env, access)`,
/// and `http` servers depend on `env` whenever their raw URL or headers contain `${...}`.
pub(super) fn config_uses_env_interpolation(config: &McpServerConfig) -> bool {
    match &config.transport {
        McpTransportConfig::Stdio { .. } => true,
        McpTransportConfig::Http { url, headers, .. } => {
            url.contains("${") || headers.values().any(|v| v.contains("${"))
        }
    }
}

/// Short TTL for caching `Session::exec().resolve(...)` results inside one session.
const RESOLVED_ENV_CACHE_TTL: Duration = Duration::from_secs(10);

struct ConnectPlan<'a> {
    target: TargetRef<'a>,
    server_name: &'a str,
    configured: &'a ConfiguredServer,
    session_cwd: &'a Path,
    base_env: &'a Arc<EnvMap>,
    access: ProjectAccess,
    cached_proto: Option<&'a str>,
    connect_timeout: Duration,
    cancel: Option<&'a CancellationToken>,
}

fn record_active_conn_locked(
    state: &mut ManagerState,
    target: TargetRef<'_>,
    server_name: &str,
    digest: &str,
    conn: &Arc<ManagedConnection>,
) {
    let apply = |rec: &mut ServerRecord| {
        if rec.matches_digest(digest) {
            rec.active_conn_key = Some(conn.key.clone());
            rec.pooled = conn.is_pooled();
        }
    };
    if let Some(rec) = state.record_mut(target, server_name) {
        apply(rec);
    }
    // Only broadcast `active_conn_key` across other targets when the pooled key is provably
    // invariant across `(cwd, env, access)` (non-interpolated stateless HTTP). Context-dependent
    // pools (`shared: true` stdio or env-interpolated HTTP) must resolve their own exec context
    // before binding to a pool key.
    if conn.partition == PoolPartition::ContextFreeHttp {
        if let Some(rec) = state.global_records.get_mut(server_name) {
            apply(rec);
        }
        for scope in state.scopes.values_mut() {
            if let Some(rec) = scope.records.get_mut(server_name) {
                apply(rec);
            }
        }
        for attached in state.sessions.values_mut() {
            if let Some(rec) = attached.records.get_mut(server_name) {
                apply(rec);
            }
        }
    }
}

fn lookup_keys(
    server_name: &str,
    configured: &ConfiguredServer,
    target: TargetRef<'_>,
    session_cwd: &Path,
    base_env: &EnvMap,
    access: ProjectAccess,
    allow_private_http: bool,
) -> Vec<String> {
    let digest = &configured.config_digest;
    let mut keys = Vec::new();
    let slot_key = format!("slot:{}|{server_name}|{digest}", target.slot_prefix());
    match &configured.config.transport {
        McpTransportConfig::Stdio { env, .. } => {
            if configured.config.shared == Some(true) {
                let env_dig = stdio_env_digest(base_env, env);
                keys.push(format!(
                    "stdio_pool:{digest}|{}|{env_dig}|{access:?}",
                    session_cwd.display(),
                ));
            } else {
                keys.push(slot_key);
            }
        }
        McpTransportConfig::Http { url, headers, .. } => {
            if configured.config.shared != Some(false)
                && let Ok(http_target) =
                    resolve_http_target(server_name, url, headers, base_env, allow_private_http)
            {
                keys.push(format!(
                    "http_pool:{}|{}|{}|{}|{digest}",
                    canonical_url_key(&http_target.url),
                    http_target.headers_digest,
                    auth_slot_key(&http_target.url),
                    ProtocolVersion::V_2026_07_28.as_str()
                ));
            }
            keys.push(slot_key);
        }
    }
    keys
}

impl ManagerInner {
    /// Ensures a live connection exists for `(target, server_name)` and returns
    /// `(connection, freshly_connected)`.
    pub(crate) fn ensure_connected<'a>(
        self: &'a Arc<Self>,
        target: TargetRef<'a>,
        server_name: &'a str,
        cancel: Option<&'a CancellationToken>,
    ) -> BoxFuture<'a, Result<(Arc<ManagedConnection>, bool), Error>> {
        Box::pin(self.ensure_connected_inner(target, server_name, None, cancel))
    }

    async fn ensure_connected_inner(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
        prefetched: Option<ResolvedRecord>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(Arc<ManagedConnection>, bool), Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(Error::Cancelled);
        }

        // Warm fast path: check `active_conn_key` before resolving `ExecEnv`.
        {
            let fast_conn = {
                let state = self.lock_state();
                if !state.target_exists(target) {
                    return Err(Error::Cancelled);
                }
                state.record(target, server_name).and_then(|r| {
                    let key = r.active_conn_key.as_deref()?;
                    let cfg = r.configured.as_ref()?;
                    let conn = state.connections.get(key)?;
                    (conn.config_digest == cfg.config_digest && !conn.conn_cancel.is_cancelled())
                        .then(|| Arc::clone(conn))
                })
            };
            if let Some(conn) = fast_conn
                && Self::is_connection_alive(&conn).await
            {
                conn.touch();
                return Ok((conn, false));
            }
        }

        let resolved = match prefetched {
            Some(r) => r,
            None => self.get_effective_record(target, server_name)?,
        };
        let configured = resolved.configured;
        let digest = configured.config_digest.as_str();

        // Resolve execution environment & cwd (short-TTL cached on warm sessions/scopes).
        let (session_cwd, base_env, access) = self.resolve_exec_context(target, cancel).await?;

        // Compute deterministic pool/slot lookup keys including `config_digest`.
        let candidate_keys = lookup_keys(
            server_name,
            &configured,
            target,
            &session_cwd,
            &base_env,
            access,
            self.allow_private_http(),
        );

        // Secondary fast path (e.g., pooled connection opened by another session or scope).
        if let Some(conn) = self.find_alive_connection(&candidate_keys).await {
            let mut state = self.lock_state();
            record_active_conn_locked(&mut state, target, server_name, digest, &conn);
            return Ok((conn, false));
        }

        // Single-flight connect lock per primary key so parallel tool calls never double-spawn.
        let lock_key = candidate_keys
            .first()
            .cloned()
            .unwrap_or_else(|| format!("srv:{server_name}|{digest}"));
        let lock = self.lock_state().connect_locks.get_or_insert(&lock_key);
        let _guard = lock.lock().await;

        // Re-check shutdown, target presence, and existing connection after acquiring lock.
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(Error::Cancelled);
        }
        if !self.lock_state().target_exists(target) {
            return Err(Error::Cancelled);
        }

        if let Some(conn) = self.find_alive_connection(&candidate_keys).await {
            let mut state = self.lock_state();
            record_active_conn_locked(&mut state, target, server_name, digest, &conn);
            return Ok((conn, false));
        }

        self.update_server_phase(PhaseUpdate::simple(
            target,
            server_name,
            Some(digest),
            McpServerPhase::Connecting,
        ));

        let plan = ConnectPlan {
            target,
            server_name,
            configured: &configured,
            session_cwd: &session_cwd,
            base_env: &base_env,
            access,
            cached_proto: resolved.protocol_version.as_deref(),
            connect_timeout: self.connect_timeout(),
            cancel,
        };

        let (live, final_key, scope, partition, handler_id) =
            self.establish_transport(&plan).await?;
        let managed = Arc::new(ManagedConnection::new(
            final_key.clone(),
            server_name.to_owned(),
            scope,
            partition,
            &configured,
            handler_id,
            live,
        ));

        // Re-check shutdown & target/config validity, insert connection, and record
        // `active_conn_key` in a single lock acquisition.
        let (aborted_mid_connect, replaced) = {
            let mut state = self.lock_state();
            let still_valid = !self.shutdown_token.is_cancelled()
                && state
                    .record(target, server_name)
                    .is_some_and(|r| r.matches_digest(digest));
            if still_valid {
                let old = state
                    .connections
                    .insert(final_key.clone(), Arc::clone(&managed));
                record_active_conn_locked(&mut state, target, server_name, digest, &managed);
                (false, old)
            } else {
                (true, None)
            }
        };

        if let Some(old) = replaced {
            tokio::spawn(async move {
                old.close().await;
            });
        }

        if aborted_mid_connect {
            managed.close().await;
            return Err(if self.shutdown_token.is_cancelled() {
                Error::ShutDown
            } else {
                Error::Cancelled
            });
        }

        // Discover catalog (tools/resources/prompts/skills) from the newly connected peer.
        if let Err(err) = self
            .fetch_and_update_catalog(target, server_name, &configured, &managed)
            .await
        {
            if matches!(err, Error::Auth(_)) {
                let removed = self.lock_state().remove_connections(|c| c.key == final_key);
                if !removed.is_empty() {
                    join_all(removed.into_iter().map(|conn| async move {
                        conn.close().await;
                    }))
                    .await;
                }
            }
            return Err(err);
        }

        // Start `subscriptions/listen` background loop for `2026-07-28` servers advertising
        // listChanged.
        self.maybe_start_subscription_listener(&managed).await;

        Ok((managed, true))
    }

    fn record_connect_error(&self, plan: &ConnectPlan<'_>, kind: McpProblemKind, err: &Error) {
        if !matches!(err, Error::ShutDown | Error::Cancelled) {
            self.update_server_phase(PhaseUpdate::error(
                plan.target,
                plan.server_name,
                Some(&plan.configured.config_digest),
                kind,
                err.to_string(),
            ));
        }
    }

    async fn establish_transport(
        self: &Arc<Self>,
        plan: &ConnectPlan<'_>,
    ) -> Result<(LiveConnection, String, ConnectionScope, PoolPartition, u64), Error> {
        let handler_id = self.next_handler_id();
        let digest = &plan.configured.config_digest;
        let slot_scope = || plan.target.connection_scope();
        let slot_key = || {
            format!(
                "slot:{}|{}|{digest}",
                plan.target.slot_prefix(),
                plan.server_name
            )
        };

        match &plan.configured.config.transport {
            McpTransportConfig::Stdio {
                command,
                args,
                env,
                cwd,
            } => {
                let handler = self.make_handler(handler_id, plan.server_name);
                let connect_fut = connect_stdio(StdioSpawnParams {
                    server_name: plan.server_name,
                    command,
                    args,
                    env,
                    cwd: cwd.as_deref(),
                    session_cwd: plan.session_cwd,
                    base_env: plan.base_env,
                    protocol: plan.configured.config.effective_protocol(),
                    supervisor: &self.options.supervisor,
                    handler,
                    connect_timeout: plan.connect_timeout,
                });
                let conn = self
                    .race_cancel(connect_fut, plan.cancel)
                    .await
                    .inspect_err(|err| {
                        self.record_connect_error(plan, McpProblemKind::Transport, err);
                    })?;

                let (scope, partition, key) = if plan.configured.config.shared == Some(true) {
                    let env_dig = stdio_env_digest(plan.base_env, env);
                    (
                        ConnectionScope::Pooled,
                        PoolPartition::ContextDependent,
                        format!(
                            "stdio_pool:{digest}|{}|{env_dig}|{:?}",
                            plan.session_cwd.display(),
                            plan.access
                        ),
                    )
                } else {
                    (slot_scope(), PoolPartition::Exclusive, slot_key())
                };
                Ok((
                    LiveConnection::Stdio(Box::new(conn)),
                    key,
                    scope,
                    partition,
                    handler_id,
                ))
            }
            McpTransportConfig::Http { url, headers, .. } => {
                let target = resolve_http_target(
                    plan.server_name,
                    url,
                    headers,
                    plan.base_env,
                    self.allow_private_http(),
                )
                .inspect_err(|err| {
                    self.record_connect_error(plan, McpProblemKind::InvalidConfig, err);
                })?;

                let dynamic_auth = self.oauth_provider_for(headers, &target);
                let http_client =
                    AxoStreamableHttpClient::new(self.http_client(), dynamic_auth);

                let connect_fut = connect_http(
                    &target,
                    plan.configured.config.effective_protocol(),
                    plan.cached_proto,
                    http_client,
                    || self.make_handler(handler_id, plan.server_name),
                    plan.connect_timeout,
                );
                let outcome = self
                    .race_cancel(connect_fut, plan.cancel)
                    .await
                    .inspect_err(|err| {
                        self.record_connect_error(plan, McpProblemKind::Transport, err);
                    })?;

                let conn = match outcome {
                    HttpConnectOutcome::Connected(c) => c,
                    HttpConnectOutcome::AuthRequired {
                        www_authenticate,
                        message,
                    } => {
                        self.record_auth_required(
                            plan.target,
                            plan.server_name,
                            Some(digest),
                            www_authenticate,
                            message,
                        );
                        return Err(Error::Auth(format!(
                            "MCP server '{}' requires sign-in. Ask the user to sign in via the host MCP settings.",
                            plan.server_name
                        )));
                    }
                };

                // Stateless 2026-07-28 HTTP pools by default unless `shared: Some(false)`.
                // Legacy stateful HTTP stays isolated to its owning target.
                let pooled =
                    conn.is_stateless_2026() && plan.configured.config.shared != Some(false);
                let (scope, partition, key) = if pooled {
                    let partition = if config_uses_env_interpolation(&plan.configured.config) {
                        PoolPartition::ContextDependent
                    } else {
                        PoolPartition::ContextFreeHttp
                    };
                    (
                        ConnectionScope::Pooled,
                        partition,
                        format!(
                            "http_pool:{}|{}|{}|{}|{digest}",
                            canonical_url_key(&target.url),
                            target.headers_digest,
                            auth_slot_key(&target.url),
                            conn.protocol_version.as_str()
                        ),
                    )
                } else {
                    (slot_scope(), PoolPartition::Exclusive, slot_key())
                };
                Ok((
                    LiveConnection::Http(conn),
                    key,
                    scope,
                    partition,
                    handler_id,
                ))
            }
        }
    }

    async fn resolve_exec_context(
        &self,
        target: TargetRef<'_>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(PathBuf, Arc<EnvMap>, ProjectAccess), Error> {
        if matches!(target, TargetRef::Global) {
            return Ok((
                std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
                Arc::clone(&self.options.base_env),
                ProjectAccess::Read,
            ));
        }

        struct ExecTargetInfo {
            cwd: PathBuf,
            access: ProjectAccess,
            exec: Option<Arc<dyn axo::ExecEnv>>,
            cached_env: Option<Arc<EnvMap>>,
        }
        let read_target = |state: &ManagerState| -> Result<ExecTargetInfo, Error> {
            match target {
                TargetRef::Session(sid) => state
                    .sessions
                    .get(sid)
                    .map(|attached| {
                        let access = attached
                            .scope_key
                            .as_deref()
                            .and_then(|k| state.scopes.get(k))
                            .map(|s| s.access)
                            .unwrap_or(attached.access);
                        let cached_env = attached
                            .resolved_env_cache
                            .as_ref()
                            .filter(|(ts, _)| ts.elapsed() < RESOLVED_ENV_CACHE_TTL)
                            .map(|(_, env)| Arc::clone(env));
                        let exec = attached
                            .session
                            .upgrade()
                            .map(|session| Arc::clone(session.exec()));
                        ExecTargetInfo {
                            cwd: attached.cwd.clone(),
                            access,
                            exec,
                            cached_env,
                        }
                    })
                    .ok_or_else(|| Error::SessionNotAttached(sid.to_owned())),
                TargetRef::Scope { key, id } => state
                    .scope_matching(key, id)
                    .map(|scope| {
                        let cached_env = scope
                            .resolved_env_cache
                            .as_ref()
                            .filter(|(ts, _)| ts.elapsed() < RESOLVED_ENV_CACHE_TTL)
                            .map(|(_, env)| Arc::clone(env));
                        ExecTargetInfo {
                            cwd: scope.cwd.clone(),
                            access: scope.access,
                            exec: scope.exec.clone(),
                            cached_env,
                        }
                    })
                    .ok_or_else(|| Error::ScopeNotFound(key.to_owned())),
                TargetRef::Global => unreachable!(),
            }
        };

        // Fast path: warm cache or no custom ExecEnv.
        {
            let state = self.lock_state();
            let info = read_target(&state)?;
            if let Some(env) = info.cached_env {
                return Ok((info.cwd, env, info.access));
            }
            if info.exec.is_none() {
                return Ok((info.cwd, Arc::clone(&self.options.base_env), info.access));
            }
        }

        // Coalesce concurrent cold resolves on the same session/scope so parallel connects (e.g.
        // `reconnect_all`) run `exec.resolve` (such as `direnv export`) once.
        let lock_key = target.slot_prefix();
        let resolve_lock = self
            .lock_state()
            .exec_resolve_locks
            .get_or_insert(&lock_key);
        let _guard = resolve_lock.lock().await;

        let (cwd, access, exec) = {
            let state = self.lock_state();
            let info = read_target(&state)?;
            if let Some(env) = info.cached_env {
                return Ok((info.cwd, env, info.access));
            }
            let Some(exec) = info.exec else {
                return Ok((info.cwd, Arc::clone(&self.options.base_env), info.access));
            };
            (info.cwd, info.access, exec)
        };

        let child_cancel = self.shutdown_token.child_token();
        let resolve_fut = async {
            let resolved = exec.resolve(&cwd, &child_cancel, &|_| {}).await;
            Ok(resolved)
        };
        let resolved = match self.race_cancel(resolve_fut, cancel).await {
            Ok(r) => r,
            Err(err) => {
                child_cancel.cancel();
                return Err(err);
            }
        };

        {
            let mut state = self.lock_state();
            let cache_entry = Some((Instant::now(), Arc::clone(&resolved.env)));
            match target {
                TargetRef::Session(sid) => {
                    if let Some(attached) = state.sessions.get_mut(sid) {
                        attached.resolved_env_cache = cache_entry;
                    }
                }
                TargetRef::Scope { key, id } => {
                    if let Some(scope) = state.scope_matching_mut(key, id) {
                        scope.resolved_env_cache = cache_entry;
                    }
                }
                TargetRef::Global => {}
            }
        }
        Ok((cwd, resolved.env, access))
    }

    async fn is_connection_alive(conn: &Arc<ManagedConnection>) -> bool {
        if conn.conn_cancel.is_cancelled() {
            return false;
        }
        conn.conn
            .read()
            .await
            .as_ref()
            .is_some_and(|live| !live.is_closed())
    }

    async fn find_alive_connection(
        &self,
        candidate_keys: &[String],
    ) -> Option<Arc<ManagedConnection>> {
        let candidates: Vec<Arc<ManagedConnection>> = {
            let state = self.lock_state();
            candidate_keys
                .iter()
                .filter_map(|key| state.connections.get(key).cloned())
                .collect()
        };
        for conn in candidates {
            if Self::is_connection_alive(&conn).await {
                conn.touch();
                return Some(conn);
            }
        }
        None
    }

    async fn maybe_start_subscription_listener(self: &Arc<Self>, managed: &Arc<ManagedConnection>) {
        let (peer, want_tools, want_resources, want_prompts) = {
            let guard = managed.conn.read().await;
            let Some(live) = guard.as_ref() else { return };
            if live.protocol_version() < &ProtocolVersion::V_2026_07_28 {
                return;
            }
            let Some(service) = live.service() else {
                return;
            };
            let Some(info) = service.peer_info() else {
                return;
            };
            let wt = info
                .capabilities
                .tools
                .as_ref()
                .and_then(|t| t.list_changed)
                .unwrap_or(false);
            let wr = info
                .capabilities
                .resources
                .as_ref()
                .and_then(|r| r.list_changed)
                .unwrap_or(false);
            let wp = info
                .capabilities
                .prompts
                .as_ref()
                .and_then(|p| p.list_changed)
                .unwrap_or(false);
            if !wt && !wr && !wp {
                return;
            }
            (service.peer().clone(), wt, wr, wp)
        };

        let mut builder = SubscriptionFilterBuilder::default();
        if want_tools {
            builder = builder.tools_list_changed();
        }
        if want_resources {
            builder = builder.resources_list_changed();
        }
        if want_prompts {
            builder = builder.prompts_list_changed();
        }

        let weak = Arc::downgrade(self);
        let handler_id = managed.handler_id;
        let conn_cancel = managed.conn_cancel.clone();
        let handle = tokio::spawn(async move {
            let sub_fut = peer.listen(builder.build());
            let Ok(mut sub) = (tokio::select! {
                _ = conn_cancel.cancelled() => return,
                res = sub_fut => res,
            }) else {
                return;
            };
            loop {
                let next_item = tokio::select! {
                    _ = conn_cancel.cancelled() => break,
                    item = sub.next() => item,
                };
                let Ok(Some(notification)) = next_item else {
                    break;
                };
                if matches!(
                    notification,
                    ServerNotification::ToolListChangedNotification(_)
                        | ServerNotification::ResourceListChangedNotification(_)
                        | ServerNotification::PromptListChangedNotification(_)
                ) && let Some(mgr) = weak.upgrade()
                {
                    mgr.refresh_connection(handler_id).await;
                }
            }
        });
        managed.set_subscription_task(handle);
    }

    pub(super) fn update_server_phase(&self, update: PhaseUpdate<'_>) {
        let emitted = {
            let mut state = self.lock_state();
            let apply = |record: &mut ServerRecord| -> Option<McpServerStatus> {
                if let Some(d) = update.digest
                    && !record.matches_digest(d)
                {
                    return None;
                }
                record.phase = update.phase;
                record.problem = update.problem.clone();
                if update.required_scope.is_some() || update.phase == McpServerPhase::Ready {
                    record.required_scope = update.required_scope.clone();
                }
                if update.www_authenticate.is_some() || update.phase == McpServerPhase::Ready {
                    record.last_www_authenticate = update.www_authenticate.clone();
                }
                Some(record.status())
            };

            let mut events: Vec<(McpTarget, McpServerStatus)> = Vec::new();
            let (target_conn_key, context_free) = state
                .record(update.target, update.server_name)
                .map(|r| {
                    let cf = r
                        .configured
                        .as_ref()
                        .is_some_and(|c| !config_uses_env_interpolation(&c.config));
                    (r.active_conn_key.clone(), cf)
                })
                .unwrap_or((None, false));

            if let Some(st) = state
                .record_mut(update.target, update.server_name)
                .and_then(apply)
            {
                events.push((update.target.into_target(), st));
            }

            if update.propagate_pooled
                && let Some(d) = update.digest
            {
                let should_propagate = |rec: &ServerRecord| -> bool {
                    rec.pooled
                        && rec.matches_digest(d)
                        && (context_free
                            || (target_conn_key.is_some()
                                && rec.active_conn_key == target_conn_key))
                };
                if update.target != TargetRef::Global
                    && let Some(rec) = state.global_records.get_mut(update.server_name)
                    && should_propagate(rec)
                    && let Some(st) = apply(rec)
                {
                    events.push((McpTarget::Global, st));
                }
                for (key, scope) in &mut state.scopes {
                    if update.target.matches_scope(key) {
                        continue;
                    }
                    if let Some(rec) = scope.records.get_mut(update.server_name)
                        && should_propagate(rec)
                        && let Some(st) = apply(rec)
                    {
                        events.push((McpTarget::Scope(key.clone()), st));
                    }
                }
                for (sid, attached) in &mut state.sessions {
                    if update.target == TargetRef::Session(sid.as_str()) {
                        continue;
                    }
                    let same_scope_auth = matches!(
                        update.target,
                        TargetRef::Scope { key, .. } if attached.scope_key.as_deref() == Some(key)
                    ) && matches!(
                        update.phase,
                        McpServerPhase::NeedsAuth | McpServerPhase::Error
                    );
                    if let Some(rec) = attached.records.get_mut(update.server_name)
                        && (should_propagate(rec) || (same_scope_auth && rec.matches_digest(d)))
                        && let Some(st) = apply(rec)
                    {
                        events.push((McpTarget::Session(sid.clone()), st));
                    }
                }
            }
            events
        };
        for (target, status) in emitted {
            self.emit(McpEvent::ServerStatusChanged { target, status });
        }
    }

    pub(super) fn record_auth_required(
        &self,
        target: TargetRef<'_>,
        server_name: &str,
        digest: Option<&str>,
        www_authenticate: Option<String>,
        message: String,
    ) {
        let req_scope = www_authenticate
            .as_deref()
            .and_then(extract_scope_from_www_authenticate);
        self.update_server_phase(PhaseUpdate {
            target,
            server_name,
            digest,
            phase: McpServerPhase::NeedsAuth,
            problem: Some(McpProblem {
                kind: McpProblemKind::AuthRequired,
                message,
            }),
            required_scope: req_scope.clone(),
            www_authenticate,
            propagate_pooled: true,
        });
        self.emit(McpEvent::AuthRequired {
            target: target.into_target(),
            server: server_name.to_owned(),
            required_scope: req_scope,
        });
    }

    fn oauth_provider_for(
        &self,
        headers: &IndexMap<String, String>,
        target: &ResolvedHttpTarget,
    ) -> Option<Arc<OAuthBearerProvider>> {
        let creds = self.options.credentials.as_ref()?;
        // If the server config supplies a static Authorization header, don't override it with OAuth.
        if headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("authorization"))
        {
            return None;
        }
        let slot = auth_slot_key(&target.url);
        let mut state = self.lock_state();
        let provider = Arc::clone(state.oauth_providers.entry(slot).or_insert_with(|| {
            let cred_store = McpCredentialStore::new(Arc::clone(creds), &target.url);
            Arc::new(OAuthBearerProvider::new(
                target.url.clone(),
                Arc::clone(&self.allow_private_http),
                cred_store,
            ))
        }));
        Some(provider)
    }

    /// Resets a cached OAuth provider in place without removing it from `oauth_providers`, so
    /// concurrent callers keep sharing the same internal refresh mutex.
    async fn reset_oauth_slot(&self, slot: &str) {
        let provider = self.lock_state().oauth_providers.get(slot).cloned();
        if let Some(p) = provider {
            p.reset().await;
        }
    }

    pub(crate) async fn login_server(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
        interaction: Arc<dyn LoginInteraction>,
    ) -> Result<McpServerStatus, Error> {
        let credentials = self.options.credentials.clone().ok_or_else(|| {
            Error::Auth("McpManagerOptions::credentials is required for OAuth login".into())
        })?;
        let ResolvedRecord { configured, .. } = self.get_effective_record(target, server_name)?;
        let McpTransportConfig::Http {
            url,
            headers,
            oauth,
            ..
        } = &configured.config.transport
        else {
            return Err(Error::Auth(format!(
                "MCP server '{server_name}' is not an HTTP server and does not support OAuth login"
            )));
        };

        let (_, base_env, _) = self.resolve_exec_context(target, None).await?;
        let http_target = resolve_http_target(
            server_name,
            url,
            headers,
            &base_env,
            self.allow_private_http(),
        )?;

        let (last_www_auth, required_scope) = {
            let state = self.lock_state();
            state
                .record(target, server_name)
                .map(|r| (r.last_www_authenticate.clone(), r.required_scope.clone()))
                .unwrap_or((None, None))
        };

        run_interactive_login(InteractiveLoginParams {
            server_name,
            canonical_url: &http_target.url,
            oauth: oauth.as_ref(),
            credentials,
            base_env: &base_env,
            client_name: &self.options.client_name,
            host_cimd_url: self.options.oauth_client_metadata_url.as_deref(),
            callback_port: self.options.oauth_callback_port,
            allow_private_http: self.allow_private_http(),
            last_www_authenticate: last_www_auth.as_deref(),
            required_scope: required_scope.as_deref(),
            interaction,
        })
        .await?;

        self.reset_oauth_slot(&auth_slot_key(&http_target.url))
            .await;
        let _ = self.disconnect_server(target, server_name).await;
        self.refresh_server(target, server_name).await
    }

    pub(crate) async fn logout_server(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<(), Error> {
        let ResolvedRecord { configured, .. } = self.get_effective_record(target, server_name)?;
        let digest = configured.config_digest.as_str();
        let (_, base_env, _) = self.resolve_exec_context(target, None).await?;

        let _ = self.disconnect_server(target, server_name).await;

        // Always remove the disk catalog cache unconditionally so logout never leaves stale cache.
        if let Some(cache) = &self.cache {
            cache.remove_async(cache_key_for(server_name, &configured.config));
        }

        if let McpTransportConfig::Http { url, headers, .. } = &configured.config.transport {
            let http_target = resolve_http_target(
                server_name,
                url,
                headers,
                &base_env,
                self.allow_private_http(),
            )?;
            let slot = auth_slot_key(&http_target.url);
            if let Some(creds) = &self.options.credentials {
                creds
                    .remove(&slot)
                    .await
                    .map_err(|err| Error::Auth(err.to_string()))?;
            }
            self.reset_oauth_slot(&slot).await;
        }

        let (statuses, affected_sessions) = {
            let mut state = self.lock_state();
            let mut statuses: Vec<(McpTarget, McpServerStatus)> = Vec::new();
            let mut affected: HashSet<String> = HashSet::new();
            let clear_rec = |rec: &mut ServerRecord| -> McpServerStatus {
                rec.catalog = None;
                rec.normalized_tools = Arc::from([]);
                rec.active_conn_key = None;
                rec.required_scope = None;
                rec.last_www_authenticate = None;
                rec.phase = McpServerPhase::Cold;
                rec.problem = None;
                rec.layer_synced = false;
                rec.status()
            };

            let propagate_pooled = match target {
                TargetRef::Session(sid) => {
                    let mut was_pooled = false;
                    if let Some(attached) = state.sessions.get_mut(sid) {
                        attached.skill_readers.retain(|(s, _), _| s != server_name);
                        if let Some(rec) = attached.records.get_mut(server_name) {
                            was_pooled = rec.pooled;
                            statuses.push((McpTarget::Session(sid.to_owned()), clear_rec(rec)));
                        }
                        affected.insert(sid.to_owned());
                    }
                    was_pooled
                }
                TargetRef::Scope { key, id } => {
                    let mut was_pooled = false;
                    if let Some(scope) = state.scope_matching_mut(key, id)
                        && let Some(rec) = scope.records.get_mut(server_name)
                    {
                        was_pooled = rec.pooled;
                        statuses.push((McpTarget::Scope(key.to_owned()), clear_rec(rec)));
                    }
                    // Also clear sessions belonging to this scope sharing the same server digest.
                    for (sid, attached) in &mut state.sessions {
                        if attached.scope_key.as_deref() == Some(key)
                            && let Some(rec) = attached.records.get_mut(server_name)
                            && rec.matches_digest(digest)
                        {
                            attached.skill_readers.retain(|(s, _), _| s != server_name);
                            statuses.push((McpTarget::Session(sid.clone()), clear_rec(rec)));
                            affected.insert(sid.clone());
                        }
                    }
                    was_pooled
                }
                TargetRef::Global => true,
            };

            if propagate_pooled {
                if let Some(rec) = state.global_records.get_mut(server_name)
                    && rec.matches_digest(digest)
                    && (matches!(target, TargetRef::Global) || rec.pooled)
                {
                    statuses.push((McpTarget::Global, clear_rec(rec)));
                }
                for (key, scope) in &mut state.scopes {
                    if target.matches_scope(key) {
                        continue;
                    }
                    if let Some(rec) = scope.records.get_mut(server_name)
                        && rec.matches_digest(digest)
                        && (matches!(target, TargetRef::Global) || rec.pooled)
                    {
                        statuses.push((McpTarget::Scope(key.clone()), clear_rec(rec)));
                    }
                }
                for (sid, attached) in &mut state.sessions {
                    if target == TargetRef::Session(sid.as_str()) || affected.contains(sid) {
                        continue;
                    }
                    if let Some(rec) = attached.records.get_mut(server_name)
                        && rec.matches_digest(digest)
                        && (matches!(target, TargetRef::Global) || rec.pooled)
                    {
                        attached.skill_readers.retain(|(s, _), _| s != server_name);
                        statuses.push((McpTarget::Session(sid.clone()), clear_rec(rec)));
                        affected.insert(sid.clone());
                    }
                }
            }
            let affected_vec: Vec<String> = affected.into_iter().collect();
            (statuses, affected_vec)
        };

        for (ev_target, status) in statuses {
            self.emit(McpEvent::ServerStatusChanged {
                target: ev_target,
                status,
            });
        }
        self.sync_sessions(&affected_sessions).await;
        Ok(())
    }

    pub(crate) async fn disconnect_server(
        &self,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<(), Error> {
        let ResolvedRecord {
            configured,
            active_conn_key: active_key,
            ..
        } = self.get_effective_record(target, server_name)?;
        let digest = configured.config_digest.as_str();

        // Lock 1: remove matching connections, clear skill readers, and track every cleared record.
        let (conns, cleared_targets) = {
            let mut state = self.lock_state();
            let keys: HashSet<String> = match target {
                TargetRef::Session(sid) => state
                    .connections
                    .iter()
                    .filter(|(k, c)| {
                        active_key.as_deref() == Some(k.as_str())
                            || (c.server_name == server_name && c.owner_session() == Some(sid))
                    })
                    .map(|(k, _)| k.clone())
                    .collect(),
                TargetRef::Scope { key, .. } => {
                    // Include both scope-owned connections and session-owned connections for
                    // attached sessions in this scope that share the same server digest.
                    let scope_sessions: HashSet<&str> = state
                        .sessions
                        .iter()
                        .filter(|(_, a)| {
                            a.scope_key.as_deref() == Some(key)
                                && a.records
                                    .get(server_name)
                                    .is_some_and(|r| r.matches_digest(digest))
                        })
                        .map(|(sid, _)| sid.as_str())
                        .collect();
                    state
                        .connections
                        .iter()
                        .filter(|(k, c)| {
                            active_key.as_deref() == Some(k.as_str())
                                || (c.server_name == server_name
                                    && (c.owner_scope() == Some(key)
                                        || c.owner_session()
                                            .is_some_and(|sid| scope_sessions.contains(sid))))
                        })
                        .map(|(k, _)| k.clone())
                        .collect()
                }
                TargetRef::Global => state
                    .connections
                    .iter()
                    .filter(|(_, c)| c.server_name == server_name && c.config_digest == digest)
                    .map(|(k, _)| k.clone())
                    .collect(),
            };

            let mut cleared: Vec<(McpTarget, String)> = Vec::new();
            if let Some(rec) = state.global_records.get_mut(server_name)
                && rec
                    .active_conn_key
                    .as_deref()
                    .is_some_and(|k| keys.contains(k))
            {
                rec.active_conn_key = None;
                cleared.push((McpTarget::Global, server_name.to_owned()));
            }
            for (key, scope) in &mut state.scopes {
                if let Some(rec) = scope.records.get_mut(server_name)
                    && rec
                        .active_conn_key
                        .as_deref()
                        .is_some_and(|k| keys.contains(k))
                {
                    rec.active_conn_key = None;
                    cleared.push((McpTarget::Scope(key.clone()), server_name.to_owned()));
                }
            }
            for (sid, attached) in &mut state.sessions {
                let clear_skills = match target {
                    TargetRef::Session(t) => sid == t,
                    TargetRef::Scope { key, .. } => {
                        attached.scope_key.as_deref() == Some(key)
                            && attached
                                .records
                                .get(server_name)
                                .is_some_and(|r| r.matches_digest(digest))
                    }
                    TargetRef::Global => attached
                        .records
                        .get(server_name)
                        .is_some_and(|r| r.matches_digest(digest)),
                };
                if clear_skills {
                    attached.skill_readers.retain(|(s, _), _| s != server_name);
                }
                if let Some(rec) = attached.records.get_mut(server_name)
                    && rec
                        .active_conn_key
                        .as_deref()
                        .is_some_and(|k| keys.contains(k))
                {
                    rec.active_conn_key = None;
                    cleared.push((McpTarget::Session(sid.clone()), server_name.to_owned()));
                }
            }
            let owned_target = target.into_target();
            if !cleared.iter().any(|(t, _)| t == &owned_target) {
                cleared.push((owned_target, server_name.to_owned()));
            }

            let conns: Vec<Arc<ManagedConnection>> = keys
                .iter()
                .filter_map(|k| state.connections.remove(k))
                .collect();
            (conns, cleared)
        };

        let stderr_snapshots = join_all(conns.into_iter().map(|conn| async move {
            let stderr = conn
                .conn
                .try_read()
                .ok()
                .and_then(|g| g.as_ref().map(LiveConnection::stderr_lines))
                .unwrap_or_default();
            conn.close().await;
            stderr
        }))
        .await;

        let last_stderr = stderr_snapshots
            .into_iter()
            .rfind(|lines| !lines.is_empty());

        // Lock 2: store stderr tail, transition ALL cleared records to `idle_phase()`, and prune
        // stale locks.
        let statuses = {
            let mut state = self.lock_state();
            let mut statuses = Vec::new();
            for (ev_target, srv) in cleared_targets {
                if let Some(rec) = state.record_mut(TargetRef::as_borrowed(&ev_target), &srv)
                    && rec.matches_digest(digest)
                    && rec.active_conn_key.is_none()
                {
                    if let Some(lines) = &last_stderr {
                        rec.last_stderr = lines.clone();
                    }
                    rec.phase = rec.idle_phase();
                    rec.problem = None;
                    statuses.push((ev_target, rec.status()));
                }
            }
            state.prune_stale_locks();
            statuses
        };

        for (ev_target, status) in statuses {
            self.emit(McpEvent::ServerStatusChanged {
                target: ev_target,
                status,
            });
        }
        Ok(())
    }

    /// Connects `server_name` in `target` without performing a redundant catalog fetch if already
    /// connected with a loaded catalog.
    pub(crate) async fn connect_server(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        let resolved = self.get_effective_record(target, server_name)?;
        let configured = Arc::clone(&resolved.configured);
        let (managed, freshly_connected) = self
            .ensure_connected_inner(target, server_name, Some(resolved), None)
            .await?;
        let needs_catalog = !freshly_connected
            && self
                .lock_state()
                .record(target, server_name)
                .is_none_or(|r| r.catalog.is_none());
        if needs_catalog {
            self.fetch_and_update_catalog(target, server_name, &configured, &managed)
                .await?;
        }
        self.current_status(target, server_name)
    }

    /// Disconnects and reconnects `server_name` in `target`, refreshing its catalog.
    pub(crate) async fn reconnect_server(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        let _ = self.disconnect_server(target, server_name).await;
        self.refresh_server(target, server_name).await
    }

    /// Reconnects every enabled server in `target` concurrently.
    pub(crate) async fn reconnect_all(
        self: &Arc<Self>,
        target: TargetRef<'_>,
    ) -> Vec<(String, Result<McpServerStatus, Error>)> {
        let names = self.active_server_names(target);
        join_all(names.into_iter().map(|name| async move {
            let res = self.reconnect_server(target, &name).await;
            (name, res)
        }))
        .await
    }

    /// Refreshes the live catalog for `server_name` in `target`.
    /// Skips a second catalog fetch when `ensure_connected` just opened a fresh connection.
    pub(crate) async fn refresh_server(
        self: &Arc<Self>,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        let resolved = self.get_effective_record(target, server_name)?;
        let configured = Arc::clone(&resolved.configured);
        let (managed, freshly_connected) = self
            .ensure_connected_inner(target, server_name, Some(resolved), None)
            .await?;
        if !freshly_connected {
            self.fetch_and_update_catalog(target, server_name, &configured, &managed)
                .await?;
        }
        self.current_status(target, server_name)
    }

    /// Refreshes the catalog for the exact live connection matching `handler_id` (works uniformly
    /// for legacy `2025-11-25` HTTP, per-session/per-scope servers, global servers, and pooled
    /// servers).
    pub(super) async fn refresh_connection(self: &Arc<Self>, handler_id: u64) {
        let target = {
            let state = self.lock_state();
            let Some(conn) = state
                .connections
                .values()
                .find(|c| c.handler_id == handler_id)
                .cloned()
            else {
                return;
            };
            let resolved = match conn.owner_target() {
                Some(t) => state
                    .record(t, &conn.server_name)
                    .filter(|r| r.matches_digest(&conn.config_digest))
                    .and_then(|r| r.configured.clone())
                    .map(|cfg| (t.into_target(), cfg)),
                None => {
                    let find_record = |require_key_match: bool| {
                        let matches = |r: &ServerRecord| {
                            r.matches_digest(&conn.config_digest)
                                && (!require_key_match
                                    || r.active_conn_key.as_deref() == Some(conn.key.as_str()))
                        };
                        state
                            .global_records
                            .get(&conn.server_name)
                            .filter(|r| matches(r))
                            .and_then(|r| r.configured.clone())
                            .map(|cfg| (McpTarget::Global, cfg))
                            .or_else(|| {
                                state.scopes.iter().find_map(|(k, s)| {
                                    s.records
                                        .get(&conn.server_name)
                                        .filter(|r| matches(r))
                                        .and_then(|r| r.configured.clone())
                                        .map(|cfg| (McpTarget::Scope(k.clone()), cfg))
                                })
                            })
                            .or_else(|| {
                                state.sessions.iter().find_map(|(sid, a)| {
                                    a.records
                                        .get(&conn.server_name)
                                        .filter(|r| matches(r))
                                        .and_then(|r| r.configured.clone())
                                        .map(|cfg| (McpTarget::Session(sid.clone()), cfg))
                                })
                            })
                    };
                    find_record(true).or_else(|| find_record(false))
                }
            };
            resolved.map(|(owned_target, cfg)| (conn, owned_target, cfg))
        };
        if let Some((conn, owned_target, cfg)) = target {
            let _ = self
                .fetch_and_update_catalog(
                    TargetRef::as_borrowed(&owned_target),
                    &conn.server_name,
                    &cfg,
                    &conn,
                )
                .await;
        }
    }

    pub(crate) async fn probe_server(
        self: &Arc<Self>,
        config: &McpServerConfig,
        cwd: Option<&Path>,
    ) -> Result<McpProbeResult, Error> {
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        validate_server_config("__probe__", config).map_err(Error::Config)?;

        let handler_id = self.next_handler_id();
        let timeout = self.connect_timeout;
        let live = match &config.transport {
            McpTransportConfig::Stdio {
                command,
                args,
                env,
                cwd: cfg_cwd,
            } => {
                let fallback_cwd =
                    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
                let session_cwd = cwd.unwrap_or(fallback_cwd.as_path());
                let handler = self.make_handler(handler_id, "__probe__");
                let conn = self
                    .race_cancel(
                        connect_stdio(StdioSpawnParams {
                            server_name: "__probe__",
                            command,
                            args,
                            env,
                            cwd: cfg_cwd.as_deref(),
                            session_cwd,
                            base_env: &self.options.base_env,
                            protocol: config.effective_protocol(),
                            supervisor: &self.options.supervisor,
                            handler,
                            connect_timeout: timeout,
                        }),
                        None,
                    )
                    .await?;
                LiveConnection::Stdio(Box::new(conn))
            }
            McpTransportConfig::Http { url, headers, .. } => {
                let target = resolve_http_target(
                    "__probe__",
                    url,
                    headers,
                    &self.options.base_env,
                    self.allow_private_http(),
                )?;
                let dynamic_auth = self.oauth_provider_for(headers, &target);
                let http_client =
                    AxoStreamableHttpClient::new(self.http_client(), dynamic_auth);
                let outcome = self
                    .race_cancel(
                        connect_http(
                            &target,
                            config.effective_protocol(),
                            None,
                            http_client,
                            || self.make_handler(handler_id, "__probe__"),
                            timeout,
                        ),
                        None,
                    )
                    .await?;
                match outcome {
                    HttpConnectOutcome::Connected(conn) => LiveConnection::Http(conn),
                    HttpConnectOutcome::AuthRequired {
                        www_authenticate,
                        message,
                    } => {
                        let required_scope = www_authenticate
                            .as_deref()
                            .and_then(extract_scope_from_www_authenticate);
                        return Ok(McpProbeResult::NeedsAuth {
                            required_scope,
                            message: Some(message),
                        });
                    }
                }
            }
        };

        let protocol_version = live.protocol_version().as_str().to_owned();
        let (server_info, capabilities) = if let Some(info) = live.service().and_then(|s| s.peer_info()) {
            let caps = &info.capabilities;
            (
                info.server_info
                    .as_ref()
                    .map(McpServerInfo::from_implementation),
                McpProbeCapabilities {
                    tools: caps.tools.is_some(),
                    resources: caps.resources.is_some(),
                    prompts: caps.prompts.is_some(),
                    skills: caps.supports_skills(),
                },
            )
        } else {
            (
                None,
                McpProbeCapabilities {
                    tools: false,
                    resources: false,
                    prompts: false,
                    skills: false,
                },
            )
        };

        live.close().await;

        Ok(McpProbeResult::Ready {
            protocol_version,
            server_info,
            capabilities,
        })
    }

    fn current_status(
        &self,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        self.lock_state()
            .record(target, server_name)
            .map(ServerRecord::status)
            .ok_or_else(|| Error::ServerNotFound(server_name.to_owned()))
    }

    pub(crate) async fn reap_idle_connections(&self) {
        let now = now_ms();
        let (expired, cleared_targets) = {
            let mut state = self.lock_state();
            let keys: HashSet<String> = state
                .connections
                .iter()
                .filter(|(_, c)| c.is_idle_reapable(now))
                .map(|(k, _)| k.clone())
                .collect();
            if keys.is_empty() {
                return;
            }
            let mut cleared: Vec<(McpTarget, String, String)> = Vec::new();
            for rec in state.global_records.values_mut() {
                if rec
                    .active_conn_key
                    .as_deref()
                    .is_some_and(|k| keys.contains(k))
                {
                    rec.active_conn_key = None;
                    if let Some(cfg) = &rec.configured {
                        cleared.push((
                            McpTarget::Global,
                            rec.name.clone(),
                            cfg.config_digest.clone(),
                        ));
                    }
                }
            }
            for (key, scope) in &mut state.scopes {
                for rec in scope.records.values_mut() {
                    if rec
                        .active_conn_key
                        .as_deref()
                        .is_some_and(|k| keys.contains(k))
                    {
                        rec.active_conn_key = None;
                        if let Some(cfg) = &rec.configured {
                            cleared.push((
                                McpTarget::Scope(key.clone()),
                                rec.name.clone(),
                                cfg.config_digest.clone(),
                            ));
                        }
                    }
                }
            }
            for (sid, attached) in &mut state.sessions {
                for rec in attached.records.values_mut() {
                    if rec
                        .active_conn_key
                        .as_deref()
                        .is_some_and(|k| keys.contains(k))
                    {
                        rec.active_conn_key = None;
                        if let Some(cfg) = &rec.configured {
                            cleared.push((
                                McpTarget::Session(sid.clone()),
                                rec.name.clone(),
                                cfg.config_digest.clone(),
                            ));
                        }
                    }
                }
            }
            let conns: Vec<Arc<ManagedConnection>> = keys
                .iter()
                .filter_map(|k| state.connections.remove(k))
                .collect();
            (conns, cleared)
        };

        join_all(expired.into_iter().map(|conn| async move {
            tracing::debug!(
                server = %conn.server_name,
                key = %conn.key,
                "reaping idle stdio MCP connection"
            );
            conn.close().await;
        }))
        .await;

        let statuses = {
            let mut state = self.lock_state();
            let mut statuses = Vec::new();
            for (ev_target, srv, dig) in cleared_targets {
                if let Some(rec) = state.record_mut(TargetRef::as_borrowed(&ev_target), &srv)
                    && rec.matches_digest(&dig)
                    && rec.active_conn_key.is_none()
                {
                    rec.phase = rec.idle_phase();
                    rec.problem = None;
                    statuses.push((ev_target, rec.status()));
                }
            }
            state.prune_stale_locks();
            statuses
        };

        for (ev_target, status) in statuses {
            self.emit(McpEvent::ServerStatusChanged {
                target: ev_target,
                status,
            });
        }
    }

    pub(crate) async fn shutdown(&self) {
        self.shutdown_token.cancel();
        let (reaper, watchers, conns) = {
            let mut state = self.lock_state();
            let reaper = state.reaper_task.take();
            let watchers: Vec<_> = state
                .sessions
                .drain(..)
                .filter_map(|(_, mut a)| a.watcher_task.take())
                .collect();
            state.scopes.clear();
            let conns: Vec<Arc<ManagedConnection>> =
                state.connections.drain().map(|(_, c)| c).collect();
            state.prune_stale_locks();
            (reaper, watchers, conns)
        };
        if let Some(task) = reaper {
            task.abort();
            let _ = task.await;
        }
        for task in watchers {
            task.abort();
        }
        if !conns.is_empty() {
            join_all(conns.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
    }

    pub(crate) fn process_memory(&self) -> Vec<McpServerMemory> {
        let entries: Vec<(String, McpTarget, Arc<ManagedConnection>)> = {
            let state = self.lock_state();
            state
                .connections
                .values()
                .map(|c| (c.server_name.clone(), c.memory_target(), Arc::clone(c)))
                .collect()
        };
        let mut containers = Vec::new();
        let mut meta = Vec::new();
        for (server, target, conn) in entries {
            if let Ok(guard) = conn.conn.try_read()
                && let Some(container) = guard.as_ref().and_then(LiveConnection::container)
            {
                containers.push(container);
                meta.push((server, target));
            }
        }
        if containers.is_empty() {
            return Vec::new();
        }
        let mems = Container::memory_batch(&containers);
        meta.into_iter()
            .zip(mems)
            .map(|((server, target), pss_bytes)| McpServerMemory {
                server,
                target,
                pss_bytes,
            })
            .collect()
    }

    pub(crate) fn server_stderr(&self, target: TargetRef<'_>, server_name: &str) -> Vec<String> {
        let (live_conn, fallback) = {
            let state = self.lock_state();
            let rec = state.record(target, server_name);
            let live = rec
                .and_then(|r| r.active_conn_key.as_deref())
                .and_then(|k| state.connections.get(k))
                .cloned();
            let fb = rec.map(|r| r.last_stderr.clone()).unwrap_or_default();
            (live, fb)
        };
        if let Some(conn) = live_conn
            && let Ok(guard) = conn.conn.try_read()
            && let Some(live) = guard.as_ref()
        {
            let lines = live.stderr_lines();
            if !lines.is_empty() {
                return lines;
            }
        }
        fallback
    }
}
