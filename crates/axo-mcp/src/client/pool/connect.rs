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
    McpProblem, McpProblemKind, McpTransportConfig, auth_slot_key, canonical_url_key,
};
use super::super::http::{
    AxoStreamableHttpClient, HttpConnectOutcome, ResolvedHttpTarget, connect_http,
    resolve_http_target,
};
use super::super::stdio::{StdioSpawnParams, connect_stdio, stdio_env_digest};
use super::super::{McpEvent, McpServerMemory, McpServerPhase, McpServerStatus};
use super::ManagerInner;
use super::session::cache_key_for;

use super::state::{
    ConfiguredServer, ConnectionScope, LiveConnection, ManagedConnection, ManagerState,
    PhaseUpdate, ResolvedRecord, ServerRecord,
};

/// Short TTL for caching `Session::exec().resolve(...)` results inside one session.
const RESOLVED_ENV_CACHE_TTL: Duration = Duration::from_secs(10);

struct ConnectPlan<'a> {
    session_id: Option<&'a str>,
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
    session_id: Option<&str>,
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
    if conn.is_pooled() {
        if let Some(rec) = state.global_records.get_mut(server_name) {
            apply(rec);
        }
        for attached in state.sessions.values_mut() {
            if let Some(rec) = attached.records.get_mut(server_name) {
                apply(rec);
            }
        }
    } else if let Some(rec) = state.record_mut(session_id, server_name) {
        apply(rec);
    }
}

fn lookup_keys(
    server_name: &str,
    configured: &ConfiguredServer,
    session_id: Option<&str>,
    session_cwd: &Path,
    base_env: &EnvMap,
    access: ProjectAccess,
    allow_private_http: bool,
) -> Vec<String> {
    let digest = &configured.config_digest;
    let mut keys = Vec::new();
    let session_key = format!(
        "session:{}|{server_name}|{digest}",
        session_id.unwrap_or("__global__"),
    );
    match &configured.config.transport {
        McpTransportConfig::Stdio { env, .. } => {
            if configured.config.shared == Some(true) {
                let env_dig = stdio_env_digest(base_env, env);
                keys.push(format!(
                    "stdio_pool:{digest}|{}|{env_dig}|{access:?}",
                    session_cwd.display(),
                ));
            } else {
                keys.push(session_key);
            }
        }
        McpTransportConfig::Http { url, headers, .. } => {
            if configured.config.shared != Some(false)
                && let Ok(target) =
                    resolve_http_target(server_name, url, headers, base_env, allow_private_http)
            {
                keys.push(format!(
                    "http_pool:{}|{}|{}|{}|{digest}",
                    canonical_url_key(&target.url),
                    target.headers_digest,
                    auth_slot_key(&target.url),
                    ProtocolVersion::V_2026_07_28.as_str()
                ));
            }
            keys.push(session_key);
        }
    }
    keys
}

impl ManagerInner {
    /// Ensures a live connection exists for `(session_id, server_name)` and returns
    /// `(connection, freshly_connected)`.
    pub(crate) fn ensure_connected<'a>(
        self: &'a Arc<Self>,
        session_id: Option<&'a str>,
        server_name: &'a str,
        cancel: Option<&'a CancellationToken>,
    ) -> BoxFuture<'a, Result<(Arc<ManagedConnection>, bool), Error>> {
        Box::pin(self.ensure_connected_inner(session_id, server_name, None, cancel))
    }

    async fn ensure_connected_inner(
        self: &Arc<Self>,
        session_id: Option<&str>,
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
                if let Some(sid) = session_id
                    && !state.sessions.contains_key(sid)
                {
                    return Err(Error::Cancelled);
                }
                state.record(session_id, server_name).and_then(|r| {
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
            None => self.get_effective_record(session_id, server_name)?,
        };
        let configured = resolved.configured;
        let digest = configured.config_digest.as_str();

        // Resolve session execution environment & cwd (short-TTL cached on warm sessions).
        let (session_cwd, base_env, access) = self.resolve_exec_context(session_id, cancel).await?;

        // Compute deterministic pool/session lookup keys including `config_digest`.
        let candidate_keys = lookup_keys(
            server_name,
            &configured,
            session_id,
            &session_cwd,
            &base_env,
            access,
            self.options.allow_private_http,
        );

        // Secondary fast path (e.g., pooled connection opened by another session).
        if let Some(conn) = self.find_alive_connection(&candidate_keys).await {
            let mut state = self.lock_state();
            record_active_conn_locked(&mut state, session_id, server_name, digest, &conn);
            return Ok((conn, false));
        }

        // Single-flight connect lock per primary key so parallel tool calls never double-spawn.
        let lock_key = candidate_keys
            .first()
            .cloned()
            .unwrap_or_else(|| format!("srv:{server_name}|{digest}"));
        let lock = self.lock_state().connect_locks.get_or_insert(&lock_key);
        let _guard = lock.lock().await;

        // Re-check shutdown, session presence, and existing connection after acquiring lock.
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(Error::Cancelled);
        }
        if let Some(sid) = session_id
            && !self.lock_state().sessions.contains_key(sid)
        {
            return Err(Error::Cancelled);
        }

        if let Some(conn) = self.find_alive_connection(&candidate_keys).await {
            let mut state = self.lock_state();
            record_active_conn_locked(&mut state, session_id, server_name, digest, &conn);
            return Ok((conn, false));
        }

        self.update_server_phase(PhaseUpdate::simple(
            session_id,
            server_name,
            Some(digest),
            McpServerPhase::Connecting,
        ));

        let plan = ConnectPlan {
            session_id,
            server_name,
            configured: &configured,
            session_cwd: &session_cwd,
            base_env: &base_env,
            access,
            cached_proto: resolved.protocol_version.as_deref(),
            connect_timeout: self.connect_timeout(),
            cancel,
        };

        let (live, final_key, scope, handler_id) = self.establish_transport(&plan).await?;
        let managed = Arc::new(ManagedConnection::new(
            final_key.clone(),
            server_name.to_owned(),
            scope,
            &configured,
            handler_id,
            live,
        ));

        // Re-check shutdown & session/config validity, insert connection, and record
        // `active_conn_key` in a single lock acquisition.
        let (aborted_mid_connect, replaced) = {
            let mut state = self.lock_state();
            let still_valid = !self.shutdown_token.is_cancelled()
                && state
                    .record(session_id, server_name)
                    .is_some_and(|r| r.matches_digest(digest));
            if still_valid {
                let old = state
                    .connections
                    .insert(final_key.clone(), Arc::clone(&managed));
                record_active_conn_locked(&mut state, session_id, server_name, digest, &managed);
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
            .fetch_and_update_catalog(session_id, server_name, &configured, &managed)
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
                plan.session_id,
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
    ) -> Result<(LiveConnection, String, ConnectionScope, u64), Error> {
        let handler_id = self.next_handler_id();
        let digest = &plan.configured.config_digest;
        let session_scope = || match plan.session_id {
            Some(sid) => ConnectionScope::Session(sid.to_owned()),
            None => ConnectionScope::Global,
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

                let (scope, key) = if plan.configured.config.shared == Some(true) {
                    let env_dig = stdio_env_digest(plan.base_env, env);
                    (
                        ConnectionScope::Pooled,
                        format!(
                            "stdio_pool:{digest}|{}|{env_dig}|{:?}",
                            plan.session_cwd.display(),
                            plan.access
                        ),
                    )
                } else {
                    (
                        session_scope(),
                        format!(
                            "session:{}|{}|{digest}",
                            plan.session_id.unwrap_or("__global__"),
                            plan.server_name
                        ),
                    )
                };
                Ok((
                    LiveConnection::Stdio(Box::new(conn)),
                    key,
                    scope,
                    handler_id,
                ))
            }
            McpTransportConfig::Http { url, headers, .. } => {
                let target = resolve_http_target(
                    plan.server_name,
                    url,
                    headers,
                    plan.base_env,
                    self.options.allow_private_http,
                )
                .inspect_err(|err| {
                    self.record_connect_error(plan, McpProblemKind::InvalidConfig, err);
                })?;

                let dynamic_auth = self.oauth_provider_for(headers, &target);
                let http_client =
                    AxoStreamableHttpClient::new(self.http_client.clone(), dynamic_auth);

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
                            plan.session_id,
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
                // Legacy stateful HTTP stays per-session.
                let pooled =
                    conn.is_stateless_2026() && plan.configured.config.shared != Some(false);
                let (scope, key) = if pooled {
                    (
                        ConnectionScope::Pooled,
                        format!(
                            "http_pool:{}|{}|{}|{}|{digest}",
                            canonical_url_key(&target.url),
                            target.headers_digest,
                            auth_slot_key(&target.url),
                            conn.protocol_version.as_str()
                        ),
                    )
                } else {
                    (
                        session_scope(),
                        format!(
                            "session:{}|{}|{digest}",
                            plan.session_id.unwrap_or("__global__"),
                            plan.server_name
                        ),
                    )
                };
                Ok((LiveConnection::Http(conn), key, scope, handler_id))
            }
        }
    }

    async fn resolve_exec_context(
        &self,
        session_id: Option<&str>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(PathBuf, Arc<EnvMap>, ProjectAccess), Error> {
        let session_info = session_id.and_then(|sid| {
            let state = self.lock_state();
            let attached = state.sessions.get(sid)?;
            let cached_env = attached
                .resolved_env_cache
                .as_ref()
                .filter(|(ts, _)| ts.elapsed() < RESOLVED_ENV_CACHE_TTL)
                .map(|(_, env)| Arc::clone(env));
            Some((
                attached.cwd.clone(),
                attached.access,
                attached.session.upgrade(),
                cached_env,
            ))
        });
        match session_info {
            Some((cwd, access, _, Some(env))) => Ok((cwd, env, access)),
            Some((cwd, access, Some(session), None)) => {
                let child_cancel = self.shutdown_token.child_token();
                let resolve_fut = async {
                    let resolved = session.exec().resolve(&cwd, &child_cancel, &|_| {}).await;
                    Ok(resolved)
                };
                let resolved = match self.race_cancel(resolve_fut, cancel).await {
                    Ok(r) => r,
                    Err(err) => {
                        child_cancel.cancel();
                        return Err(err);
                    }
                };
                if let Some(sid) = session_id
                    && let Some(attached) = self.lock_state().sessions.get_mut(sid)
                {
                    attached.resolved_env_cache = Some((Instant::now(), Arc::clone(&resolved.env)));
                }
                Ok((cwd, resolved.env, access))
            }
            Some((cwd, access, None, None)) => {
                Ok((cwd, Arc::clone(&self.options.base_env), access))
            }
            None => Ok((
                std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
                Arc::clone(&self.options.base_env),
                ProjectAccess::Read,
            )),
        }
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
        let status = {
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

            let mut primary = state
                .record_mut(update.session_id, update.server_name)
                .and_then(apply);

            if update.propagate_pooled
                && let Some(d) = update.digest
            {
                if update.session_id.is_some()
                    && let Some(rec) = state.global_records.get_mut(update.server_name)
                    && rec.pooled
                    && rec.matches_digest(d)
                {
                    let st = apply(rec);
                    if primary.is_none() {
                        primary = st;
                    }
                }
                for (sid, attached) in &mut state.sessions {
                    if update.session_id == Some(sid.as_str()) {
                        continue;
                    }
                    if let Some(rec) = attached.records.get_mut(update.server_name)
                        && rec.pooled
                        && rec.matches_digest(d)
                    {
                        let st = apply(rec);
                        if primary.is_none() {
                            primary = st;
                        }
                    }
                }
            }
            primary
        };
        if let Some(status) = status {
            self.emit(McpEvent::ServerStatusChanged(status));
        }
    }

    pub(super) fn record_auth_required(
        &self,
        session_id: Option<&str>,
        server_name: &str,
        digest: Option<&str>,
        www_authenticate: Option<String>,
        message: String,
    ) {
        let req_scope = www_authenticate
            .as_deref()
            .and_then(extract_scope_from_www_authenticate);
        self.update_server_phase(PhaseUpdate {
            session_id,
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
                self.options.allow_private_http,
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
        session_id: Option<&str>,
        server_name: &str,
        interaction: Arc<dyn LoginInteraction>,
    ) -> Result<McpServerStatus, Error> {
        let credentials = self.options.credentials.clone().ok_or_else(|| {
            Error::Auth("McpManagerOptions::credentials is required for OAuth login".into())
        })?;
        let ResolvedRecord { configured, .. } =
            self.get_effective_record(session_id, server_name)?;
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

        let (_, base_env, _) = self.resolve_exec_context(session_id, None).await?;
        let target = resolve_http_target(
            server_name,
            url,
            headers,
            &base_env,
            self.options.allow_private_http,
        )?;

        let (last_www_auth, required_scope) = {
            let state = self.lock_state();
            state
                .record(session_id, server_name)
                .map(|r| (r.last_www_authenticate.clone(), r.required_scope.clone()))
                .unwrap_or((None, None))
        };

        run_interactive_login(InteractiveLoginParams {
            server_name,
            canonical_url: &target.url,
            oauth: oauth.as_ref(),
            credentials,
            base_env: &base_env,
            client_name: &self.options.client_name,
            host_cimd_url: self.options.oauth_client_metadata_url.as_deref(),
            callback_port: self.options.oauth_callback_port,
            allow_private_http: self.options.allow_private_http,
            last_www_authenticate: last_www_auth.as_deref(),
            required_scope: required_scope.as_deref(),
            interaction,
        })
        .await?;

        self.reset_oauth_slot(&auth_slot_key(&target.url)).await;
        let _ = self.disconnect_server(session_id, server_name).await;
        self.refresh_server(session_id, server_name).await
    }

    pub(crate) async fn logout_server(
        self: &Arc<Self>,
        session_id: Option<&str>,
        server_name: &str,
    ) -> Result<(), Error> {
        let ResolvedRecord { configured, .. } =
            self.get_effective_record(session_id, server_name)?;
        let digest = configured.config_digest.as_str();
        let (_, base_env, _) = self.resolve_exec_context(session_id, None).await?;

        let _ = self.disconnect_server(session_id, server_name).await;

        // Always remove the disk catalog cache unconditionally so logout never leaves stale cache.
        if let Some(cache) = &self.cache {
            cache.remove_async(cache_key_for(server_name, &configured.config));
        }

        if let McpTransportConfig::Http { url, headers, .. } = &configured.config.transport {
            let target = resolve_http_target(
                server_name,
                url,
                headers,
                &base_env,
                self.options.allow_private_http,
            )?;
            let slot = auth_slot_key(&target.url);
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
            let mut statuses = Vec::new();
            let mut affected = Vec::new();
            let clear_rec = |rec: &mut ServerRecord| -> McpServerStatus {
                rec.catalog = None;
                rec.normalized_tools = Arc::from([]);
                rec.active_conn_key = None;
                rec.required_scope = None;
                rec.last_www_authenticate = None;
                rec.phase = McpServerPhase::Cold;
                rec.problem = None;
                rec.status()
            };

            let propagate_pooled = match session_id {
                Some(sid) => {
                    let mut was_pooled = false;
                    if let Some(attached) = state.sessions.get_mut(sid) {
                        attached.skill_readers.retain(|(s, _), _| s != server_name);
                        if let Some(rec) = attached.records.get_mut(server_name) {
                            was_pooled = rec.pooled;
                            statuses.push(clear_rec(rec));
                        }
                        affected.push(sid.to_owned());
                    }
                    was_pooled
                }
                None => true,
            };

            if propagate_pooled {
                if let Some(rec) = state.global_records.get_mut(server_name)
                    && rec.matches_digest(digest)
                    && (session_id.is_none() || rec.pooled)
                {
                    statuses.push(clear_rec(rec));
                }
                for (sid, attached) in &mut state.sessions {
                    if session_id == Some(sid.as_str()) {
                        continue;
                    }
                    if let Some(rec) = attached.records.get_mut(server_name)
                        && rec.matches_digest(digest)
                        && (session_id.is_none() || rec.pooled)
                    {
                        attached.skill_readers.retain(|(s, _), _| s != server_name);
                        let _ = clear_rec(rec);
                        affected.push(sid.clone());
                    }
                }
            }
            (statuses, affected)
        };

        for status in statuses {
            self.emit(McpEvent::ServerStatusChanged(status));
        }
        self.sync_sessions(&affected_sessions).await;
        Ok(())
    }

    pub(crate) async fn disconnect_server(
        &self,
        session_id: Option<&str>,
        server_name: &str,
    ) -> Result<(), Error> {
        let ResolvedRecord {
            configured,
            active_conn_key: active_key,
            ..
        } = self.get_effective_record(session_id, server_name)?;
        let digest = configured.config_digest.as_str();

        // Lock 1: remove matching connections, clear skill readers, and track every cleared record.
        let (conns, cleared_targets) = {
            let mut state = self.lock_state();
            let keys: HashSet<String> = match session_id {
                Some(sid) => state
                    .connections
                    .iter()
                    .filter(|(k, c)| {
                        active_key.as_deref() == Some(k.as_str())
                            || (c.server_name == server_name && c.owner_session() == Some(sid))
                    })
                    .map(|(k, _)| k.clone())
                    .collect(),
                None => state
                    .connections
                    .iter()
                    .filter(|(_, c)| c.server_name == server_name && c.config_digest == digest)
                    .map(|(k, _)| k.clone())
                    .collect(),
            };

            let mut cleared: Vec<(Option<String>, String)> = Vec::new();
            if let Some(rec) = state.global_records.get_mut(server_name)
                && rec
                    .active_conn_key
                    .as_deref()
                    .is_some_and(|k| keys.contains(k))
            {
                rec.active_conn_key = None;
                cleared.push((None, server_name.to_owned()));
            }
            for (sid, attached) in &mut state.sessions {
                let clear_skills = match session_id {
                    Some(target) => sid == target,
                    None => attached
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
                    cleared.push((Some(sid.clone()), server_name.to_owned()));
                }
            }
            if session_id.is_some() && !cleared.iter().any(|(sid, _)| sid.as_deref() == session_id)
            {
                cleared.push((session_id.map(str::to_owned), server_name.to_owned()));
            } else if session_id.is_none() && !cleared.iter().any(|(sid, _)| sid.is_none()) {
                cleared.push((None, server_name.to_owned()));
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
            for (sid, srv) in cleared_targets {
                if let Some(rec) = state.record_mut(sid.as_deref(), &srv)
                    && rec.matches_digest(digest)
                    && rec.active_conn_key.is_none()
                {
                    if let Some(lines) = &last_stderr {
                        rec.last_stderr = lines.clone();
                    }
                    rec.phase = rec.idle_phase();
                    rec.problem = None;
                    statuses.push(rec.status());
                }
            }
            state.prune_stale_locks();
            statuses
        };

        for status in statuses {
            self.emit(McpEvent::ServerStatusChanged(status));
        }
        Ok(())
    }

    /// Connects `server_name` in `session_id` (or globally when `None`) without performing a
    /// redundant catalog fetch if already connected with a loaded catalog.
    pub(crate) async fn connect_server(
        self: &Arc<Self>,
        session_id: Option<&str>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        let resolved = self.get_effective_record(session_id, server_name)?;
        let configured = Arc::clone(&resolved.configured);
        let (managed, freshly_connected) = self
            .ensure_connected_inner(session_id, server_name, Some(resolved), None)
            .await?;
        let needs_catalog = !freshly_connected
            && self
                .lock_state()
                .record(session_id, server_name)
                .is_none_or(|r| r.catalog.is_none());
        if needs_catalog {
            self.fetch_and_update_catalog(session_id, server_name, &configured, &managed)
                .await?;
        }
        self.current_status(session_id, server_name)
    }

    /// Refreshes the live catalog for `server_name` in `session_id` (or globally when `None`).
    /// Skips a second catalog fetch when `ensure_connected` just opened a fresh connection.
    pub(crate) async fn refresh_server(
        self: &Arc<Self>,
        session_id: Option<&str>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        let resolved = self.get_effective_record(session_id, server_name)?;
        let configured = Arc::clone(&resolved.configured);
        let (managed, freshly_connected) = self
            .ensure_connected_inner(session_id, server_name, Some(resolved), None)
            .await?;
        if !freshly_connected {
            self.fetch_and_update_catalog(session_id, server_name, &configured, &managed)
                .await?;
        }
        self.current_status(session_id, server_name)
    }

    /// Refreshes the catalog for the exact live connection matching `handler_id` (works uniformly
    /// for legacy `2025-11-25` HTTP, per-session servers, global servers, and pooled project-only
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
            let target_sid = conn.owner_session().map(str::to_owned);
            let configured = match target_sid.as_deref() {
                Some(sid) => state
                    .record(Some(sid), &conn.server_name)
                    .filter(|r| r.matches_digest(&conn.config_digest))
                    .and_then(|r| r.configured.clone()),
                None => state
                    .global_records
                    .get(&conn.server_name)
                    .filter(|r| r.matches_digest(&conn.config_digest))
                    .and_then(|r| r.configured.clone())
                    .or_else(|| {
                        state.sessions.values().find_map(|a| {
                            a.records
                                .get(&conn.server_name)
                                .filter(|r| r.matches_digest(&conn.config_digest))
                                .and_then(|r| r.configured.clone())
                        })
                    }),
            };
            configured.map(|cfg| (conn, target_sid, cfg))
        };
        if let Some((conn, target_sid, cfg)) = target {
            let _ = self
                .fetch_and_update_catalog(target_sid.as_deref(), &conn.server_name, &cfg, &conn)
                .await;
        }
    }

    fn current_status(
        &self,
        session_id: Option<&str>,
        server_name: &str,
    ) -> Result<McpServerStatus, Error> {
        self.lock_state()
            .record(session_id, server_name)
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
            let mut cleared: Vec<(Option<String>, String, String)> = Vec::new();
            for rec in state.global_records.values_mut() {
                if rec
                    .active_conn_key
                    .as_deref()
                    .is_some_and(|k| keys.contains(k))
                {
                    rec.active_conn_key = None;
                    if let Some(cfg) = &rec.configured {
                        cleared.push((None, rec.name.clone(), cfg.config_digest.clone()));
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
                                Some(sid.clone()),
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
            for (sid, srv, dig) in cleared_targets {
                if let Some(rec) = state.record_mut(sid.as_deref(), &srv)
                    && rec.matches_digest(&dig)
                    && rec.active_conn_key.is_none()
                {
                    rec.phase = rec.idle_phase();
                    rec.problem = None;
                    statuses.push(rec.status());
                }
            }
            state.prune_stale_locks();
            statuses
        };

        for status in statuses {
            self.emit(McpEvent::ServerStatusChanged(status));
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
        let entries: Vec<(String, Option<String>, Arc<ManagedConnection>)> = {
            let state = self.lock_state();
            state
                .connections
                .values()
                .map(|c| {
                    (
                        c.server_name.clone(),
                        c.owner_session().map(str::to_owned),
                        Arc::clone(c),
                    )
                })
                .collect()
        };
        let mut containers = Vec::new();
        let mut meta = Vec::new();
        for (server, sid, conn) in entries {
            if let Ok(guard) = conn.conn.try_read()
                && let Some(container) = guard.as_ref().and_then(LiveConnection::container)
            {
                containers.push(container);
                meta.push((server, sid));
            }
        }
        if containers.is_empty() {
            return Vec::new();
        }
        let mems = Container::memory_batch(&containers);
        meta.into_iter()
            .zip(mems)
            .map(|((server, session_id), pss_bytes)| McpServerMemory {
                server,
                session_id,
                pss_bytes,
            })
            .collect()
    }

    pub(crate) fn server_stderr(&self, session_id: Option<&str>, server_name: &str) -> Vec<String> {
        let (live_conn, fallback) = {
            let state = self.lock_state();
            let rec = state.record(session_id, server_name);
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
