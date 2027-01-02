//! Connection pooling, lazy startup, idle reaping, and `rmcp::ClientHandler` integration.

mod connect;
mod rpc;
mod session;
mod state;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures::future::join_all;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::Error;

use super::super::{McpEvent, McpManagerOptions, McpServerStatus, McpToolSummary};
use super::cache::{CachedCatalog, DiskCatalogCache};
use super::config::{DEFAULT_CONNECT_TIMEOUT_SECS, McpDiagnostic};
use super::http::build_safe_http_client;

pub(crate) use rpc::McpClientHandler;
pub(crate) use state::{ServerRecord, TargetRef, lock_unpoisoned};

use state::{ManagedConnection, ManagerState, ResolvedRecord};

pub(crate) struct ManagerInner {
    pub(crate) options: McpManagerOptions,
    pub(crate) cache: Option<DiskCatalogCache>,
    pub(crate) allow_private_http: Arc<AtomicBool>,
    pub(crate) connect_timeout: Duration,
    http_client: Mutex<reqwest::Client>,
    /// Serializes config/scope/session reconciliations and attach/detach so concurrent snapshots
    /// never overwrite newer derived state or revert live session layers.
    pub(super) reconcile_lock: tokio::sync::Mutex<()>,
    state: Mutex<ManagerState>,
    next_handler_id: AtomicU64,
    next_scope_id: AtomicU64,
    pub(crate) events: broadcast::Sender<McpEvent>,
    pub(crate) shutdown_token: CancellationToken,
}

impl Drop for ManagerInner {
    fn drop(&mut self) {
        self.shutdown_token.cancel();
        let conns: Vec<Arc<ManagedConnection>> = {
            let mut state = self.lock_state();
            if let Some(task) = state.reaper_task.take() {
                task.abort();
            }
            // Dropping AttachedSession aborts its watcher_task.
            state.sessions.clear();
            state.scopes.clear();
            state.connections.drain().map(|(_, c)| c).collect()
        };
        if !conns.is_empty() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    join_all(conns.into_iter().map(|c| async move { c.close().await })).await;
                });
            } else {
                for conn in conns {
                    conn.conn_cancel.cancel();
                }
            }
        }
    }
}

impl ManagerInner {
    pub(crate) fn new(options: McpManagerOptions) -> Result<Arc<Self>, Error> {
        let connect_timeout = options
            .connect_timeout
            .unwrap_or_else(|| Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS));
        let allow_private_http = Arc::new(AtomicBool::new(options.allow_private_http));
        let http_client =
            build_safe_http_client(Arc::clone(&allow_private_http), connect_timeout)?;
        let cache = options.cache_dir.clone().map(DiskCatalogCache::new);
        let (events, _) = broadcast::channel(256);
        let shutdown_token = CancellationToken::new();

        let inner = Arc::new(Self {
            options,
            cache,
            allow_private_http,
            connect_timeout,
            http_client: Mutex::new(http_client),
            reconcile_lock: tokio::sync::Mutex::new(()),
            state: Mutex::new(ManagerState::new()),
            next_handler_id: AtomicU64::new(1),
            next_scope_id: AtomicU64::new(1),
            events,
            shutdown_token,
        });

        // Start background idle reaper for local stdio servers.
        let weak = Arc::downgrade(&inner);
        let token = inner.shutdown_token.clone();
        let interval = inner
            .options
            .idle_check_interval
            .unwrap_or_else(|| Duration::from_secs(15));
        let reaper = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // skip immediate first tick
            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    _ = ticker.tick() => {
                        let Some(mgr) = weak.upgrade() else { break };
                        mgr.reap_idle_connections().await;
                    }
                }
            }
        });
        inner.lock_state().reaper_task = Some(reaper);

        Ok(inner)
    }

    pub(super) fn lock_state(&self) -> MutexGuard<'_, ManagerState> {
        lock_unpoisoned(&self.state)
    }

    pub(crate) fn allow_private_http(&self) -> bool {
        self.allow_private_http.load(Ordering::Acquire)
    }

    pub(crate) fn http_client(&self) -> reqwest::Client {
        lock_unpoisoned(&self.http_client).clone()
    }

    /// Live-updates `allow_private_http`, resets cached OAuth managers, and when tightening from
    /// `true` to `false` rebuilds the pooled HTTP client and disconnects live HTTP MCP sessions so
    /// no private-network connections remain open.
    pub(crate) async fn set_allow_private_http(&self, allow: bool) -> Result<(), Error> {
        let _reconcile = self.reconcile_lock.lock().await;
        if self.shutdown_token.is_cancelled() {
            return Err(Error::ShutDown);
        }
        let prev = self.allow_private_http.load(Ordering::Acquire);
        if prev == allow {
            return Ok(());
        }

        // Build the replacement client before mutating state so a builder error leaves policy intact.
        let new_client =
            build_safe_http_client(Arc::clone(&self.allow_private_http), self.connect_timeout)?;
        self.allow_private_http.store(allow, Ordering::Release);
        *lock_unpoisoned(&self.http_client) = new_client;

        let (providers, to_close, statuses) = {
            let mut state = self.lock_state();
            let providers: Vec<_> = state.oauth_providers.values().cloned().collect();
            let mut to_close = Vec::new();
            let mut statuses = Vec::new();
            if prev && !allow {
                let http_keys: std::collections::HashSet<String> = state
                    .connections
                    .iter()
                    .filter(|(_, c)| c.is_http)
                    .map(|(k, _)| k.clone())
                    .collect();
                if !http_keys.is_empty() {
                    for k in &http_keys {
                        if let Some(conn) = state.connections.remove(k) {
                            to_close.push(conn);
                        }
                    }
                    let mut clear_if_closed =
                        |target: super::super::McpTarget, rec: &mut ServerRecord| {
                            if rec
                                .active_conn_key
                                .as_deref()
                                .is_some_and(|k| http_keys.contains(k))
                            {
                                rec.active_conn_key = None;
                                rec.phase = rec.idle_phase();
                                rec.problem = None;
                                statuses.push((target, rec.status()));
                            }
                        };
                    for rec in state.global_records.values_mut() {
                        clear_if_closed(super::super::McpTarget::Global, rec);
                    }
                    for (key, scope) in &mut state.scopes {
                        for rec in scope.records.values_mut() {
                            clear_if_closed(super::super::McpTarget::Scope(key.clone()), rec);
                        }
                    }
                    for (sid, attached) in &mut state.sessions {
                        for rec in attached.records.values_mut() {
                            clear_if_closed(super::super::McpTarget::Session(sid.clone()), rec);
                        }
                    }
                    state.prune_stale_locks();
                }
            }
            (providers, to_close, statuses)
        };

        for provider in providers {
            provider.reset().await;
        }
        if !to_close.is_empty() {
            join_all(to_close.into_iter().map(|conn| async move {
                conn.close().await;
            }))
            .await;
        }
        for (target, status) in statuses {
            let _ = self
                .events
                .send(McpEvent::ServerStatusChanged { target, status });
        }
        Ok(())
    }

    pub(super) fn next_handler_id(&self) -> u64 {
        self.next_handler_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) fn next_scope_id(&self) -> u64 {
        self.next_scope_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn emit(&self, event: McpEvent) {
        let _ = self.events.send(event);
    }

    pub(super) fn connect_timeout(&self) -> Duration {
        self.options
            .connect_timeout
            .unwrap_or_else(|| Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS))
    }

    /// Reads the effective server record for `(target, server_name)` strictly from that target.
    pub(super) fn get_effective_record(
        &self,
        target: TargetRef<'_>,
        server_name: &str,
    ) -> Result<ResolvedRecord, Error> {
        let state = self.lock_state();
        if !state.target_exists(target) {
            return Err(match target {
                TargetRef::Scope { key, .. } => Error::ScopeNotFound(key.to_owned()),
                TargetRef::Session(sid) => Error::SessionNotAttached(sid.to_owned()),
                TargetRef::Global => Error::ServerNotFound(server_name.to_owned()),
            });
        }
        let rec = state
            .record(target, server_name)
            .ok_or_else(|| Error::ServerNotFound(server_name.to_owned()))?;
        let configured = rec
            .configured
            .clone()
            .ok_or_else(|| Error::ServerNotFound(server_name.to_owned()))?;
        Ok(ResolvedRecord {
            configured,
            active_conn_key: rec.active_conn_key.clone(),
            protocol_version: rec.protocol_version.clone(),
        })
    }

    pub(crate) fn global_servers(&self) -> Vec<McpServerStatus> {
        self.lock_state()
            .global_records
            .values()
            .map(ServerRecord::status)
            .collect()
    }

    pub(crate) fn scope_servers(&self, scope_key: &str, scope_id: u64) -> Vec<McpServerStatus> {
        self.lock_state()
            .scope_matching(scope_key, Some(scope_id))
            .map(|s| s.records.values().map(ServerRecord::status).collect())
            .unwrap_or_default()
    }

    pub(crate) fn scope_diagnostics(&self, scope_key: &str, scope_id: u64) -> Vec<McpDiagnostic> {
        self.lock_state()
            .scope_matching(scope_key, Some(scope_id))
            .map(state::ProjectScope::all_diagnostics)
            .unwrap_or_default()
    }

    pub(crate) fn session_servers(&self, session_id: &str) -> Vec<McpServerStatus> {
        self.lock_state()
            .sessions
            .get(session_id)
            .map(|a| a.records.values().map(ServerRecord::status).collect())
            .unwrap_or_default()
    }

    pub(crate) fn server_status(
        &self,
        target: TargetRef<'_>,
        server: &str,
    ) -> Option<McpServerStatus> {
        self.lock_state()
            .record(target, server)
            .map(ServerRecord::status)
    }

    pub(crate) fn server_tools(&self, target: TargetRef<'_>, server: &str) -> Vec<McpToolSummary> {
        self.lock_state()
            .record(target, server)
            .map(ServerRecord::tool_summaries)
            .unwrap_or_default()
    }

    pub(crate) fn active_server_names(&self, target: TargetRef<'_>) -> Vec<String> {
        self.lock_state()
            .records(target)
            .into_iter()
            .flat_map(|map| map.iter())
            .filter(|(_, r)| r.is_active())
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub(crate) fn diagnostics(&self) -> Vec<McpDiagnostic> {
        self.lock_state().diagnostics.clone()
    }

    pub(crate) fn session_diagnostics(&self, session_id: &str) -> Vec<String> {
        let state = self.lock_state();
        let Some(attached) = state.sessions.get(session_id) else {
            return Vec::new();
        };
        let mut combined: Vec<String> = Vec::new();
        let discovery = attached
            .scope_key
            .as_deref()
            .and_then(|k| state.scopes.get(k))
            .map(|s| s.discovery_diagnostics.as_slice())
            .unwrap_or(attached.discovery_diagnostics.as_slice());
        for d in discovery.iter().chain(&attached.derived_diagnostics) {
            if !combined.contains(&d.message) {
                combined.push(d.message.clone());
            }
        }
        combined
    }

    /// Returns `(server_name, catalog)` for every active server in `session_id` with a loaded
    /// catalog.
    pub(crate) fn session_catalogs(&self, session_id: &str) -> Vec<(String, Arc<CachedCatalog>)> {
        self.lock_state()
            .sessions
            .get(session_id)
            .map(|attached| {
                attached
                    .records
                    .iter()
                    .filter(|(_, rec)| rec.is_active())
                    .filter_map(|(name, rec)| {
                        rec.catalog.as_ref().map(|c| (name.clone(), Arc::clone(c)))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Returns:
    /// - `None` if `session_id` or `server` is unknown,
    /// - `Some(None)` if `server` exists in `session_id` without a loaded catalog yet,
    /// - `Some(Some(catalog))` if its catalog is loaded.
    pub(crate) fn session_catalog(
        &self,
        session_id: &str,
        server: &str,
    ) -> Option<Option<Arc<CachedCatalog>>> {
        let state = self.lock_state();
        let rec = state.record(TargetRef::Session(session_id), server)?;
        Some(rec.catalog.clone())
    }
}
