//! One lazy, idle-reaped warm `agy acp` subprocess type for ephemeral agents, in two
//! profiles: [`WarmProfile::SEARCH`] (`axo-search`) and [`WarmProfile::COMPLETE`]
//! (`axo-complete`, every tool rejected).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axo::exec::host::{ExecSpec, Process};
use axo::{EnvMap, ProcessSupervisor};
use axo_acp::adapter::{default_parse_prompt_usage, pick_permission_option};
use axo_acp::protocol::{
    AcpConnection, InboundHandler, SessionStreamItem, close_session, shutdown_stdio_child,
};
use axo_acp::schema::{
    ProtocolVersion,
    v1::{
        CancelNotification, ClientCapabilities, ContentBlock, Error as AcpRpcError, Implementation,
        InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
        PermissionOptionKind, PromptRequest, RequestPermissionRequest, RequestPermissionResponse,
        SessionConfigOption, SessionConfigOptionCategory, SessionUpdate,
        SetSessionConfigOptionRequest, TextContent,
    },
};
use axo_ai::{ThinkingLevel, Usage};
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::adapter::agy_acp_args;
use crate::error::Error;
use crate::plugin;
use crate::search::is_search_tool_allowed;

const INIT_TIMEOUT: Duration = Duration::from_secs(30);
const CANCEL_WAIT: Duration = Duration::from_secs(1);
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_secs(1);
const STDIN_EOF_GRACE: Duration = Duration::from_secs(2);

/// Which staged agent a [`WarmAcpWorker`] runs and which tool permissions it grants.
pub(crate) struct WarmProfile {
    /// `agy acp --agent` name staged by [`plugin::stage_base`].
    pub agent: &'static str,
    /// ACP `clientInfo.name`.
    pub client_name: &'static str,
    /// Short name used in errors and logs.
    pub label: &'static str,
    /// Whether to grant one `session/request_permission`.
    pub allow_tool: fn(&RequestPermissionRequest) -> bool,
}

impl WarmProfile {
    /// Read-only web search: grants search, fetch, and think tools.
    pub(crate) const SEARCH: Self = Self {
        agent: "axo-search",
        client_name: "axo-agy-search",
        label: "search",
        allow_tool: is_search_tool_allowed,
    };

    /// Toolless completion: rejects every tool.
    pub(crate) const COMPLETE: Self = Self {
        agent: "axo-complete",
        client_name: "axo-agy-complete",
        label: "completion",
        allow_tool: |_| false,
    };
}

/// Grants or rejects `session/request_permission` per the worker's [`WarmProfile`].
struct ProfileInbound(&'static WarmProfile);

#[async_trait]
impl InboundHandler for ProfileInbound {
    async fn handle(&self, method: &str, params: Value) -> Result<Value, AcpRpcError> {
        if method != "session/request_permission" {
            return Err(AcpRpcError::method_not_found());
        }
        let req: RequestPermissionRequest = serde_json::from_value(params)
            .map_err(|err| AcpRpcError::invalid_params().data(Value::String(err.to_string())))?;
        let preferred: &[PermissionOptionKind] = if (self.0.allow_tool)(&req) {
            &[
                PermissionOptionKind::AllowOnce,
                PermissionOptionKind::AllowAlways,
            ]
        } else {
            &[
                PermissionOptionKind::RejectOnce,
                PermissionOptionKind::RejectAlways,
            ]
        };
        let outcome = pick_permission_option(&req.options, preferred);
        serde_json::to_value(RequestPermissionResponse::new(outcome))
            .map_err(|err| AcpRpcError::internal_error().data(Value::String(err.to_string())))
    }
}

/// Streams each answer text delta.
pub(crate) type OnDelta = Arc<dyn Fn(String) + Send + Sync>;

/// One ephemeral prompt routed through [`WarmAcpWorker`].
#[derive(Debug, Clone)]
pub(crate) struct WarmPromptRequest {
    pub prompt: String,
    pub model: Option<String>,
    pub thinking: Option<ThinkingLevel>,
}

/// Answer text and billed token usage returned by [`WarmAcpWorker`].
#[derive(Debug, Clone)]
pub(crate) struct WarmPromptResult {
    pub text: String,
    pub usage: Usage,
}

/// Manages one lazy, idle-reaped warm `agy acp --agent <agent>` subprocess.
///
/// Requests are serialized over an async lock; each request opens a fresh ACP session with
/// `mcpServers: []`, applies optional model/thinking config options, streams
/// `agent_message_chunk` text, closes the session, and cleans up its on-disk conversation
/// artifacts best-effort so ephemeral sessions never accumulate.
pub(crate) struct WarmAcpWorker {
    inner: Arc<WarmWorkerInner>,
}

struct WarmWorkerInner {
    profile: &'static WarmProfile,
    label: &'static str,
    binary: PathBuf,
    gemini_dir: PathBuf,
    empty_ws: PathBuf,
    supervisor: Arc<ProcessSupervisor>,
    env: EnvMap,
    idle_timeout: Duration,
    state: tokio::sync::Mutex<WorkerState>,
    reaper: Mutex<Option<JoinHandle<()>>>,
}

struct WorkerState {
    child: Option<WarmChild>,
    generation: u64,
}

impl WarmAcpWorker {
    /// `idle_timeout` is how long an unused warm child lives before it is stopped.
    pub(crate) fn new(
        profile: &'static WarmProfile,
        binary: PathBuf,
        gemini_dir: PathBuf,
        empty_ws: PathBuf,
        supervisor: Arc<ProcessSupervisor>,
        env: EnvMap,
        idle_timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(WarmWorkerInner {
                profile,
                label: profile.label,
                binary,
                gemini_dir,
                empty_ws,
                supervisor,
                env,
                idle_timeout,
                state: tokio::sync::Mutex::new(WorkerState {
                    child: None,
                    generation: 0,
                }),
                reaper: Mutex::new(None),
            }),
        })
    }

    pub(crate) async fn run_prompt(
        &self,
        req: WarmPromptRequest,
        on_delta: Option<OnDelta>,
        cancel: CancellationToken,
    ) -> Result<WarmPromptResult, Error> {
        if cancel.is_cancelled() {
            return Err(cancelled_error(self.inner.label));
        }

        let mut state = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(cancelled_error(self.inner.label)),
            guard = self.inner.state.lock() => guard,
        };

        self.inner.disarm_reaper(&mut state);
        let outcome = self
            .run_prompt_locked(&mut state, req, on_delta, &cancel)
            .await;
        if state.child.is_some() {
            self.inner.arm_reaper(&mut state);
        }
        outcome
    }

    pub(crate) async fn shutdown(&self) {
        let mut state = self.inner.state.lock().await;
        self.inner.disarm_reaper(&mut state);
        if let Some(child) = state.child.take() {
            child.shutdown().await;
        }
    }

    async fn run_prompt_locked(
        &self,
        state: &mut WorkerState,
        req: WarmPromptRequest,
        on_delta: Option<OnDelta>,
        cancel: &CancellationToken,
    ) -> Result<WarmPromptResult, Error> {
        let (session_id, config_options) = self.open_session_locked(state, cancel).await?;
        let (outcome, tear_down) = {
            let child = state
                .child
                .as_ref()
                .expect("warm child initialized by open_session_locked");
            execute_on_child(
                child,
                &self.inner.gemini_dir,
                self.inner.label,
                &session_id,
                &config_options,
                req,
                on_delta,
                cancel,
            )
            .await
        };
        if tear_down && let Some(dead) = state.child.take() {
            dead.shutdown().await;
        }
        outcome
    }

    /// Ensures a live, initialized warm child and opens a fresh ACP session (`mcpServers: []`),
    /// auto-restarting the warm child once if a previously reused child exited.
    async fn open_session_locked(
        &self,
        state: &mut WorkerState,
        cancel: &CancellationToken,
    ) -> Result<(String, Vec<SessionConfigOption>), Error> {
        for attempt in 0..2 {
            if let Some(existing) = state.child.as_ref()
                && existing.conn.is_closed()
                && let Some(dead) = state.child.take()
            {
                dead.shutdown().await;
            }

            let reused = state.child.is_some();
            if !reused {
                let fresh = WarmChild::spawn_and_init(&self.inner, cancel).await?;
                state.child = Some(fresh);
            }

            match self.try_new_session(state, cancel).await {
                Ok(session) => return Ok(session),
                Err(OpenError::Cancelled) => {
                    if let Some(child) = state.child.take() {
                        child.shutdown().await;
                    }
                    return Err(cancelled_error(self.inner.label));
                }
                Err(OpenError::Closed(_)) if reused && attempt == 0 => {
                    debug!(
                        worker = self.inner.label,
                        "warm agy child exited before session/new; restarting once"
                    );
                    if let Some(dead) = state.child.take() {
                        dead.shutdown().await;
                    }
                    continue;
                }
                Err(OpenError::Closed(err)) => {
                    if let Some(dead) = state.child.take() {
                        dead.shutdown().await;
                    }
                    return Err(err);
                }
                Err(OpenError::Other(err)) => return Err(err),
            }
        }
        unreachable!("open_session_locked exits within two attempts")
    }

    async fn try_new_session(
        &self,
        state: &WorkerState,
        cancel: &CancellationToken,
    ) -> Result<(String, Vec<SessionConfigOption>), OpenError> {
        let child = state
            .child
            .as_ref()
            .expect("warm child present in try_new_session");
        let new_req = NewSessionRequest::new(self.inner.empty_ws.clone()).mcp_servers(Vec::new());
        let res: NewSessionResponse = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(OpenError::Cancelled),
            res = child.conn.request("session/new", &new_req) => res.map_err(|err| {
                let closed = err.is_closed();
                let mapped = map_acp_error(self.inner.label, err);
                if closed {
                    OpenError::Closed(mapped)
                } else {
                    OpenError::Other(mapped)
                }
            })?,
        };
        Ok((
            res.session_id.0.to_string(),
            res.config_options.unwrap_or_default(),
        ))
    }
}

impl Drop for WarmAcpWorker {
    fn drop(&mut self) {
        if let Some(handle) = self
            .inner
            .reaper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
    }
}

impl WarmWorkerInner {
    fn disarm_reaper(&self, state: &mut WorkerState) {
        state.generation = state.generation.wrapping_add(1);
        if let Some(handle) = self
            .reaper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
    }

    fn arm_reaper(self: &Arc<Self>, state: &mut WorkerState) {
        let idle_timeout = self.idle_timeout;
        state.generation = state.generation.wrapping_add(1);
        let expected_gen = state.generation;
        let weak = Arc::downgrade(self);
        let handle = tokio::spawn(async move {
            tokio::time::sleep(idle_timeout).await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let mut state = inner.state.lock().await;
            if state.generation != expected_gen {
                return;
            }
            if let Some(child) = state.child.take() {
                debug!(worker = inner.label, "reaping idle agy subprocess");
                child.shutdown().await;
            }
        });
        if let Some(prev) = self
            .reaper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(handle)
        {
            prev.abort();
        }
    }
}

enum OpenError {
    Cancelled,
    Closed(Error),
    Other(Error),
}

struct SessionUnregisterGuard<'a> {
    conn: &'a AcpConnection,
    session_id: &'a str,
}

impl Drop for SessionUnregisterGuard<'_> {
    fn drop(&mut self) {
        self.conn.unregister_session(self.session_id);
    }
}

async fn close_and_cleanup(conn: &AcpConnection, gemini_dir: &Path, session_id: &str, label: &str) {
    if !conn.is_closed() {
        close_session(conn, session_id, CLOSE_RPC_TIMEOUT).await;
    }
    if let Err(err) = plugin::cleanup_conversation(gemini_dir, session_id).await {
        debug!(
            worker = label,
            session_id,
            %err,
            "failed to clean up ephemeral agy conversation"
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_on_child(
    child: &WarmChild,
    gemini_dir: &Path,
    label: &str,
    session_id: &str,
    config_options: &[SessionConfigOption],
    req: WarmPromptRequest,
    on_delta: Option<OnDelta>,
    cancel: &CancellationToken,
) -> (Result<WarmPromptResult, Error>, bool) {
    if let Some(model) = req.model.as_deref()
        && let Err((err, closed)) = apply_config_option(
            &child.conn,
            label,
            session_id,
            "model",
            model,
            option_advertised(config_options, "model", SessionConfigOptionCategory::Model),
            cancel,
        )
        .await
    {
        close_and_cleanup(&child.conn, gemini_dir, session_id, label).await;
        return (Err(err), closed || child.conn.is_closed());
    }

    if let Some(thinking) = req.thinking
        && let Err((err, closed)) = apply_config_option(
            &child.conn,
            label,
            session_id,
            "thought_level",
            thinking.as_str(),
            option_advertised(
                config_options,
                "thought_level",
                SessionConfigOptionCategory::ThoughtLevel,
            ),
            cancel,
        )
        .await
    {
        close_and_cleanup(&child.conn, gemini_dir, session_id, label).await;
        return (Err(err), closed || child.conn.is_closed());
    }

    let mut rx = child.conn.register_session(session_id.to_owned(), None);
    let _unregister = SessionUnregisterGuard {
        conn: &child.conn,
        session_id,
    };

    let mut collected = String::new();
    let mut handle_item = |item: SessionStreamItem| {
        if let SessionStreamItem::Update(notif) = item
            && let SessionUpdate::AgentMessageChunk(chunk) = &notif.update
            && let ContentBlock::Text(text) = &chunk.content
            && !text.text.is_empty()
        {
            collected.push_str(&text.text);
            if let Some(cb) = &on_delta {
                cb(text.text.clone());
            }
        }
    };

    let prompt_req = PromptRequest::new(
        session_id.to_owned(),
        vec![ContentBlock::Text(TextContent::new(req.prompt))],
    );
    let prompt_fut = child.conn.request_raw("session/prompt", &prompt_req);
    tokio::pin!(prompt_fut);

    let mut rx_open = true;
    let raced = loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => break None,
            maybe_item = rx.recv(), if rx_open => match maybe_item {
                Some(item) => handle_item(item),
                None => rx_open = false,
            },
            res = &mut prompt_fut => break Some(res),
        }
    };

    match raced {
        Some(Ok(raw)) => {
            while let Ok(item) = rx.try_recv() {
                handle_item(item);
            }
            close_and_cleanup(&child.conn, gemini_dir, session_id, label).await;
            let tear_down = child.conn.is_closed();

            let stopped_cancelled = raw
                .get("stopReason")
                .and_then(Value::as_str)
                .is_some_and(|reason| reason == "cancelled");
            if cancel.is_cancelled() || stopped_cancelled {
                return (Err(cancelled_error(label)), tear_down);
            }

            let usage = default_parse_prompt_usage(
                raw.get("usage").or_else(|| raw.pointer("/_meta/usage")),
            )
            .unwrap_or_default();
            (
                Ok(WarmPromptResult {
                    text: collected,
                    usage,
                }),
                tear_down,
            )
        }
        Some(Err(err)) => {
            let closed = err.is_closed();
            close_and_cleanup(&child.conn, gemini_dir, session_id, label).await;
            let final_err = if cancel.is_cancelled() {
                cancelled_error(label)
            } else {
                map_acp_error(label, err)
            };
            (Err(final_err), closed || child.conn.is_closed())
        }
        None => {
            let _ = child.conn.notify(
                "session/cancel",
                &CancelNotification::new(session_id.to_owned()),
            );
            let settled = tokio::time::timeout(CANCEL_WAIT, &mut prompt_fut)
                .await
                .is_ok();
            close_and_cleanup(&child.conn, gemini_dir, session_id, label).await;
            (
                Err(cancelled_error(label)),
                !settled || child.conn.is_closed(),
            )
        }
    }
}

fn option_advertised(
    options: &[SessionConfigOption],
    id: &str,
    category: SessionConfigOptionCategory,
) -> Option<bool> {
    if options.is_empty() {
        return None;
    }
    Some(
        options
            .iter()
            .any(|opt| opt.id.0.as_ref() == id || opt.category.as_ref() == Some(&category)),
    )
}

async fn apply_config_option(
    conn: &AcpConnection,
    label: &str,
    session_id: &str,
    config_id: &str,
    value: &str,
    advertised: Option<bool>,
    cancel: &CancellationToken,
) -> Result<(), (Error, bool)> {
    let req =
        SetSessionConfigOptionRequest::new(session_id.to_owned(), config_id.to_owned(), value);
    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err((cancelled_error(label), false)),
        res = conn.request_raw("session/set_config_option", &req) => res,
    };
    match outcome {
        Ok(_) => Ok(()),
        Err(err) if err.is_closed() => Err((map_acp_error(label, err), true)),
        Err(axo_acp::Error::Rpc { code, message, .. }) if advertised == Some(false) => {
            debug!(
                worker = label,
                config_id,
                value,
                code,
                %message,
                "ignoring unadvertised config option error on warm session"
            );
            Ok(())
        }
        Err(err) => Err((map_acp_error(label, err), false)),
    }
}

fn map_acp_error(label: &str, err: axo_acp::Error) -> Error {
    match err {
        axo_acp::Error::Json(err) => Error::Json(err),
        axo_acp::Error::Rpc { code, message, .. } => {
            Error::CommandFailed(format!("ACP {label} RPC error ({code}): {message}"))
        }
        axo_acp::Error::Closed { detail } => {
            Error::CommandFailed(format!("ACP {label} process exited unexpectedly{detail}"))
        }
        other => Error::CommandFailed(other.to_string()),
    }
}

fn cancelled_error(label: &str) -> Error {
    Error::CommandFailed(format!("{label} cancelled"))
}

struct WarmChild {
    process: Process,
    conn: Arc<AcpConnection>,
}

impl WarmChild {
    async fn spawn_and_init(
        inner: &WarmWorkerInner,
        cancel: &CancellationToken,
    ) -> Result<Self, Error> {
        if cancel.is_cancelled() {
            return Err(cancelled_error(inner.label));
        }
        tokio::fs::create_dir_all(&inner.empty_ws).await?;

        let spec = ExecSpec {
            program: inner.binary.clone(),
            args: agy_acp_args(&inner.gemini_dir, inner.profile.agent),
            cwd: inner.empty_ws.clone(),
            env: inner.env.clone(),
            sandbox: None,
        };

        let mut process = inner
            .supervisor
            .spawn_piped(spec)
            .await
            .map_err(Error::CommandFailed)?;
        let Some(stdin) = process.stdin.take() else {
            process.container().kill();
            process.close().await;
            return Err(Error::CommandFailed(format!(
                "supervised agy {} process did not expose piped stdin",
                inner.label
            )));
        };
        let Some(stdout) = process.stdout.take() else {
            process.container().kill();
            process.close().await;
            return Err(Error::CommandFailed(format!(
                "supervised agy {} process did not expose piped stdout",
                inner.label
            )));
        };
        let stderr = process.stderr.take();
        let conn = AcpConnection::spawn(
            stdin,
            stdout,
            stderr,
            Arc::new(ProfileInbound(inner.profile)),
        );
        let child = Self { process, conn };

        let init_req = InitializeRequest::new(ProtocolVersion::V1)
            .client_capabilities(ClientCapabilities::new())
            .client_info(Implementation::new(
                inner.profile.client_name,
                env!("CARGO_PKG_VERSION"),
            ));

        let init_outcome = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(cancelled_error(inner.label)),
            res = tokio::time::timeout(
                INIT_TIMEOUT,
                child.conn.request::<_, InitializeResponse>("initialize", &init_req),
            ) => {
                match res {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(err)) => Err(map_acp_error(inner.label, err)),
                    Err(_) => Err(Error::CommandFailed(format!(
                        "agy {} ACP initialize timed out after {}s",
                        inner.label,
                        INIT_TIMEOUT.as_secs()
                    ))),
                }
            }
        };

        if let Err(err) = init_outcome {
            child.shutdown().await;
            return Err(err);
        }

        Ok(child)
    }

    async fn shutdown(self) {
        shutdown_stdio_child(self.process, self.conn, STDIN_EOF_GRACE).await;
    }
}
