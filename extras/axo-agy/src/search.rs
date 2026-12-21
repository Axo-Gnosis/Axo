//! Lazy, idle-reaped warm `agy acp --agent axo-search` web-search worker and `axo::HostTool`.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axo::exec::host::{ExecSpec, Process};
use axo::{EnvMap, Exposure, HostTool, ProcessSupervisor, ToolFactory};
use axo_acp::adapter::{default_parse_prompt_usage, pick_permission_option};
use axo_acp::protocol::{AcpConnection, InboundHandler, close_session, shutdown_stdio_child};
use axo_acp::schema::{
    ProtocolVersion,
    v1::{
        CancelNotification, ClientCapabilities, ContentBlock, Error as AcpRpcError, Implementation,
        InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
        PermissionOptionKind, PromptRequest, RequestPermissionRequest, RequestPermissionResponse,
        SessionConfigOption, SessionConfigOptionCategory, SessionNotification, SessionUpdate,
        SetSessionConfigOptionRequest, TextContent, ToolKind,
    },
};
use axo_agent::{ExecutionMode, Replay, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::{ThinkingLevel, ToolCall, Usage, UserBlock};
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::adapter::{Agy, agy_acp_args};
use crate::error::Error;

const DEFAULT_SEARCH_MODEL: &str = "gemini-helium";
const DEFAULT_SEARCH_THINKING: ThinkingLevel = ThinkingLevel::Low;
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const INIT_TIMEOUT: Duration = Duration::from_secs(30);
const CANCEL_WAIT: Duration = Duration::from_secs(1);
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_secs(1);
const STDIN_EOF_GRACE: Duration = Duration::from_secs(2);

/// One web-search query routed through [`SearchWorker`].
#[derive(Debug, Clone)]
pub struct SearchRequest {
    pub query: String,
    pub model: Option<String>,
    pub thinking: Option<ThinkingLevel>,
}

/// Answer text and billed token usage returned by [`SearchWorker::search`].
#[derive(Debug, Clone)]
pub struct SearchResult {
    pub text: String,
    pub usage: Usage,
}

/// Registration options for the `axo::HostTool` created by [`build_search_tool`].
#[derive(Debug, Clone)]
pub struct SearchToolOptions {
    pub name: String,
    pub description: String,
    pub model: Option<String>,
    pub thinking: Option<ThinkingLevel>,
    pub exposure: Exposure,
}

impl Default for SearchToolOptions {
    fn default() -> Self {
        Self {
            name: "web_search".into(),
            description: "Search the web using Antigravity's web search specialist and return a concise, cited answer.".into(),
            model: Some(DEFAULT_SEARCH_MODEL.into()),
            thinking: Some(DEFAULT_SEARCH_THINKING),
            exposure: Exposure::Direct,
        }
    }
}

/// Manages one lazy, idle-reaped warm `agy acp --agent axo-search` subprocess.
///
/// Queries are serialized over an async lock; each query creates a fresh ACP session with
/// `mcpServers: []`, configures model and thinking level, streams `agent_message_chunk` text,
/// and closes the session afterward so sessions never accumulate.
pub struct SearchWorker {
    inner: Arc<SearchWorkerInner>,
}

struct SearchWorkerInner {
    binary: PathBuf,
    gemini_dir: PathBuf,
    empty_ws: PathBuf,
    supervisor: Arc<ProcessSupervisor>,
    env: EnvMap,
    idle_timeout: Mutex<Duration>,
    state: tokio::sync::Mutex<WorkerState>,
    reaper: Mutex<Option<JoinHandle<()>>>,
}

struct WorkerState {
    child: Option<WarmChild>,
    generation: u64,
}

impl SearchWorker {
    /// Creates a new lazy [`SearchWorker`] backed by `supervisor`.
    pub fn new(
        binary: PathBuf,
        gemini_dir: PathBuf,
        empty_ws: PathBuf,
        supervisor: Arc<ProcessSupervisor>,
        env: EnvMap,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(SearchWorkerInner {
                binary,
                gemini_dir,
                empty_ws,
                supervisor,
                env,
                idle_timeout: Mutex::new(DEFAULT_IDLE_TIMEOUT),
                state: tokio::sync::Mutex::new(WorkerState {
                    child: None,
                    generation: 0,
                }),
                reaper: Mutex::new(None),
            }),
        })
    }

    /// Overrides the idle timeout after which an unused warm child is gracefully stopped.
    pub fn with_idle_timeout(self: Arc<Self>, idle_timeout: Duration) -> Arc<Self> {
        *self
            .inner
            .idle_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = idle_timeout;
        self
    }

    /// Executes one web search query against the warm `agy --agent axo-search` subprocess.
    pub async fn search(
        &self,
        req: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchResult, Error> {
        if cancel.is_cancelled() {
            return Err(cancelled_error());
        }

        let mut state = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(cancelled_error()),
            guard = self.inner.state.lock() => guard,
        };

        self.inner.disarm_reaper(&mut state);
        let outcome = self.run_search_locked(&mut state, req, &cancel).await;
        if state.child.is_some() {
            self.inner.arm_reaper(&mut state);
        }
        outcome
    }

    /// Gracefully stops the warm `agy` subprocess if one is currently running.
    pub async fn shutdown(&self) {
        let mut state = self.inner.state.lock().await;
        self.inner.disarm_reaper(&mut state);
        if let Some(child) = state.child.take() {
            child.shutdown().await;
        }
    }

    async fn run_search_locked(
        &self,
        state: &mut WorkerState,
        req: SearchRequest,
        cancel: &CancellationToken,
    ) -> Result<SearchResult, Error> {
        let (session_id, config_options) = self.open_session_locked(state, cancel).await?;
        let (outcome, tear_down) = {
            let child = state
                .child
                .as_ref()
                .expect("warm child initialized by open_session_locked");
            execute_on_child(child, &session_id, &config_options, req, cancel).await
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
                    return Err(cancelled_error());
                }
                Err(OpenError::Closed(_)) if reused && attempt == 0 => {
                    debug!("warm agy search child exited before session/new; restarting once");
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
                let mapped = map_acp_error(err);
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

impl Drop for SearchWorker {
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

impl SearchWorkerInner {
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
        let idle_timeout = *self
            .idle_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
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
                debug!("reaping idle agy search subprocess");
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

async fn execute_on_child(
    child: &WarmChild,
    session_id: &str,
    config_options: &[SessionConfigOption],
    req: SearchRequest,
    cancel: &CancellationToken,
) -> (Result<SearchResult, Error>, bool) {
    let model = req.model.as_deref().unwrap_or(DEFAULT_SEARCH_MODEL);
    let thinking = req.thinking.unwrap_or(DEFAULT_SEARCH_THINKING);

    for (config_id, value, category) in [
        ("model", model, SessionConfigOptionCategory::Model),
        (
            "thought_level",
            thinking.as_str(),
            SessionConfigOptionCategory::ThoughtLevel,
        ),
    ] {
        if let Err((err, closed)) = apply_config_option(
            &child.conn,
            session_id,
            config_id,
            value,
            option_advertised(config_options, config_id, category),
            cancel,
        )
        .await
        {
            if !closed && !child.conn.is_closed() {
                close_session(&child.conn, session_id, CLOSE_RPC_TIMEOUT).await;
            }
            return (Err(err), closed || child.conn.is_closed());
        }
    }

    let collected = Arc::new(Mutex::new(String::new()));
    let hook_buf = Arc::clone(&collected);
    let on_update = Arc::new(move |notif: &SessionNotification| {
        if let SessionUpdate::AgentMessageChunk(chunk) = &notif.update
            && let ContentBlock::Text(text) = &chunk.content
            && !text.text.is_empty()
        {
            hook_buf
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_str(&text.text);
        }
    });
    // Drop the unused FIFO receiver; `on_update` runs synchronously on the reader loop
    // before the `session/prompt` response on the same stream.
    let _rx = child
        .conn
        .register_session(session_id.to_owned(), Some(on_update));
    let _unregister = SessionUnregisterGuard {
        conn: &child.conn,
        session_id,
    };

    let prompt_req = PromptRequest::new(
        session_id.to_owned(),
        vec![ContentBlock::Text(TextContent::new(req.query))],
    );
    let prompt_fut = child.conn.request_raw("session/prompt", &prompt_req);
    tokio::pin!(prompt_fut);

    let raced = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        res = &mut prompt_fut => Some(res),
    };

    match raced {
        Some(Ok(raw)) => {
            let text = collected
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if !child.conn.is_closed() {
                close_session(&child.conn, session_id, CLOSE_RPC_TIMEOUT).await;
            }
            let tear_down = child.conn.is_closed();

            let stopped_cancelled = raw
                .get("stopReason")
                .and_then(Value::as_str)
                .is_some_and(|reason| reason == "cancelled");
            if cancel.is_cancelled() || stopped_cancelled {
                return (Err(cancelled_error()), tear_down);
            }

            let usage = default_parse_prompt_usage(
                raw.get("usage").or_else(|| raw.pointer("/_meta/usage")),
            )
            .unwrap_or_default();
            (Ok(SearchResult { text, usage }), tear_down)
        }
        Some(Err(err)) => {
            let closed = err.is_closed();
            if !closed && !child.conn.is_closed() {
                close_session(&child.conn, session_id, CLOSE_RPC_TIMEOUT).await;
            }
            let final_err = if cancel.is_cancelled() {
                cancelled_error()
            } else {
                map_acp_error(err)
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
            if !child.conn.is_closed() {
                close_session(&child.conn, session_id, CLOSE_RPC_TIMEOUT).await;
            }
            (Err(cancelled_error()), !settled || child.conn.is_closed())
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
        () = cancel.cancelled() => return Err((cancelled_error(), false)),
        res = conn.request_raw("session/set_config_option", &req) => res,
    };
    match outcome {
        Ok(_) => Ok(()),
        Err(err) if err.is_closed() => Err((map_acp_error(err), true)),
        Err(axo_acp::Error::Rpc { code, message, .. }) if advertised == Some(false) => {
            debug!(
                config_id,
                value,
                code,
                %message,
                "ignoring unadvertised config option error on search session"
            );
            Ok(())
        }
        Err(err) => Err((map_acp_error(err), false)),
    }
}

fn map_acp_error(err: axo_acp::Error) -> Error {
    match err {
        axo_acp::Error::Json(err) => Error::Json(err),
        axo_acp::Error::Rpc { code, message, .. } => {
            Error::CommandFailed(format!("ACP search RPC error ({code}): {message}"))
        }
        axo_acp::Error::Closed { detail } => {
            Error::CommandFailed(format!("ACP search process exited unexpectedly{detail}"))
        }
        other => Error::CommandFailed(other.to_string()),
    }
}

fn cancelled_error() -> Error {
    Error::CommandFailed("search cancelled".into())
}

// ============================================================================
// Warm ACP Subprocess (reusing axo_acp::protocol::AcpConnection)
// ============================================================================

struct WarmChild {
    process: Process,
    conn: Arc<AcpConnection>,
}

impl WarmChild {
    async fn spawn_and_init(
        inner: &SearchWorkerInner,
        cancel: &CancellationToken,
    ) -> Result<Self, Error> {
        if cancel.is_cancelled() {
            return Err(cancelled_error());
        }
        tokio::fs::create_dir_all(&inner.empty_ws).await?;

        let spec = ExecSpec {
            program: inner.binary.clone(),
            args: agy_acp_args(&inner.gemini_dir, "axo-search"),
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
            return Err(Error::CommandFailed(
                "supervised agy search process did not expose piped stdin".into(),
            ));
        };
        let Some(stdout) = process.stdout.take() else {
            process.container().kill();
            process.close().await;
            return Err(Error::CommandFailed(
                "supervised agy search process did not expose piped stdout".into(),
            ));
        };
        let stderr = process.stderr.take();
        let conn = AcpConnection::spawn(stdin, stdout, stderr, Arc::new(SearchInboundHandler));
        let child = Self { process, conn };

        let init_req = InitializeRequest::new(ProtocolVersion::V1)
            .client_capabilities(ClientCapabilities::new())
            .client_info(Implementation::new(
                "axo-agy-search",
                env!("CARGO_PKG_VERSION"),
            ));

        let init_outcome = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(cancelled_error()),
            res = tokio::time::timeout(
                INIT_TIMEOUT,
                child.conn.request::<_, InitializeResponse>("initialize", &init_req),
            ) => {
                match res {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(err)) => Err(map_acp_error(err)),
                    Err(_) => Err(Error::CommandFailed(format!(
                        "agy search ACP initialize timed out after {}s",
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

struct SearchInboundHandler;

#[async_trait]
impl InboundHandler for SearchInboundHandler {
    async fn handle(&self, method: &str, params: Value) -> Result<Value, AcpRpcError> {
        if method != "session/request_permission" {
            return Err(AcpRpcError::method_not_found());
        }
        let req: RequestPermissionRequest = serde_json::from_value(params)
            .map_err(|err| AcpRpcError::invalid_params().data(Value::String(err.to_string())))?;
        let preferred: &[PermissionOptionKind] = if is_search_tool_allowed(&req) {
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

fn is_search_tool_allowed(req: &RequestPermissionRequest) -> bool {
    if matches!(
        req.tool_call.fields.kind,
        Some(ToolKind::Search | ToolKind::Fetch | ToolKind::Think)
    ) {
        return true;
    }
    if req.tool_call.fields.kind.is_some()
        && !matches!(req.tool_call.fields.kind, Some(ToolKind::Other))
    {
        return false;
    }
    let matches_web_tool = |s: &str| {
        let lower = s.to_ascii_lowercase();
        lower.contains("web_search")
            || lower.contains("web_fetch")
            || lower.contains("google_search")
    };
    req.tool_call
        .fields
        .name
        .as_deref()
        .is_some_and(matches_web_tool)
        || req
            .tool_call
            .fields
            .title
            .as_deref()
            .is_some_and(matches_web_tool)
}

// ============================================================================
// axo::HostTool Wrapper
// ============================================================================

pub(crate) enum SearchTarget {
    Worker(Arc<SearchWorker>),
    Agy(Agy),
}

struct WebSearchTool {
    target: SearchTarget,
    name: String,
    description: String,
    model: Option<String>,
    thinking: Option<ThinkingLevel>,
    parameters: Value,
}

fn search_parameters() -> Value {
    json!({
        "type": "object",
        "properties": {
            "query": { "type": "string" }
        },
        "required": ["query"],
        "additionalProperties": false
    })
}

#[async_trait]
impl Tool for WebSearchTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn nestable(&self) -> bool {
        true
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Parallel
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let query = cx
            .call
            .arguments
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .ok_or_else(|| ToolError("missing non-empty `query` string".into()))?
            .to_owned();

        let req = SearchRequest {
            query,
            model: self.model.clone(),
            thinking: self.thinking,
        };
        let result = match &self.target {
            SearchTarget::Worker(worker) => worker.search(req, cx.cancel).await,
            SearchTarget::Agy(agy) => agy.search(req, cx.cancel).await,
        }
        .map_err(|err| ToolError(err.to_string()))?;

        Ok(ToolOutput {
            content: vec![UserBlock::Text { text: result.text }],
            details: Some(json!({ "usage": result.usage })),
            ..ToolOutput::default()
        })
    }
}

/// Builds an [`axo::HostTool`] backed by `worker` with the given exposure and defaults.
pub fn build_search_tool(worker: Arc<SearchWorker>, opts: SearchToolOptions) -> HostTool {
    build_search_tool_with_target(SearchTarget::Worker(worker), opts)
}

pub(crate) fn build_search_tool_with_target(
    target: SearchTarget,
    opts: SearchToolOptions,
) -> HostTool {
    let tool: Arc<dyn Tool> = Arc::new(WebSearchTool {
        target,
        name: opts.name,
        description: opts.description,
        model: opts.model,
        thinking: opts.thinking,
        parameters: search_parameters(),
    });
    let factory: ToolFactory = Arc::new(move |_session_tools| Arc::clone(&tool));
    let host_tool = match opts.exposure {
        Exposure::Direct => HostTool::direct(factory),
        Exposure::Deferred => HostTool::deferred(factory),
    };
    host_tool.with_origin("axo-agy")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use axo_agent::{Calls, SteerSignal, ToolInvocationId, ToolUpdates};

    fn write_fake_agy_acp_script(dir: &Path) -> PathBuf {
        let script = dir.join("fake-agy-search");
        // Pure POSIX sh fake ACP server (no python/jq dependencies).
        let body = r#"#!/bin/sh
set -eu
LOG_FILE="$FAKE_ACP_LOG"
printf 'START pid=%s args=%s\n' "$$" "$*" >> "$LOG_FILE"
session_seq=0
exit_after_close=0
while IFS= read -r line; do
    [ -z "$line" ] && continue
    id=""
    case "$line" in
        *'"id":'*)
            rest=${line#*\"id\":}
            id=${rest%%[!0-9]*}
            ;;
    esac
    case "$line" in
        *'"method":"initialize"'*)
            printf 'METHOD initialize\n' >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake-agy","version":"1.0.0"},"agentCapabilities":{"sessionCapabilities":{"close":{}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            session_seq=$((session_seq + 1))
            sid="search-sess-$session_seq"
            printf 'METHOD session/new line=%s\n' "$line" >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid"
            ;;
        *'"method":"session/set_config_option"'*)
            printf 'METHOD session/set_config_option line=%s\n' "$line" >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":[]}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            printf 'METHOD session/prompt line=%s\n' "$line" >> "$LOG_FILE"
            rest=${line#*\"sessionId\":\"}
            sid=${rest%%\"*}
            case "$line" in
                *'CANCEL_ME'*)
                    while IFS= read -r next_line; do
                        case "$next_line" in
                            *'"method":"session/cancel"'*)
                                printf 'METHOD session/cancel line=%s\n' "$next_line" >> "$LOG_FILE"
                                printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}\n' "$id"
                                break
                                ;;
                        esac
                    done
                    ;;
                *'EXIT_AFTER_CLOSE'*)
                    exit_after_close=1
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Expiring[%s]"}}}}\n' "$sid" "$sid"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"inputTokens":10,"outputTokens":5,"totalTokens":15}}}\n' "$id"
                    ;;
                *)
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Answer["}}}}\n' "$sid"
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"%s]"}}}}\n' "$sid" "$sid"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"inputTokens":120,"outputTokens":45,"cachedReadTokens":10,"cachedWriteTokens":5,"thoughtTokens":20,"totalTokens":200}}}\n' "$id"
                    ;;
            esac
            ;;
        *'"method":"session/cancel"'*)
            printf 'METHOD session/cancel line=%s\n' "$line" >> "$LOG_FILE"
            ;;
        *'"method":"session/close"'*)
            printf 'METHOD session/close line=%s\n' "$line" >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
            if [ "$exit_after_close" -eq 1 ]; then
                printf 'CRASH pid=%s\n' "$$" >> "$LOG_FILE"
                exit 0
            fi
            ;;
    esac
done
printf 'EOF pid=%s\n' "$$" >> "$LOG_FILE"
"#;
        std::fs::write(&script, body).unwrap();
        let mut perms = std::fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script, perms).unwrap();
        script
    }

    fn test_env(log_path: &Path) -> EnvMap {
        let mut env: EnvMap = std::env::vars_os().collect();
        env.insert(
            OsString::from("FAKE_ACP_LOG"),
            log_path.as_os_str().to_os_string(),
        );
        env
    }

    #[test]
    fn search_tool_metadata_and_schema() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let worker = SearchWorker::new(
            dir.path().join("agy"),
            dir.path().join("gemini"),
            dir.path().join("empty"),
            supervisor,
            EnvMap::new(),
        );

        let default_opts = SearchToolOptions::default();
        assert_eq!(default_opts.name, "web_search");
        assert_eq!(default_opts.model.as_deref(), Some("gemini-helium"));
        assert_eq!(default_opts.thinking, Some(ThinkingLevel::Low));
        assert_eq!(default_opts.exposure, Exposure::Direct);

        let direct = build_search_tool(Arc::clone(&worker), default_opts.clone());
        assert_eq!(direct.exposure, Exposure::Direct);
        assert_eq!(direct.origin.as_deref(), Some("axo-agy"));

        let deferred = build_search_tool(
            Arc::clone(&worker),
            SearchToolOptions {
                exposure: Exposure::Deferred,
                ..default_opts
            },
        );
        assert_eq!(deferred.exposure, Exposure::Deferred);

        let tool = WebSearchTool {
            target: SearchTarget::Worker(worker),
            name: "web_search".into(),
            description: SearchToolOptions::default().description,
            model: Some("gemini-helium".into()),
            thinking: Some(ThinkingLevel::Low),
            parameters: search_parameters(),
        };
        let dummy_call = ToolCall {
            id: "c1".into(),
            name: "web_search".into(),
            arguments: Default::default(),
            arguments_error: None,
            thought_signature: None,
        };
        assert_eq!(tool.name(), "web_search");
        assert!(tool.nestable());
        assert_eq!(tool.execution_mode(), ExecutionMode::Parallel);
        assert_eq!(tool.replay(&dummy_call), Replay::Safe);
        assert_eq!(
            tool.parameters(),
            &json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" }
                },
                "required": ["query"],
                "additionalProperties": false
            })
        );
    }

    #[tokio::test]
    async fn search_worker_reuses_warm_process_and_shuts_down_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let binary = write_fake_agy_acp_script(dir.path());
        let gemini_dir = dir.path().join("gemini-home");
        let empty_ws = dir.path().join("empty-ws");
        let log_path = dir.path().join("acp.log");
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);

        let worker = SearchWorker::new(
            binary,
            gemini_dir.clone(),
            empty_ws.clone(),
            supervisor,
            test_env(&log_path),
        );

        let r1 = worker
            .search(
                SearchRequest {
                    query: "rust edition 2024".into(),
                    model: None,
                    thinking: None,
                },
                CancellationToken::new(),
            )
            .await
            .expect("first search succeeds");
        assert_eq!(r1.text, "Answer[search-sess-1]");
        assert_eq!(r1.usage.input, 120);
        assert_eq!(r1.usage.output, 45);
        assert_eq!(r1.usage.cache_read, 10);
        assert_eq!(r1.usage.cache_write, 5);
        assert_eq!(r1.usage.reasoning, Some(20));
        assert_eq!(r1.usage.total_tokens, 200);

        // Execute second query through the Tool wrapper to verify warm reuse + ToolOutput contract.
        let tool = WebSearchTool {
            target: SearchTarget::Worker(Arc::clone(&worker)),
            name: "web_search".into(),
            description: SearchToolOptions::default().description,
            model: Some("gemini-pro".into()),
            thinking: Some(ThinkingLevel::High),
            parameters: search_parameters(),
        };
        let mut args = axo_ai::JsonMap::new();
        args.insert("query".into(), json!("second query"));
        let cx = ToolContext {
            call: Arc::new(ToolCall {
                id: "call_2".into(),
                name: "web_search".into(),
                arguments: args,
                arguments_error: None,
                thought_signature: None,
            }),
            cancel: CancellationToken::new(),
            updates: ToolUpdates::sink(),
            steer: SteerSignal::never(),
            invocation: ToolInvocationId(1),
            parent: None,
            calls: Calls::none(),
        };
        let out = tool.execute(cx).await.expect("tool execute succeeds");
        assert_eq!(
            out.content,
            vec![UserBlock::Text {
                text: "Answer[search-sess-2]".into()
            }]
        );
        let usage_detail = out
            .details
            .as_ref()
            .and_then(|d| d.get("usage"))
            .expect("details.usage present");
        assert_eq!(usage_detail["totalTokens"], 200);

        worker.shutdown().await;

        let log = std::fs::read_to_string(&log_path).expect("read log");
        let lines: Vec<&str> = log.lines().collect();

        // Warm process started exactly once across both queries and exited cleanly on stdin EOF.
        let starts: Vec<&&str> = lines.iter().filter(|l| l.starts_with("START ")).collect();
        assert_eq!(starts.len(), 1, "expected 1 warm process, log:\n{log}");
        let expected_args = format!(
            "acp --stdio --disable-telemetry --include-default-customizations=false --gemini-dir {} --agent axo-search",
            gemini_dir.display()
        );
        assert!(
            starts[0].contains(&expected_args),
            "unexpected args line: {}",
            starts[0]
        );
        assert!(
            lines.iter().any(|l| l.starts_with("EOF ")),
            "expected clean EOF exit on shutdown, log:\n{log}"
        );

        // Verify exact RPC order: initialize -> (new, set_config x2, prompt, close) x2.
        let methods: Vec<&str> = lines
            .iter()
            .filter_map(|l| l.strip_prefix("METHOD "))
            .map(|rest| rest.split_whitespace().next().unwrap_or(""))
            .collect();
        assert_eq!(
            methods,
            vec![
                "initialize",
                "session/new",
                "session/set_config_option",
                "session/set_config_option",
                "session/prompt",
                "session/close",
                "session/new",
                "session/set_config_option",
                "session/set_config_option",
                "session/prompt",
                "session/close",
            ],
            "unexpected method sequence:\n{log}"
        );

        let new_lines: Vec<&&str> = lines
            .iter()
            .filter(|l| l.starts_with("METHOD session/new "))
            .collect();
        assert_eq!(new_lines.len(), 2);
        for line in new_lines {
            assert!(
                line.contains(r#""mcpServers":[]"#),
                "session/new must pass empty mcpServers: {line}"
            );
            assert!(
                line.contains(&empty_ws.to_string_lossy().into_owned()),
                "session/new must use empty_ws cwd: {line}"
            );
        }

        let cfg_lines: Vec<&&str> = lines
            .iter()
            .filter(|l| l.starts_with("METHOD session/set_config_option "))
            .collect();
        assert!(cfg_lines[0].contains(r#""configId":"model""#));
        assert!(cfg_lines[0].contains(r#""value":"gemini-helium""#));
        assert!(cfg_lines[1].contains(r#""configId":"thought_level""#));
        assert!(cfg_lines[1].contains(r#""value":"low""#));
        assert!(cfg_lines[2].contains(r#""configId":"model""#));
        assert!(cfg_lines[2].contains(r#""value":"gemini-pro""#));
        assert!(cfg_lines[3].contains(r#""configId":"thought_level""#));
        assert!(cfg_lines[3].contains(r#""value":"high""#));
    }

    #[tokio::test]
    async fn search_worker_cancel_and_idle_reap() {
        let dir = tempfile::tempdir().unwrap();
        let binary = write_fake_agy_acp_script(dir.path());
        let log_path = dir.path().join("acp-cancel.log");
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);

        let worker = SearchWorker::new(
            binary,
            dir.path().join("gemini"),
            dir.path().join("empty"),
            supervisor,
            test_env(&log_path),
        )
        .with_idle_timeout(Duration::from_millis(120));

        // 1. Cancellation sends session/cancel and session/close.
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            trigger.cancel();
        });
        let err = worker
            .search(
                SearchRequest {
                    query: "CANCEL_ME".into(),
                    model: None,
                    thinking: None,
                },
                cancel,
            )
            .await
            .expect_err("cancelled search must return Err");
        assert!(
            err.to_string().contains("search cancelled"),
            "unexpected cancel error: {err}"
        );

        // 2. Idle reaper cleanly stops the warm child after 120ms of inactivity.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let log = std::fs::read_to_string(&log_path).expect("read log");
        assert!(
            log.contains("METHOD session/cancel "),
            "expected session/cancel in log:\n{log}"
        );
        assert!(
            log.contains("METHOD session/close "),
            "expected session/close in log:\n{log}"
        );
        assert!(
            log.contains("EOF pid="),
            "expected idle reaper to stop warm child cleanly:\n{log}"
        );

        worker.shutdown().await;
    }

    #[tokio::test]
    async fn search_worker_auto_restarts_after_child_exit() {
        let dir = tempfile::tempdir().unwrap();
        let binary = write_fake_agy_acp_script(dir.path());
        let log_path = dir.path().join("acp-restart.log");
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);

        let worker = SearchWorker::new(
            binary,
            dir.path().join("gemini"),
            dir.path().join("empty"),
            supervisor,
            test_env(&log_path),
        );

        let first = worker
            .search(
                SearchRequest {
                    query: "EXIT_AFTER_CLOSE".into(),
                    model: None,
                    thinking: None,
                },
                CancellationToken::new(),
            )
            .await
            .expect("first search succeeds before child exits");
        assert_eq!(first.text, "Expiring[search-sess-1]");

        // Second search auto-restarts once and gets a fresh session-1 on the restarted process.
        let second = worker
            .search(
                SearchRequest {
                    query: "after crash".into(),
                    model: None,
                    thinking: None,
                },
                CancellationToken::new(),
            )
            .await
            .expect("second search auto-restarts warm child");
        assert_eq!(second.text, "Answer[search-sess-1]");

        worker.shutdown().await;

        let log = std::fs::read_to_string(&log_path).expect("read log");
        let starts: Vec<&str> = log.lines().filter(|l| l.starts_with("START ")).collect();
        assert_eq!(
            starts.len(),
            2,
            "expected 2 process starts after exit:\n{log}"
        );
    }
}
