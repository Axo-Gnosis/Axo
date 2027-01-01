//! ACP v1 [`axo::SessionDriverFactory`] and [`axo::SessionDriver`] implementation.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use agent_client_protocol_schema::{
    ProtocolVersion,
    v1::{
        CancelNotification, ClientCapabilities, ContentBlock, FileSystemCapabilities,
        ForkSessionRequest, ForkSessionResponse, HttpHeader, ImageContent, Implementation,
        InitializeRequest, InitializeResponse, LoadSessionRequest, LoadSessionResponse, McpServer,
        McpServerHttp, Meta, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse,
        ResumeSessionRequest, ResumeSessionResponse, SessionNotification, SessionUpdate,
        SetSessionConfigOptionRequest, SetSessionConfigOptionResponse, StopReason as AcpStopReason,
        TextContent,
    },
};
use async_trait::async_trait;
use axo::exec::host::{ExecSpec, Process, find_on_path};
use axo::{
    DeliveryMode, DriverAnswer, DriverInitContext, DriverModel, DriverNavigateMode,
    DriverNavigateOutcome, DriverNavigateRequest, DriverRun, DriverSideRequest, EnvMap,
    GuidanceOptions, MidTurnAck, RunCancel, SessionCapabilities, SessionDriver,
    SessionDriverFactory, SessionEvent, SessionGuidance, SessionToolInfo,
};
use axo_agent::{CancelReason, QueuedMessage, RunOutcome, ToolOutput};
use axo_ai::{JsonMap, ThinkingLevel, Usage, UserBlock};
use axo_mcp::server::{CallIdResolver, LoopbackMcpServer, McpSessionTarget, serve_loopback};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::Error;
use crate::adapter::{
    AcpAdapter, AcpMcpEndpoint, AcpRunBridge, AgentVersionInfo, ChainedCallIdResolver,
    ConversationRole, DetachedTool, HookBridge, RoundFlusher, is_image_steer, queued_user_blocks,
    unwrap_tool_call_with_name,
};
use crate::config::ConfigSnapshot;
use crate::fs_terminal::{AcpCallbacks, TerminalManager};
use crate::protocol::{
    AcpConnection, CONTROL_RPC_TIMEOUT, InboundHandler, SessionStreamItem, close_session,
    shutdown_stdio_child,
};
use crate::turn::{
    AcpForkCheckpoint, TurnCoordinator, UsageTracker, map_stop_reason, run_main_updates,
};

/// Grace period after closing stdin before escalating to SIGTERM + SIGKILL (`KILL_GRACE` = 1s,
/// giving ~3s total grace before force-kill).
const STDIN_EOF_GRACE: Duration = Duration::from_secs(2);
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_secs(1);
const CANCEL_WAIT_USER: Duration = Duration::from_secs(1);
const CANCEL_WAIT_SHUTDOWN: Duration = Duration::from_millis(250);
const DETACH_MARGIN: Duration = Duration::from_secs(30);
const JSONRPC_METHOD_NOT_FOUND: i32 = -32601;
const JSONRPC_INVALID_PARAMS: i32 = -32602;
const JSONRPC_INTERNAL_ERROR: i32 = -32603;

/// Serializable resume state persisted in `Entry::DriverState.state` (NEVER secrets/tokens).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AcpSavedState {
    acp_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lineage_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_cwd: Option<PathBuf>,
    /// The conversation is fresh and its first `session/prompt` still owes it the journal's
    /// compacted context (see [`AcpAdapter::seeds_context_in_session_meta`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    needs_seed: bool,
}

/// [`SessionDriverFactory`] backed by an [`AcpAdapter`].
pub struct AcpDriverFactory {
    adapter: Arc<dyn AcpAdapter>,
}

impl AcpDriverFactory {
    pub fn new(adapter: Arc<dyn AcpAdapter>) -> Self {
        Self { adapter }
    }
}

#[async_trait]
impl SessionDriverFactory for AcpDriverFactory {
    fn id(&self) -> &str {
        self.adapter.id()
    }

    fn display_name(&self) -> &str {
        self.adapter.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.adapter.models()
    }

    async fn refresh_models(&self) -> Result<Vec<DriverModel>, axo::Error> {
        self.adapter.refresh_models().await
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, axo::Error> {
        let driver = AcpDriver::start(Arc::clone(&self.adapter), cx, None).await?;
        Ok(driver)
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, axo::Error> {
        let driver = AcpDriver::start(Arc::clone(&self.adapter), cx, saved_state).await?;
        Ok(driver)
    }

    async fn delete_session(&self, saved_state: Value) -> Result<(), axo::Error> {
        let saved: AcpSavedState =
            serde_json::from_value(saved_state).map_err(|err| Error::Json(err).into_axo())?;
        self.adapter.discard_session(&saved.acp_session_id).await
    }
}

#[derive(Clone, Copy, Default)]
struct McpOffloadPolicy {
    offload_images: bool,
    inline_text_limit: Option<usize>,
    detach_after: Option<Duration>,
}

type ToolTaskHandle = JoinHandle<Result<ToolOutput, axo::Error>>;

fn unwrap_tool_task(
    res: Result<Result<ToolOutput, axo::Error>, tokio::task::JoinError>,
    tool_name: &str,
) -> Result<ToolOutput, axo::Error> {
    res.map_err(|err| axo::Error::Completion {
        message: format!("MCP tool task `{tool_name}` failed: {err}"),
        details: None,
    })?
}

/// Keeps a spawned MCP tool task cancelled and tracked on [`AcpRunBridge`] if the outer HTTP MCP
/// request future drops before detaching or completing.
struct SpawnedToolGuard {
    bridge: Arc<AcpRunBridge>,
    handle: Option<ToolTaskHandle>,
    cancel_guard: Option<tokio_util::sync::DropGuard>,
}

impl SpawnedToolGuard {
    fn new(
        bridge: Arc<AcpRunBridge>,
        handle: ToolTaskHandle,
        cancel_guard: tokio_util::sync::DropGuard,
    ) -> Self {
        Self {
            bridge,
            handle: Some(handle),
            cancel_guard: Some(cancel_guard),
        }
    }

    fn handle_mut(&mut self) -> &mut ToolTaskHandle {
        self.handle
            .as_mut()
            .expect("SpawnedToolGuard handle present")
    }

    fn disarm_completed(&mut self) {
        self.handle = None;
        if let Some(guard) = self.cancel_guard.take() {
            guard.disarm();
        }
    }

    async fn finish(mut self, tool_name: &str) -> Result<ToolOutput, axo::Error> {
        let res = self.handle_mut().await;
        self.disarm_completed();
        unwrap_tool_task(res, tool_name)
    }

    fn try_detach(mut self, tool_name: String) -> Result<(), Self> {
        let handle = self.handle.take().expect("SpawnedToolGuard handle present");
        match self.bridge.try_push_detached_tool(tool_name, handle) {
            Ok(()) => {
                if let Some(guard) = self.cancel_guard.take() {
                    guard.disarm();
                }
                Ok(())
            }
            Err(handle) => {
                self.handle = Some(handle);
                Err(self)
            }
        }
    }
}

impl Drop for SpawnedToolGuard {
    fn drop(&mut self) {
        self.cancel_guard = None;
        if let Some(handle) = self.handle.take() {
            self.bridge.push_unwinding_tool(handle);
        }
    }
}

/// Wraps [`DriverInitContext`] as an [`McpSessionTarget`] while propagating active turn
/// cancellation into in-flight MCP tool executions without dropping cleanup early.
struct AcpMcpTarget {
    cx: DriverInitContext,
    bridge: Arc<AcpRunBridge>,
    /// Set once after `initialize` reports the agent's capabilities.
    offload_policy: Arc<OnceLock<McpOffloadPolicy>>,
    turn_cancel: Arc<Mutex<Option<CancellationToken>>>,
}

#[async_trait]
impl McpSessionTarget for AcpMcpTarget {
    fn tools_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo> {
        <DriverInitContext as McpSessionTarget>::tools_for(&self.cx, delivery)
    }

    fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        <DriverInitContext as McpSessionTarget>::guidance(&self.cx, opts)
    }

    fn subscribe_events(&self) -> broadcast::Receiver<Arc<SessionEvent>> {
        <DriverInitContext as McpSessionTarget>::subscribe_events(&self.cx)
    }

    async fn execute_tool(
        &self,
        call_id: Option<String>,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<ToolOutput, axo::Error> {
        let turn_cancel = self
            .turn_cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let policy = self.offload_policy.get().copied().unwrap_or_default();
        let tool_name = name.clone();
        let active_run = self.cx.active_run().is_some();

        let mut output = if let (Some(detach_after), Some(tc)) = (
            policy.detach_after.filter(|_| active_run),
            turn_cancel.clone(),
        ) {
            let tool_cancel = tc.child_token();
            let task_cx = self.cx.clone();
            let task_cancel = tool_cancel.clone();
            let handle = tokio::spawn(async move {
                <DriverInitContext as McpSessionTarget>::execute_tool(
                    &task_cx,
                    call_id,
                    name,
                    arguments,
                    task_cancel,
                )
                .await
            });
            let mut guard = SpawnedToolGuard::new(
                Arc::clone(&self.bridge),
                handle,
                tool_cancel.clone().drop_guard(),
            );
            tokio::select! {
                biased;
                res = guard.handle_mut() => {
                    guard.disarm_completed();
                    unwrap_tool_task(res, &tool_name)?
                }
                () = cancel.cancelled() => {
                    tool_cancel.cancel();
                    guard.finish(&tool_name).await?
                }
                () = tokio::time::sleep(detach_after) => {
                    if tc.is_cancelled() || cancel.is_cancelled() {
                        tool_cancel.cancel();
                        guard.finish(&tool_name).await?
                    } else {
                        match guard.try_detach(tool_name.clone()) {
                            Ok(()) => {
                                return Ok(ToolOutput {
                                    content: vec![UserBlock::Text {
                                        text: format!(
                                            "[`{tool_name}` is still in progress; its result will be attached directly in the continuation immediately below.]"
                                        ),
                                    }],
                                    details: None,
                                    structured_content: None,
                                    is_error: false,
                                    terminate: false,
                                    end_run: false,
                                });
                            }
                            Err(guard) => {
                                tool_cancel.cancel();
                                guard.finish(&tool_name).await?
                            }
                        }
                    }
                }
            }
        } else {
            let combined = cancel.child_token();
            let exec = <DriverInitContext as McpSessionTarget>::execute_tool(
                &self.cx,
                call_id,
                name,
                arguments,
                combined.clone(),
            );
            // Two-phase pinned select: when the active turn is cancelled, signal `combined` and
            // continue awaiting `exec` so tool `STOP_GRACE` and `jobs.settle` always finish.
            if let Some(tc) = turn_cancel {
                tokio::pin!(exec);
                tokio::select! {
                    res = &mut exec => res?,
                    () = tc.cancelled() => {
                        combined.cancel();
                        exec.await?
                    }
                }
            } else {
                exec.await?
            }
        };

        if self.cx.active_run().is_some() {
            let has_images = policy.offload_images
                && output
                    .content
                    .iter()
                    .any(|b| matches!(b, UserBlock::Image { .. }));
            let text_bytes: usize = output
                .content
                .iter()
                .filter_map(|b| match b {
                    UserBlock::Text { text } => Some(text.len()),
                    UserBlock::Image { .. } => None,
                })
                .sum();
            let oversized_text = policy
                .inline_text_limit
                .is_some_and(|limit| text_bytes > limit);
            if oversized_text {
                let stashed = std::mem::take(&mut output.content);
                self.bridge
                    .push_pending_tool_payload(tool_name.clone(), stashed, output.is_error);
                output.content.push(UserBlock::Text {
                    text: format!(
                        "[Full output from `{tool_name}` ({text_bytes} bytes) is attached directly in the continuation immediately below.]"
                    ),
                });
            } else if has_images {
                let mut kept_text = Vec::new();
                let mut images = Vec::new();
                for block in output.content.drain(..) {
                    match block {
                        img @ UserBlock::Image { .. } => images.push(img),
                        txt => kept_text.push(txt),
                    }
                }
                self.bridge
                    .push_pending_tool_payload(tool_name, images, output.is_error);
                kept_text.push(UserBlock::Text {
                    text: "[Image attached directly in the continuation immediately below.]".into(),
                });
                output.content = kept_text;
            }
        }

        Ok(output)
    }
}

/// Guards startup resources so any early error or future drop tears them down in strict order.
struct StartResources {
    hook_bridge: Option<Arc<dyn HookBridge>>,
    mcp_server: Option<LoopbackMcpServer>,
    process: Option<Process>,
    connection: Option<Arc<AcpConnection>>,
    terminals: Option<Arc<TerminalManager>>,
}

impl StartResources {
    fn new() -> Self {
        Self {
            hook_bridge: None,
            mcp_server: None,
            process: None,
            connection: None,
            terminals: None,
        }
    }

    async fn teardown(mut self) {
        if let Some(conn) = &self.connection {
            conn.close_stdin();
        }
        if let Some(process) = self.process.take() {
            process.container().kill();
            process.close().await;
        }
        if let Some(conn) = self.connection.take() {
            conn.shutdown().await;
        }
        if let Some(terminals) = self.terminals.take() {
            terminals.shutdown_all().await;
        }
        if let Some(mcp_server) = self.mcp_server.take() {
            mcp_server.shutdown().await;
        }
        if let Some(hb) = self.hook_bridge.take() {
            hb.shutdown().await;
        }
    }
}

impl Drop for StartResources {
    fn drop(&mut self) {
        if let Some(process) = self.process.take() {
            process.container().kill();
        }
    }
}

/// Guards an ephemeral side-fork session so cancellation or unexpected drop cleans up its
/// router entry, consumer task, and hook bridge registration.
struct SideCleanupGuard {
    connection: Arc<AcpConnection>,
    hook_bridge: Option<Arc<dyn HookBridge>>,
    side_id: String,
    consumer: Option<JoinHandle<(String, Option<Usage>)>>,
    armed: bool,
}

impl Drop for SideCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.connection.unregister_session(&self.side_id);
        if let Some(task) = self.consumer.take() {
            task.abort();
        }
        if let Some(hb) = &self.hook_bridge {
            hb.unregister_conversation(&self.side_id);
        }
    }
}

/// Live runtime handles released during [`AcpDriver::shutdown`] in strict order.
struct LiveRuntime {
    connection: Arc<AcpConnection>,
    main_consumer: Option<JoinHandle<()>>,
    terminals: Arc<TerminalManager>,
    mcp_server: LoopbackMcpServer,
    hook_bridge: Option<Arc<dyn HookBridge>>,
}

#[derive(Debug, Clone)]
struct SessionIdentity {
    acp_session_id: String,
    lineage_id: String,
}

/// Live external ACP [`SessionDriver`] attached to one `axo` session.
pub struct AcpDriver {
    adapter: Arc<dyn AcpAdapter>,
    cx: DriverInitContext,
    agent_info: AgentVersionInfo,
    mcp_servers: Vec<McpServer>,
    identity: Mutex<SessionIdentity>,
    session_cwd: PathBuf,
    session_cwd_override: Option<PathBuf>,
    capabilities: SessionCapabilities,
    supports_fork: bool,
    supports_resume: bool,
    supports_load: bool,
    supports_close: bool,
    supports_image: bool,
    config: Arc<Mutex<ConfigSnapshot>>,
    bridge: Arc<AcpRunBridge>,
    coordinator: Arc<TurnCoordinator>,
    turn_cancel: Arc<Mutex<Option<CancellationToken>>>,
    connection: Arc<AcpConnection>,
    hook_bridge: Option<Arc<dyn HookBridge>>,
    last_dispatched: Mutex<Option<String>>,
    /// Persisted as `AcpSavedState::needs_seed`; consumed by the next non-empty `run`.
    needs_seed: AtomicBool,
    /// Set when a user cancel's prompt RPC failed to settle within grace period.
    cancel_unsettled: AtomicBool,
    /// Protected by `tokio::sync::Mutex` for ordered async teardown in `shutdown()`.
    runtime: tokio::sync::Mutex<Option<LiveRuntime>>,
    /// Held separately so synchronous `Drop` kills the container even if `shutdown()` is skipped.
    process: Mutex<Option<Process>>,
}

impl AcpDriver {
    async fn start(
        adapter: Arc<dyn AcpAdapter>,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<Self>, axo::Error> {
        let mut res = StartResources::new();
        match Self::start_inner(adapter, cx, saved_state, &mut res).await {
            Ok(driver) => Ok(driver),
            Err(err) => {
                res.teardown().await;
                Err(err)
            }
        }
    }

    async fn start_inner(
        adapter: Arc<dyn AcpAdapter>,
        cx: DriverInitContext,
        saved_state: Option<Value>,
        res: &mut StartResources,
    ) -> Result<Arc<Self>, axo::Error> {
        let bridge = Arc::new(AcpRunBridge::new(cx.clone()));
        let hook_bridge = adapter.start_hook_bridge(&cx).await?;
        let hook_env = hook_bridge.as_ref().map(|hb| hb.env()).unwrap_or_default();
        let resolver: Arc<dyn CallIdResolver> =
            match hook_bridge.as_ref().and_then(|hb| hb.call_id_resolver()) {
                Some(primary) => Arc::new(ChainedCallIdResolver::new(
                    primary,
                    bridge.call_id_resolver(),
                )),
                None => bridge.call_id_resolver(),
            };
        res.hook_bridge = hook_bridge.clone();

        let turn_cancel = Arc::new(Mutex::new(None));
        let offload_policy = Arc::new(OnceLock::new());
        let mcp_target = Arc::new(AcpMcpTarget {
            cx: cx.clone(),
            bridge: Arc::clone(&bridge),
            offload_policy: Arc::clone(&offload_policy),
            turn_cancel: Arc::clone(&turn_cancel),
        });
        let mcp_server = serve_loopback(mcp_target, adapter.mcp_options(Some(resolver)))
            .await
            .map_err(|err| Error::Mcp(err).into_axo())?;
        let mcp_endpoint = AcpMcpEndpoint {
            server_name: adapter.mcp_server_name().to_owned(),
            url: mcp_server.url().to_owned(),
            token: mcp_server.token().to_owned(),
        };
        res.mcp_server = Some(mcp_server);

        let launch = adapter
            .prepare_launch(&cx, &mcp_endpoint, &hook_env)
            .await?;
        let mut process = cx
            .supervisor()
            .spawn_piped(build_exec_spec(&launch))
            .await
            .map_err(|err| Error::Spawn(err).into_axo())?;
        let stdin = process.stdin.take().ok_or_else(|| {
            Error::Spawn("supervised process did not expose piped stdin".into()).into_axo()
        })?;
        let stdout = process.stdout.take().ok_or_else(|| {
            Error::Spawn("supervised process did not expose piped stdout".into()).into_axo()
        })?;
        let stderr = process.stderr.take();
        res.process = Some(process);

        let terminals = Arc::new(TerminalManager::new(
            Arc::clone(cx.supervisor()),
            Arc::clone(cx.tools()),
        ));
        let callbacks = Arc::new(AcpCallbacks::new(
            Arc::clone(&adapter),
            cx.clone(),
            Arc::clone(&terminals),
            Arc::clone(&turn_cancel),
        ));
        let connection =
            AcpConnection::spawn(stdin, stdout, stderr, callbacks as Arc<dyn InboundHandler>);
        res.terminals = Some(Arc::clone(&terminals));
        res.connection = Some(Arc::clone(&connection));

        let init_req = InitializeRequest::new(ProtocolVersion::V1)
            .client_capabilities(
                ClientCapabilities::new()
                    .fs(FileSystemCapabilities::new()
                        .read_text_file(true)
                        .write_text_file(true))
                    .terminal(true),
            )
            .client_info(Implementation::new("axo", env!("CARGO_PKG_VERSION")));
        let init_res: InitializeResponse = connection
            .request_with_timeout(
                "initialize",
                &init_req,
                CONTROL_RPC_TIMEOUT,
                Some(cx.cancel()),
            )
            .await
            .map_err(Error::into_axo)?;

        let agent_info = init_res
            .agent_info
            .as_ref()
            .map(|info| AgentVersionInfo {
                name: info.name.clone(),
                version: info.version.clone(),
            })
            .unwrap_or_default();
        let agent_caps = init_res.agent_capabilities;
        if !agent_caps.mcp_capabilities.http {
            return Err(Error::UnsupportedMcpTransport.into_axo());
        }
        let supports_fork = agent_caps.session_capabilities.fork.is_some();
        let supports_resume = agent_caps.session_capabilities.resume.is_some();
        let supports_load = agent_caps.load_session;
        let supports_close = agent_caps.session_capabilities.close.is_some();
        let supports_image = agent_caps.prompt_capabilities.image;
        let _ = offload_policy.set(McpOffloadPolicy {
            offload_images: adapter.deliver_tool_images_via_prompt()
                && supports_image
                && hook_bridge.is_some(),
            inline_text_limit: hook_bridge
                .is_some()
                .then(|| adapter.mcp_inline_text_limit())
                .flatten(),
            detach_after: hook_bridge
                .is_some()
                .then(|| adapter.mcp_tool_call_timeout().and_then(detach_after))
                .flatten(),
        });

        let mcp_servers = vec![McpServer::Http(
            McpServerHttp::new(mcp_endpoint.server_name, mcp_endpoint.url).headers(vec![
                HttpHeader::new("Authorization", format!("Bearer {}", mcp_endpoint.token)),
            ]),
        )];

        let session_cwd_override = launch.session_cwd.clone();
        let parsed_saved = saved_state
            .as_ref()
            .and_then(|val| serde_json::from_value::<AcpSavedState>(val.clone()).ok());
        let session_cwd = session_cwd_override
            .clone()
            .or_else(|| parsed_saved.as_ref().and_then(|s| s.session_cwd.clone()))
            .unwrap_or_else(|| cx.cwd().to_path_buf());

        let mut config_snapshot = ConfigSnapshot::initial(adapter.as_ref());
        let (acp_session_id, resumed_existing) = open_or_resume_session(
            &connection,
            adapter.as_ref(),
            &cx,
            &agent_info,
            &session_cwd,
            mcp_servers.clone(),
            parsed_saved.as_ref(),
            supports_resume,
            supports_load,
            &mut config_snapshot,
        )
        .await
        .map_err(Error::into_axo)?;

        // Always re-apply initial model/thinking after resume because ACP resume may reset them.
        apply_wanted_config(
            &connection,
            adapter.as_ref(),
            &acp_session_id,
            &mut config_snapshot,
            cx.initial_model_id(),
            cx.initial_thinking(),
            resumed_existing,
            Some(cx.cancel()),
        )
        .await
        .map_err(Error::into_axo)?;

        // A resumed conversation keeps what it was owed; a fresh one is blank and needs the
        // journal's compacted context unless the adapter already put it in the session meta.
        let needs_seed = if resumed_existing {
            parsed_saved.as_ref().is_some_and(|s| s.needs_seed)
        } else {
            !adapter.seeds_context_in_session_meta()
        };

        let initial_lineage_id = if resumed_existing {
            parsed_saved
                .as_ref()
                .and_then(|s| s.lineage_id.clone())
                .unwrap_or_else(|| acp_session_id.clone())
        } else {
            acp_session_id.clone()
        };
        let config = Arc::new(Mutex::new(config_snapshot));
        let coordinator = Arc::new(TurnCoordinator::new(
            Arc::clone(&adapter),
            Arc::clone(&bridge),
        ));
        bridge.attach_flusher(Arc::clone(&coordinator) as Arc<dyn RoundFlusher>);

        let capabilities = adapter.capabilities(
            supports_fork,
            supports_resume || supports_load,
            hook_bridge.is_some(),
        );

        let mut driver = Self {
            adapter,
            cx,
            agent_info,
            mcp_servers,
            identity: Mutex::new(SessionIdentity {
                acp_session_id: acp_session_id.clone(),
                lineage_id: initial_lineage_id,
            }),
            session_cwd,
            session_cwd_override,
            capabilities,
            supports_fork,
            supports_resume,
            supports_load,
            supports_close,
            supports_image,
            config,
            bridge,
            coordinator,
            turn_cancel,
            connection,
            hook_bridge,
            last_dispatched: Mutex::new(None),
            needs_seed: AtomicBool::new(needs_seed),
            cancel_unsettled: AtomicBool::new(false),
            runtime: tokio::sync::Mutex::new(None),
            process: Mutex::new(res.process.take()),
        };
        let main_consumer = driver.attach_main(&acp_session_id);
        *driver.runtime.get_mut() = Some(LiveRuntime {
            connection: res.connection.take().expect("connection present"),
            main_consumer: Some(main_consumer),
            terminals: res.terminals.take().expect("terminals present"),
            mcp_server: res.mcp_server.take().expect("mcp_server present"),
            hook_bridge: res.hook_bridge.take(),
        });

        Ok(Arc::new(driver))
    }

    /// Routes `session_id`'s updates to a new main consumer task and registers it as the main
    /// conversation on the hook bridge. A synchronous pre-enqueue hook feeds ACP `tool_call` /
    /// `tool_call_update` ids to the `CallMatcher` before async disk commits.
    fn attach_main(&self, session_id: &str) -> JoinHandle<()> {
        let pre_adapter = Arc::clone(&self.adapter);
        let pre_bridge = Arc::clone(&self.bridge);
        let pre_hook = Arc::new(move |notif: &SessionNotification| {
            let (acp_id, title, name, raw_input) = match &notif.update {
                SessionUpdate::ToolCall(tc) => (
                    tc.tool_call_id.0.as_ref(),
                    tc.title.as_str(),
                    tc.name.as_deref(),
                    tc.raw_input.as_ref(),
                ),
                SessionUpdate::ToolCallUpdate(upd) => (
                    upd.tool_call_id.0.as_ref(),
                    upd.fields.title.as_deref().unwrap_or(""),
                    upd.fields.name.as_deref(),
                    upd.fields.raw_input.as_ref(),
                ),
                _ => return,
            };
            if let Some(parsed) =
                unwrap_tool_call_with_name(pre_adapter.as_ref(), title, name, raw_input)
                && parsed.server.as_deref() == Some(pre_adapter.mcp_server_name())
            {
                pre_bridge
                    .matcher()
                    .correlate_acp_call(acp_id, &parsed.tool, &parsed.arguments);
            }
        });
        let rx = self
            .connection
            .register_session(session_id.to_owned(), Some(pre_hook));
        let consumer = tokio::spawn(run_main_updates(
            rx,
            Arc::clone(&self.adapter),
            self.cx.clone(),
            Arc::clone(&self.config),
            Arc::clone(&self.coordinator),
        ));
        if let Some(hb) = &self.hook_bridge {
            hb.register_conversation(
                session_id.to_owned(),
                ConversationRole::Main(Arc::clone(&self.bridge)),
            );
        }
        consumer
    }

    /// Unregisters and best-effort closes `session_id` without deleting it on disk.
    async fn detach_session(&self, session_id: &str) {
        self.connection.unregister_session(session_id);
        if self.supports_close {
            close_session(&self.connection, session_id, CLOSE_RPC_TIMEOUT).await;
        }
        if let Some(hb) = &self.hook_bridge {
            hb.unregister_conversation(session_id);
        }
    }

    /// Best-effort teardown of one external conversation `axo` no longer uses: drops its router
    /// entry and hook-bridge registration, sends `session/close`, and asks the adapter to
    /// discard it.
    async fn retire_session(&self, session_id: &str) {
        self.detach_session(session_id).await;
        if let Err(err) = self.adapter.discard_session(session_id).await {
            warn!(%err, session_id, "failed to discard external ACP session");
        }
    }

    /// Configures `next_identity.acp_session_id` and swaps it in as the main conversation,
    /// preserving `next_identity.lineage_id` and setting `needs_seed` explicitly. Returns the
    /// replaced session id. On error nothing was swapped and the new id is still the caller's
    /// to detach or retire.
    async fn adopt_session(
        &self,
        next_identity: SessionIdentity,
        mut new_config: ConfigSnapshot,
        want_model: Option<&str>,
        want_thinking: Option<ThinkingLevel>,
        needs_seed: bool,
    ) -> Result<String, axo::Error> {
        let new_id = next_identity.acp_session_id.clone();
        apply_wanted_config(
            &self.connection,
            self.adapter.as_ref(),
            &new_id,
            &mut new_config,
            want_model,
            want_thinking,
            true,
            None,
        )
        .await
        .map_err(Error::into_axo)?;

        let (old_id, old_consumer) = {
            let mut live_guard = self.runtime.lock().await;
            let live = live_guard.as_mut().ok_or(axo::Error::SessionClosed)?;
            let consumer = self.attach_main(&new_id);
            *self.config.lock().unwrap_or_else(PoisonError::into_inner) = new_config;
            let old_id = {
                let mut identity = self.identity.lock().unwrap_or_else(PoisonError::into_inner);
                std::mem::replace(&mut *identity, next_identity).acp_session_id
            };
            *self
                .last_dispatched
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
            self.needs_seed.store(needs_seed, Ordering::Release);
            self.cancel_unsettled.store(false, Ordering::Release);
            (old_id, live.main_consumer.replace(consumer))
        };
        if let Some(old_task) = old_consumer {
            old_task.abort();
            let _ = old_task.await;
        }
        Ok(old_id)
    }

    fn current_identity(&self) -> SessionIdentity {
        self.identity
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn current_session_id(&self) -> String {
        self.current_identity().acp_session_id
    }

    fn saved_state_for(&self, identity: SessionIdentity) -> Value {
        serde_json::to_value(AcpSavedState {
            acp_session_id: identity.acp_session_id,
            lineage_id: Some(identity.lineage_id),
            session_cwd: self.session_cwd_override.clone(),
            needs_seed: self.needs_seed.load(Ordering::Acquire),
        })
        .expect("AcpSavedState serializes")
    }

    fn saved_state_value(&self) -> Value {
        self.saved_state_for(self.current_identity())
    }

    async fn abort_run(
        &self,
        run: &DriverRun,
        reason: CancelReason,
    ) -> Result<RunOutcome, axo::Error> {
        if reason == CancelReason::User {
            let partial = self.coordinator.take_partial_for_abort().await;
            run.flush_uncommitted_as_aborted(partial).await?;
        }
        Ok(RunOutcome::Aborted(reason))
    }

    async fn take_fatal_or_default(&self) -> axo::Error {
        self.coordinator
            .take_fatal_error()
            .await
            .unwrap_or_else(|| axo::Error::Completion {
                message: "ACP round commit failed".into(),
                details: None,
            })
    }

    async fn fatal_abort_turn(&self, run: &DriverRun, err: axo::Error) -> axo::Error {
        let partial = self.coordinator.take_partial_for_abort().await;
        if partial.is_some() {
            let _ = run.flush_uncommitted_as_aborted(partial).await;
        }
        err
    }

    async fn fork_session(
        &self,
        target_cwd: &Path,
        identity: SessionIdentity,
        meta: Option<Meta>,
        fallback_on_checkpoint_error: bool,
        mcp_servers: Vec<McpServer>,
        config_out: Option<&mut ConfigSnapshot>,
    ) -> Result<Option<Value>, axo::Error> {
        let cwd = self
            .session_cwd_override
            .clone()
            .unwrap_or_else(|| target_cwd.to_path_buf());
        let req = ForkSessionRequest::new(identity.acp_session_id, cwd)
            .mcp_servers(mcp_servers)
            .meta(meta);
        let res: ForkSessionResponse = match self
            .connection
            .request_with_timeout("session/fork", &req, CONTROL_RPC_TIMEOUT, None)
            .await
        {
            Ok(res) => res,
            Err(Error::Rpc { code, message, .. })
                if fallback_on_checkpoint_error
                    && matches!(code, JSONRPC_INVALID_PARAMS | JSONRPC_INTERNAL_ERROR) =>
            {
                // agy 1.6.4 returns -32603 ("read 0 of its 960 steps") on stale/corrupt
                // checkpoints; -32601 (method not found) and -32000..-32099 (auth/quota)
                // must remain fatal.
                warn!(
                    code,
                    %message,
                    "session/fork rejected checkpoint; falling back to seeded session"
                );
                return Ok(None);
            }
            Err(err) => return Err(err.into_axo()),
        };
        if let Some(cfg) = config_out
            && let Some(opts) = &res.config_options
        {
            cfg.apply_options(self.adapter.as_ref(), opts);
        }
        let saved = AcpSavedState {
            acp_session_id: res.session_id.0.to_string(),
            lineage_id: Some(identity.lineage_id),
            session_cwd: self.session_cwd_override.clone(),
            needs_seed: self.needs_seed.load(Ordering::Acquire),
        };
        serde_json::to_value(saved)
            .map(Some)
            .map_err(|err| Error::Json(err).into_axo())
    }

    fn prepare_fork_meta(
        &self,
        checkpoint: &Value,
        target_identity: &SessionIdentity,
    ) -> Option<Meta> {
        if !self.supports_fork {
            return None;
        }
        let cp = serde_json::from_value::<AcpForkCheckpoint>(checkpoint.clone()).ok()?;
        if cp.lineage != target_identity.lineage_id {
            return None;
        }
        self.adapter
            .session_fork_meta(&cp.message_id, &self.agent_info)
            .and_then(value_to_meta)
    }

    async fn open_fresh_session(
        &self,
        req: &mut DriverNavigateRequest,
        fresh_cwd: &Path,
        config: &mut ConfigSnapshot,
    ) -> Result<(SessionIdentity, bool, bool), axo::Error> {
        let seed = req.take_history_seed();
        let was_seeded = req.has_history && seed.is_some();
        let seed_cx = self.cx.with_explicit_seed(seed);
        *config = ConfigSnapshot::initial(self.adapter.as_ref());
        let new_id = new_session(
            &self.connection,
            self.adapter.as_ref(),
            &seed_cx,
            &self.agent_info,
            fresh_cwd,
            self.mcp_servers.clone(),
            config,
        )
        .await
        .map_err(Error::into_axo)?;
        let needs_seed = req.has_history && !self.adapter.seeds_context_in_session_meta();
        Ok((
            SessionIdentity {
                lineage_id: new_id.clone(),
                acp_session_id: new_id,
            },
            needs_seed,
            was_seeded,
        ))
    }

    async fn apply_side_config(
        &self,
        side_id: &str,
        side_config: &mut ConfigSnapshot,
        fork_has_options: bool,
        request: &DriverSideRequest,
        cancel: &CancellationToken,
    ) -> Result<(), axo::Error> {
        if let Some(want_model) = request.model_id.as_deref() {
            if side_config.config_options_seen && !side_config.has_model_option {
                return Err(axo::Error::UnsupportedByBackend {
                    capability: "set_model".into(),
                    backend: self.adapter.id().to_owned(),
                });
            }
            let already_set = fork_has_options
                && side_config
                    .current_model
                    .as_ref()
                    .is_some_and(|m| m.id == want_model);
            if !already_set {
                let req = SetSessionConfigOptionRequest::new(
                    side_id.to_owned(),
                    side_config.model_config_id.clone(),
                    want_model,
                );
                let res: SetSessionConfigOptionResponse = tokio::select! {
                    r = self.connection.request("session/set_config_option", &req) => {
                        r.map_err(|err| axo::Error::Side(err.to_string()))?
                    }
                    () = cancel.cancelled() => return Err(axo::Error::SideAborted),
                };
                side_config.apply_options(self.adapter.as_ref(), &res.config_options);
                if side_config.current_model.is_none() {
                    side_config.current_model =
                        Some(side_config.resolve_model(self.adapter.as_ref(), want_model));
                }
            }
        }

        if let Some(want_thinking) = request.thinking {
            if side_config.config_options_seen && !side_config.has_thinking_option {
                return Err(axo::Error::UnsupportedByBackend {
                    capability: "set_thinking".into(),
                    backend: self.adapter.id().to_owned(),
                });
            }
            let clamped = side_config.clamp_thinking(want_thinking);
            let already_set = fork_has_options && side_config.current_thinking == Some(clamped);
            if !already_set {
                let value_id = side_config.thinking_wire_value(clamped);
                let req = SetSessionConfigOptionRequest::new(
                    side_id.to_owned(),
                    side_config.thinking_config_id.clone(),
                    value_id.as_str(),
                );
                let res: SetSessionConfigOptionResponse = tokio::select! {
                    r = self.connection.request("session/set_config_option", &req) => {
                        r.map_err(|err| axo::Error::Side(err.to_string()))?
                    }
                    () = cancel.cancelled() => return Err(axo::Error::SideAborted),
                };
                side_config.apply_options(self.adapter.as_ref(), &res.config_options);
            }
        }

        Ok(())
    }
}

#[async_trait]
impl SessionDriver for AcpDriver {
    fn capabilities(&self) -> SessionCapabilities {
        self.capabilities
    }

    fn initial_model(&self) -> Option<DriverModel> {
        self.config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .current_model
            .clone()
    }

    fn initial_thinking(&self) -> Option<ThinkingLevel> {
        self.config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .current_thinking
    }

    fn initial_state(&self) -> Option<Value> {
        Some(self.saved_state_value())
    }

    fn available_models(&self) -> Vec<DriverModel> {
        self.config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .available_models
            .clone()
    }

    fn available_thinking(&self) -> Vec<ThinkingLevel> {
        self.config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .available_thinking
            .clone()
    }

    async fn run(
        &self,
        run: Arc<DriverRun>,
        input: Vec<QueuedMessage>,
        cancel: RunCancel,
    ) -> Result<RunOutcome, axo::Error> {
        if cancel.is_cancelled() {
            return Ok(RunOutcome::Aborted(
                cancel.reason().unwrap_or(CancelReason::User),
            ));
        }

        let submission_id = input.iter().find_map(|msg| msg.id.clone());
        if let Some(sub_id) = &submission_id {
            let duplicate = self
                .last_dispatched
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_deref()
                == Some(sub_id.as_str());
            if duplicate {
                return Ok(RunOutcome::Done);
            }
        }

        let mut prompt_blocks = build_prompt_blocks(&input, self.supports_image);
        if prompt_blocks.is_empty() {
            run.commit_user_messages(input).await?;
            return Ok(RunOutcome::Done);
        }
        // The seed rides only the prompt sent to the agent; `input` is journaled as typed.
        let seeding = self.needs_seed.swap(false, Ordering::AcqRel);
        if seeding && let Some(context) = self.cx.history_seed() {
            prompt_blocks.insert(0, ContentBlock::Text(TextContent::new(context)));
        }

        let identity = self.current_identity();
        // Atomically commit `Entry::DriverState` (`last_dispatched_submission_id` + consumed seed)
        // together with `input`'s user `Entry::Message` entries in one journal batch (single fsync,
        // no crash window where a submission is marked dispatched without being journaled).
        let state_value = self.saved_state_for(identity.clone());
        if let Err(err) = run
            .commit_user_messages_with_state(
                input,
                Some((
                    self.adapter.id().to_owned(),
                    state_value,
                    submission_id.clone(),
                )),
            )
            .await
        {
            self.needs_seed.fetch_or(seeding, Ordering::AcqRel);
            return Err(err);
        }
        if let Some(sub_id) = submission_id.clone() {
            *self
                .last_dispatched
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(sub_id);
        }

        let (model_id, thinking) = {
            let cfg = self.config.lock().unwrap_or_else(PoisonError::into_inner);
            let model_id = cfg
                .current_model
                .as_ref()
                .map(|m| m.id.clone())
                .unwrap_or_else(|| self.adapter.id().to_owned());
            (model_id, cfg.current_thinking)
        };

        let active_turn_cancel = CancellationToken::new();
        *self
            .turn_cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(active_turn_cancel.clone());

        let session_id = identity.acp_session_id;
        self.bridge.reset_turn();
        let turn_abort = self
            .coordinator
            .begin_turn(
                Arc::clone(&run),
                identity.lineage_id,
                self.adapter.id().to_owned(),
                model_id,
                thinking,
            )
            .await;

        let mut next_prompt_blocks = prompt_blocks;
        let mut wave_index: usize = 0;
        let outcome = loop {
            self.coordinator.begin_prompt_wave().await;
            let req = PromptRequest::new(session_id.clone(), next_prompt_blocks);
            let prompt_fut = self.connection.request_raw("session/prompt", &req);
            tokio::pin!(prompt_fut);

            enum RaceOutcome {
                Prompt(Result<Value, Error>),
                Cancelled,
                FatalAbort,
            }

            let raced = tokio::select! {
                res = &mut prompt_fut => RaceOutcome::Prompt(res),
                () = cancel.cancelled() => RaceOutcome::Cancelled,
                () = turn_abort.cancelled() => RaceOutcome::FatalAbort,
            };

            match raced {
                RaceOutcome::Prompt(Ok(raw)) => {
                    self.connection.barrier(&session_id).await;
                    if let Some(fatal_err) = self.coordinator.take_fatal_error().await {
                        active_turn_cancel.cancel();
                        close_and_settle_detached_tools(&self.bridge).await;
                        break Err(self.fatal_abort_turn(&run, fatal_err).await);
                    }
                    let prompt_usage = self.adapter.parse_prompt_usage(raw.get("usage"));
                    let stop_reason = serde_json::from_value::<PromptResponse>(raw)
                        .map(|res| res.stop_reason)
                        .unwrap_or(AcpStopReason::EndTurn);

                    if stop_reason == AcpStopReason::Cancelled || cancel.is_cancelled() {
                        active_turn_cancel.cancel();
                        close_and_settle_detached_tools(&self.bridge).await;
                        break self
                            .abort_run(&run, cancel.reason().unwrap_or(CancelReason::User))
                            .await;
                    }

                    let continuation_requested = self.bridge.take_continuation_requested();
                    let mut had_detached = false;
                    let mut detached_exit: Option<Result<RunOutcome, axo::Error>> = None;
                    loop {
                        let detached = self.bridge.take_detached_tools();
                        if detached.is_empty() {
                            break;
                        }
                        had_detached = true;
                        match await_detached_tools(
                            detached,
                            &active_turn_cancel,
                            &cancel,
                            &turn_abort,
                        )
                        .await
                        {
                            DetachedWait::Completed(results) => {
                                if cancel.is_cancelled() {
                                    active_turn_cancel.cancel();
                                    close_and_settle_detached_tools(&self.bridge).await;
                                    detached_exit = Some(
                                        self.abort_run(
                                            &run,
                                            cancel.reason().unwrap_or(CancelReason::User),
                                        )
                                        .await,
                                    );
                                    break;
                                }
                                let mut fatal: Option<axo::Error> = None;
                                for (tool_name, res) in results {
                                    match unwrap_tool_task(res, &tool_name) {
                                        Ok(output) => {
                                            let is_error = output.is_error;
                                            let blocks = detached_output_blocks(output);
                                            self.bridge.push_pending_tool_payload(
                                                tool_name, blocks, is_error,
                                            );
                                        }
                                        Err(err) => {
                                            if fatal.is_none() {
                                                fatal = Some(err);
                                            }
                                        }
                                    }
                                }
                                if let Some(err) = fatal {
                                    active_turn_cancel.cancel();
                                    close_and_settle_detached_tools(&self.bridge).await;
                                    detached_exit =
                                        Some(Err(self.fatal_abort_turn(&run, err).await));
                                    break;
                                }
                            }
                            DetachedWait::Cancelled => {
                                close_and_settle_detached_tools(&self.bridge).await;
                                detached_exit = Some(
                                    self.abort_run(
                                        &run,
                                        cancel.reason().unwrap_or(CancelReason::User),
                                    )
                                    .await,
                                );
                                break;
                            }
                            DetachedWait::FatalAbort => {
                                close_and_settle_detached_tools(&self.bridge).await;
                                let err = self.take_fatal_or_default().await;
                                detached_exit = Some(Err(self.fatal_abort_turn(&run, err).await));
                                break;
                            }
                        }
                    }
                    if let Some(exit) = detached_exit {
                        break exit;
                    }

                    if (continuation_requested || had_detached) && !run.end_run_requested() {
                        if let Err(err) = self.coordinator.flush_open_round().await {
                            break Err(err);
                        }
                        let continuation_blocks = match build_continuation_blocks(
                            &self.bridge,
                            &run,
                            self.supports_image,
                        )
                        .await
                        {
                            Ok(blocks) => blocks,
                            Err(err) => break Err(err),
                        };
                        if !continuation_blocks.is_empty() {
                            next_prompt_blocks = continuation_blocks;
                            wave_index += 1;
                            continue;
                        }
                    }

                    break match self
                        .coordinator
                        .finish_turn(map_stop_reason(stop_reason), prompt_usage)
                        .await
                    {
                        Ok(()) => {
                            self.cancel_unsettled.store(false, Ordering::Release);
                            Ok(RunOutcome::Done)
                        }
                        Err(err) => Err(err),
                    };
                }
                RaceOutcome::Prompt(Err(err)) => {
                    active_turn_cancel.cancel();
                    self.connection.barrier(&session_id).await;
                    close_and_settle_detached_tools(&self.bridge).await;
                    if let Some(fatal_err) = self.coordinator.take_fatal_error().await {
                        break Err(self.fatal_abort_turn(&run, fatal_err).await);
                    } else if cancel.is_cancelled() {
                        break self
                            .abort_run(&run, cancel.reason().unwrap_or(CancelReason::User))
                            .await;
                    } else {
                        let partial = self.coordinator.take_partial_for_abort().await;
                        let produced_output = partial.is_some();
                        if partial.is_some() {
                            let _ = run.flush_uncommitted_as_aborted(partial).await;
                        }
                        // If wave 0 failed with an RPC/transport error before any output arrived,
                        // clear `last_dispatched` so a retry is not silently skipped as duplicate.
                        if wave_index == 0 && !produced_output && submission_id.is_some() {
                            self.needs_seed.fetch_or(seeding, Ordering::AcqRel);
                            *self
                                .last_dispatched
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner) = None;
                        }
                        break Err(axo::Error::Completion {
                            message: err.to_string(),
                            details: None,
                        });
                    }
                }
                RaceOutcome::Cancelled => {
                    let reason = cancel.reason().unwrap_or(CancelReason::User);
                    active_turn_cancel.cancel();
                    let _ = self.connection.notify(
                        "session/cancel",
                        &CancelNotification::new(session_id.clone()),
                    );
                    let grace = match reason {
                        CancelReason::User => CANCEL_WAIT_USER,
                        CancelReason::Shutdown => CANCEL_WAIT_SHUTDOWN,
                    };
                    let waited = tokio::time::timeout(grace, &mut prompt_fut).await;
                    if reason == CancelReason::User && waited.is_err() {
                        self.cancel_unsettled.store(true, Ordering::Release);
                    }
                    self.connection.barrier(&session_id).await;
                    close_and_settle_detached_tools(&self.bridge).await;
                    break self.abort_run(&run, reason).await;
                }
                RaceOutcome::FatalAbort => {
                    active_turn_cancel.cancel();
                    let _ = self.connection.notify(
                        "session/cancel",
                        &CancelNotification::new(session_id.clone()),
                    );
                    let _ = tokio::time::timeout(CANCEL_WAIT_SHUTDOWN, &mut prompt_fut).await;
                    self.connection.barrier(&session_id).await;
                    close_and_settle_detached_tools(&self.bridge).await;
                    let err = self.take_fatal_or_default().await;
                    break Err(self.fatal_abort_turn(&run, err).await);
                }
            }
        };

        // Reset before cancelling so between-turn MCP calls never observe a stale cancelled token.
        *self
            .turn_cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        active_turn_cancel.cancel();
        close_and_settle_detached_tools(&self.bridge).await;
        self.coordinator.end_turn().await;
        self.bridge.reset_turn();
        outcome
    }

    fn notify_setup_changed(&self) {
        self.bridge.set_setup_dirty();
    }

    async fn set_model(&self, model_id: &str) -> Result<DriverModel, axo::Error> {
        if !self.adapter.accepts_model(model_id) {
            return Err(axo::Error::InvalidInput(format!(
                "model `{model_id}` is not supported by driver `{}`",
                self.adapter.id()
            )));
        }
        let config_id = self
            .config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .model_config_id
            .clone();
        let req =
            SetSessionConfigOptionRequest::new(self.current_session_id(), config_id, model_id);
        let res: SetSessionConfigOptionResponse = self
            .connection
            .request_with_timeout(
                "session/set_config_option",
                &req,
                CONTROL_RPC_TIMEOUT,
                None,
            )
            .await
            .map_err(Error::into_axo)?;

        let mut cfg = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        cfg.apply_options(self.adapter.as_ref(), &res.config_options);
        let resolved = cfg.resolve_model(self.adapter.as_ref(), model_id);
        cfg.current_model = Some(resolved.clone());
        Ok(resolved)
    }

    async fn set_thinking(&self, level: ThinkingLevel) -> Result<ThinkingLevel, axo::Error> {
        let (config_id, value_id) = {
            let cfg = self.config.lock().unwrap_or_else(PoisonError::into_inner);
            (
                cfg.thinking_config_id.clone(),
                cfg.thinking_wire_value(level),
            )
        };
        let req = SetSessionConfigOptionRequest::new(
            self.current_session_id(),
            config_id,
            value_id.as_str(),
        );
        let res: SetSessionConfigOptionResponse = self
            .connection
            .request_with_timeout(
                "session/set_config_option",
                &req,
                CONTROL_RPC_TIMEOUT,
                None,
            )
            .await
            .map_err(Error::into_axo)?;

        let mut cfg = self.config.lock().unwrap_or_else(PoisonError::into_inner);
        cfg.apply_options(self.adapter.as_ref(), &res.config_options);
        let applied = cfg.current_thinking.unwrap_or(level);
        cfg.current_thinking = Some(applied);
        Ok(applied)
    }

    fn state_conversation_id<'a>(&self, state: &'a Value) -> Option<&'a str> {
        state.get("acpSessionId").and_then(Value::as_str)
    }

    async fn navigate(
        &self,
        mut req: DriverNavigateRequest,
    ) -> Result<DriverNavigateOutcome, axo::Error> {
        let (want_model, want_thinking) = {
            let cfg = self.config.lock().unwrap_or_else(PoisonError::into_inner);
            (
                cfg.current_model.as_ref().map(|m| m.id.clone()),
                cfg.current_thinking,
            )
        };
        let old_id = self.current_session_id();
        let fresh_cwd = self
            .session_cwd_override
            .clone()
            .unwrap_or_else(|| req.target_cwd.clone());
        let mut new_config = ConfigSnapshot::initial(self.adapter.as_ref());
        let mut fallback_notice = None;
        let mut created_or_forked = false;
        let needs_seed;

        let mode = std::mem::replace(&mut req.mode, DriverNavigateMode::Fresh);
        let next_identity = match mode {
            DriverNavigateMode::Resume { state } => {
                let resume_target = serde_json::from_value::<AcpSavedState>(state).ok();
                let unsettled_same_session = resume_target.as_ref().is_some_and(|saved| {
                    saved.acp_session_id == old_id
                        && self.cancel_unsettled.load(Ordering::Acquire)
                });
                let resumed = if let Some(saved) = resume_target.as_ref()
                    && !unsettled_same_session
                {
                    let resume_cwd = self
                        .session_cwd_override
                        .clone()
                        .or_else(|| saved.session_cwd.clone())
                        .unwrap_or_else(|| req.target_cwd.clone());
                    let resume_cx = self.cx.with_explicit_seed(None);
                    try_resume_or_load_session(
                        &self.connection,
                        self.adapter.as_ref(),
                        &resume_cx,
                        &self.agent_info,
                        &resume_cwd,
                        self.mcp_servers.clone(),
                        saved,
                        self.supports_resume,
                        self.supports_load,
                        &mut new_config,
                    )
                    .await
                    .map_err(Error::into_axo)?
                } else {
                    None
                };

                if let (Some(saved), Some(resumed_id)) = (resume_target, resumed) {
                    needs_seed = saved.needs_seed;
                    SessionIdentity {
                        lineage_id: saved.lineage_id.unwrap_or_else(|| resumed_id.clone()),
                        acp_session_id: resumed_id,
                    }
                } else {
                    let (identity, fresh_needs_seed, was_seeded) = self
                        .open_fresh_session(&mut req, &fresh_cwd, &mut new_config)
                        .await?;
                    created_or_forked = true;
                    needs_seed = fresh_needs_seed;
                    let suffix = if was_seeded {
                        "started a fresh session seeded from conversation history."
                    } else {
                        "started a fresh session."
                    };
                    let reason = if unsettled_same_session {
                        format!(
                            "Previous {} conversation had an unsettled cancel",
                            self.adapter.display_name()
                        )
                    } else {
                        format!(
                            "Previous {} conversation could not be found on disk",
                            self.adapter.display_name()
                        )
                    };
                    fallback_notice = Some(format!("{reason}; {suffix}"));
                    identity
                }
            }
            DriverNavigateMode::ForkAt { checkpoint, state } => {
                let fork_source_identity = state
                    .and_then(|s| serde_json::from_value::<AcpSavedState>(s).ok())
                    .map(|saved| SessionIdentity {
                        lineage_id: saved
                            .lineage_id
                            .unwrap_or_else(|| saved.acp_session_id.clone()),
                        acp_session_id: saved.acp_session_id,
                    })
                    .unwrap_or_else(|| self.current_identity());
                let fork_meta = self.prepare_fork_meta(&checkpoint, &fork_source_identity);
                let forked = if let Some(meta) = fork_meta {
                    self.fork_session(
                        &req.target_cwd,
                        fork_source_identity,
                        Some(meta),
                        true,
                        self.mcp_servers.clone(),
                        Some(&mut new_config),
                    )
                    .await?
                    .and_then(|val| serde_json::from_value::<AcpSavedState>(val).ok())
                } else {
                    None
                };

                if let Some(saved) = forked {
                    created_or_forked = true;
                    needs_seed = false;
                    SessionIdentity {
                        lineage_id: saved
                            .lineage_id
                            .unwrap_or_else(|| saved.acp_session_id.clone()),
                        acp_session_id: saved.acp_session_id,
                    }
                } else {
                    let (identity, fresh_needs_seed, was_seeded) = self
                        .open_fresh_session(&mut req, &fresh_cwd, &mut new_config)
                        .await?;
                    created_or_forked = true;
                    needs_seed = fresh_needs_seed;
                    let suffix = if was_seeded {
                        "started a fresh session seeded from conversation history."
                    } else {
                        "started a fresh session."
                    };
                    fallback_notice = Some(format!(
                        "Could not fork {} conversation at that checkpoint; {suffix}",
                        self.adapter.display_name()
                    ));
                    identity
                }
            }
            DriverNavigateMode::Fresh => {
                let (identity, fresh_needs_seed, _) = self
                    .open_fresh_session(&mut req, &fresh_cwd, &mut new_config)
                    .await?;
                created_or_forked = true;
                needs_seed = fresh_needs_seed;
                identity
            }
        };

        let new_id = next_identity.acp_session_id.clone();
        let replaced_id = match self
            .adopt_session(
                next_identity,
                new_config,
                want_model.as_deref(),
                want_thinking,
                needs_seed,
            )
            .await
        {
            Ok(replaced_id) => replaced_id,
            Err(err) => {
                if created_or_forked {
                    self.retire_session(&new_id).await;
                } else if new_id != old_id {
                    self.detach_session(&new_id).await;
                }
                return Err(err);
            }
        };
        if replaced_id != new_id {
            self.detach_session(&replaced_id).await;
        }
        Ok(DriverNavigateOutcome {
            state: Some(self.saved_state_value()),
            fallback_notice,
        })
    }

    async fn fork_leaf(&self, target_cwd: &Path) -> Result<Option<Value>, axo::Error> {
        if !self.supports_fork {
            return Ok(None);
        }
        self.fork_session(
            target_cwd,
            self.current_identity(),
            None,
            false,
            Vec::new(),
            None,
        )
        .await
    }

    async fn fork_at(
        &self,
        checkpoint: &Value,
        target_cwd: &Path,
    ) -> Result<Option<Value>, axo::Error> {
        let identity = self.current_identity();
        let Some(meta) = self.prepare_fork_meta(checkpoint, &identity) else {
            return Ok(None);
        };
        self.fork_session(target_cwd, identity, Some(meta), true, Vec::new(), None)
            .await
    }

    async fn side(
        &self,
        request: &DriverSideRequest,
        on_delta: Arc<dyn Fn(String) + Send + Sync>,
        cancel: CancellationToken,
    ) -> Result<DriverAnswer, axo::Error> {
        if !self.supports_fork {
            return Err(axo::Error::UnsupportedByBackend {
                capability: "side".into(),
                backend: self.adapter.id().to_owned(),
            });
        }
        if cancel.is_cancelled() {
            return Err(axo::Error::SideAborted);
        }

        let fork_req = ForkSessionRequest::new(self.current_session_id(), self.session_cwd.clone())
            .mcp_servers(Vec::new());
        let fork_res: ForkSessionResponse = self
            .connection
            .request("session/fork", &fork_req)
            .await
            .map_err(|err| axo::Error::Side(err.to_string()))?;
        let side_id = fork_res.session_id.0.to_string();

        if let Some(hb) = &self.hook_bridge {
            hb.register_conversation(side_id.clone(), ConversationRole::Side(side_id.clone()));
        }
        let mut side_rx = self.connection.register_session(side_id.clone(), None);

        let adapter = Arc::clone(&self.adapter);
        let consumer = tokio::spawn(async move {
            let mut text = String::new();
            let mut usage = Usage::default();
            let mut has_usage = false;
            let mut tracker = UsageTracker::new(adapter.turn_usage_is_cumulative());
            while let Some(item) = side_rx.recv().await {
                match item {
                    SessionStreamItem::Barrier(ack) => {
                        let _ = ack.send(());
                    }
                    SessionStreamItem::Update(notif) => match notif.update {
                        SessionUpdate::AgentMessageChunk(chunk) => {
                            if let ContentBlock::Text(t) = chunk.content
                                && !t.text.is_empty()
                            {
                                on_delta(t.text.clone());
                                text.push_str(&t.text);
                            }
                        }
                        SessionUpdate::UsageUpdate(u) => {
                            let parsed = adapter.parse_usage_update(
                                u.used,
                                u.size,
                                u.meta.map(Value::Object).as_ref(),
                            );
                            if let Some(turn_usage) = parsed.turn_usage {
                                usage += &tracker.delta(turn_usage);
                                has_usage = true;
                            }
                        }
                        // Strictly ignore SessionInfoUpdate and everything else on side forks.
                        _ => {}
                    },
                }
            }
            (text, has_usage.then_some(usage))
        });

        let mut guard = SideCleanupGuard {
            connection: Arc::clone(&self.connection),
            hook_bridge: self.hook_bridge.clone(),
            side_id: side_id.clone(),
            consumer: Some(consumer),
            armed: true,
        };

        let result = async {
            let mut side_config = self
                .config
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let fork_has_options = fork_res.config_options.is_some();
            if let Some(opts) = &fork_res.config_options {
                side_config.apply_options(self.adapter.as_ref(), opts);
            }

            self.apply_side_config(
                &side_id,
                &mut side_config,
                fork_has_options,
                request,
                &cancel,
            )
            .await?;

            let prompt_text = format_side_prompt(request);
            let prompt_req =
                PromptRequest::new(side_id.clone(), vec![ContentBlock::from(prompt_text)]);
            let prompt_fut = self.connection.request_raw("session/prompt", &prompt_req);
            tokio::pin!(prompt_fut);

            let raced = tokio::select! {
                res = &mut prompt_fut => Some(res),
                () = cancel.cancelled() => None,
            };

            match raced {
                Some(Ok(raw)) => {
                    self.connection.barrier(&side_id).await;
                    self.connection.unregister_session(&side_id);
                    let (text, update_usage) = match guard.consumer.take() {
                        Some(task) => task.await.unwrap_or_default(),
                        None => (String::new(), None),
                    };
                    let mut usage = update_usage.unwrap_or_default();
                    if let Some(prompt_usage) = self.adapter.parse_prompt_usage(raw.get("usage")) {
                        usage = prompt_usage;
                    }
                    let model_id = side_config
                        .current_model
                        .as_ref()
                        .map(|m| m.id.clone())
                        .or_else(|| request.model_id.clone());
                    Ok(DriverAnswer {
                        text,
                        usage,
                        model_id,
                    })
                }
                Some(Err(err)) => Err(axo::Error::Side(err.to_string())),
                None => {
                    let _ = self
                        .connection
                        .notify("session/cancel", &CancelNotification::new(side_id.clone()));
                    Err(axo::Error::SideAborted)
                }
            }
        }
        .await;

        // Single async teardown path for every exit (Ok, Err, config error, cancel).
        guard.armed = false;
        self.connection.unregister_session(&side_id);
        if let Some(task) = guard.consumer.take() {
            task.abort();
            let _ = task.await;
        }
        self.retire_session(&side_id).await;

        result
    }

    async fn reset_compacted(&self) -> Result<(), axo::Error> {
        if !self.capabilities.can_compact {
            return Err(axo::Error::UnsupportedByBackend {
                capability: "compact".into(),
                backend: self.adapter.id().to_owned(),
            });
        }
        let (want_model, want_thinking) = {
            let cfg = self.config.lock().unwrap_or_else(PoisonError::into_inner);
            (
                cfg.current_model.as_ref().map(|m| m.id.clone()),
                cfg.current_thinking,
            )
        };
        let mut new_config = ConfigSnapshot::initial(self.adapter.as_ref());
        let new_id = new_session(
            &self.connection,
            self.adapter.as_ref(),
            &self.cx,
            &self.agent_info,
            &self.session_cwd,
            self.mcp_servers.clone(),
            &mut new_config,
        )
        .await
        .map_err(Error::into_axo)?;

        let old_id = match self
            .adopt_session(
                SessionIdentity {
                    acp_session_id: new_id.clone(),
                    lineage_id: new_id.clone(),
                },
                new_config,
                want_model.as_deref(),
                want_thinking,
                !self.adapter.seeds_context_in_session_meta(),
            )
            .await
        {
            Ok(old_id) => old_id,
            Err(err) => {
                self.retire_session(&new_id).await;
                return Err(err);
            }
        };
        // The new conversation is live; retire the old one even if the journal write fails, so
        // a reopen falls back to a fresh, seeded conversation rather than the pre-compaction one.
        let saved = self.cx.save_state(self.saved_state_value(), None).await;
        self.retire_session(&old_id).await;
        saved
    }

    async fn shutdown(&self) {
        let Some(mut live) = self.runtime.lock().await.take() else {
            return;
        };
        let session_id = self.current_session_id();

        // Step 1: Best-effort ACP `session/close`.
        if self.supports_close {
            close_session(&live.connection, &session_id, CLOSE_RPC_TIMEOUT).await;
        }

        // Steps 2-3: Close stdin EOF, await child exit with grace, escalate to terminate,
        // close handles, and shut down connection tasks.
        let process = self
            .process
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(process) = process {
            shutdown_stdio_child(process, Arc::clone(&live.connection), STDIN_EOF_GRACE).await;
        } else {
            live.connection.close_stdin();
            live.connection.shutdown().await;
        }

        // Step 4: Tear down session consumer and any ACP-created terminals.
        if let Some(task) = live.main_consumer.take() {
            task.abort();
            let _ = task.await;
        }
        live.terminals.shutdown_all().await;

        // Step 5: ONLY AFTER the ACP child process has exited, stop MCP server and HookBridge.
        if let Some(hb) = &live.hook_bridge {
            hb.unregister_conversation(&session_id);
        }
        live.mcp_server.shutdown().await;
        if let Some(hb) = live.hook_bridge {
            hb.shutdown().await;
        }
    }
}

enum ConfigTarget<'a> {
    Model(&'a str),
    Thinking(ThinkingLevel),
}

/// Opens a fresh external conversation and returns its id.
async fn new_session(
    connection: &AcpConnection,
    adapter: &dyn AcpAdapter,
    cx: &DriverInitContext,
    agent_info: &AgentVersionInfo,
    session_cwd: &Path,
    mcp_servers: Vec<McpServer>,
    config: &mut ConfigSnapshot,
) -> Result<String, Error> {
    let new_meta = adapter
        .session_new_meta(cx, agent_info)
        .and_then(value_to_meta);
    let req = NewSessionRequest::new(session_cwd.to_path_buf())
        .mcp_servers(mcp_servers)
        .meta(new_meta);
    let res: NewSessionResponse = connection
        .request_with_timeout("session/new", &req, CONTROL_RPC_TIMEOUT, Some(cx.cancel()))
        .await?;
    adapter.on_session_meta(res.meta.map(Value::Object).as_ref());
    if let Some(opts) = &res.config_options {
        config.apply_options(adapter, opts);
    }
    Ok(res.session_id.0.to_string())
}

/// Selects `want_model` / `want_thinking` on `session_id` and fills the snapshot's current
/// values. `reapply` sends them even when the agent already reports them, because a resume or
/// a replacement conversation may have reset them.
#[allow(clippy::too_many_arguments)]
async fn apply_wanted_config(
    connection: &AcpConnection,
    adapter: &dyn AcpAdapter,
    session_id: &str,
    config: &mut ConfigSnapshot,
    want_model: Option<&str>,
    want_thinking: Option<ThinkingLevel>,
    reapply: bool,
    cancel: Option<&CancellationToken>,
) -> Result<(), Error> {
    if let Some(want_model) = want_model {
        if !adapter.accepts_model(want_model) {
            return Err(Error::Axo(axo::Error::InvalidInput(format!(
                "model `{want_model}` is not supported by driver `{}`",
                adapter.id()
            ))));
        }
        if reapply
            || config
                .current_model
                .as_ref()
                .is_none_or(|m| m.id != want_model)
        {
            apply_config_option(
                connection,
                adapter,
                session_id,
                config,
                ConfigTarget::Model(want_model),
                true,
                cancel,
            )
            .await?;
        }
        if config.current_model.is_none() {
            config.current_model = Some(config.resolve_model(adapter, want_model));
        }
    } else if config.current_model.is_none() {
        config.current_model = config.available_models.first().cloned();
    }

    if let Some(want_thinking) = want_thinking {
        if reapply || config.current_thinking != Some(want_thinking) {
            apply_config_option(
                connection,
                adapter,
                session_id,
                config,
                ConfigTarget::Thinking(want_thinking),
                true,
                cancel,
            )
            .await?;
        }
        if config.current_thinking.is_none() {
            config.current_thinking = Some(want_thinking);
        }
    }
    Ok(())
}

async fn apply_config_option(
    connection: &AcpConnection,
    adapter: &dyn AcpAdapter,
    session_id: &str,
    config: &mut ConfigSnapshot,
    target: ConfigTarget<'_>,
    ignore_when_absent: bool,
    cancel: Option<&CancellationToken>,
) -> Result<bool, Error> {
    let (has_option, config_id, value, label) = match target {
        ConfigTarget::Model(model_id) => (
            config.has_model_option,
            config.model_config_id.clone(),
            model_id.to_owned(),
            "model",
        ),
        ConfigTarget::Thinking(level) => (
            config.has_thinking_option,
            config.thinking_config_id.clone(),
            config.thinking_wire_value(level),
            "thought_level",
        ),
    };
    if !has_option && config.config_options_seen {
        return Ok(false);
    }
    let req = SetSessionConfigOptionRequest::new(session_id.to_owned(), config_id, value.as_str());
    match connection
        .request_with_timeout::<_, SetSessionConfigOptionResponse>(
            "session/set_config_option",
            &req,
            CONTROL_RPC_TIMEOUT,
            cancel,
        )
        .await
    {
        Ok(res) => {
            config.apply_options(adapter, &res.config_options);
            Ok(true)
        }
        Err(err) if ignore_when_absent && !has_option => {
            debug!(%err, option = label, "ignoring initial config error on server without option");
            Ok(false)
        }
        Err(err) => Err(err),
    }
}

fn is_missing_session_error(err: &Error) -> bool {
    let Error::Rpc { message, data, .. } = err else {
        return false;
    };
    let lower = message.to_ascii_lowercase();
    let data_lower = data
        .as_ref()
        .map(|d| d.to_string().to_ascii_lowercase())
        .unwrap_or_default();
    let matches_missing = |s: &str| {
        s.contains("not found")
            || s.contains("does not exist")
            || s.contains("unknown session")
            || s.contains("no such session")
            || s.contains("no conversation")
            || s.contains("conversation not found")
            || s.contains("session not found")
    };
    matches_missing(&lower) || matches_missing(&data_lower)
}

#[allow(clippy::too_many_arguments)]
async fn try_resume_or_load_session(
    connection: &AcpConnection,
    adapter: &dyn AcpAdapter,
    cx: &DriverInitContext,
    agent_info: &AgentVersionInfo,
    session_cwd: &Path,
    mcp_servers: Vec<McpServer>,
    saved: &AcpSavedState,
    supports_resume: bool,
    supports_load: bool,
    config_snapshot: &mut ConfigSnapshot,
) -> Result<Option<String>, Error> {
    let resume_meta = adapter
        .session_resume_meta(cx, agent_info)
        .and_then(value_to_meta);
    let mut try_load = !supports_resume && supports_load;

    if supports_resume {
        let req =
            ResumeSessionRequest::new(saved.acp_session_id.clone(), session_cwd.to_path_buf())
                .mcp_servers(mcp_servers.clone())
                .meta(resume_meta.clone());
        match connection
            .request_with_timeout::<_, ResumeSessionResponse>(
                "session/resume",
                &req,
                CONTROL_RPC_TIMEOUT,
                Some(cx.cancel()),
            )
            .await
        {
            Ok(res) => {
                adapter.on_session_meta(res.meta.map(Value::Object).as_ref());
                if let Some(opts) = &res.config_options {
                    config_snapshot.apply_options(adapter, opts);
                }
                return Ok(Some(saved.acp_session_id.clone()));
            }
            Err(Error::Rpc {
                code: JSONRPC_METHOD_NOT_FOUND,
                ..
            }) if supports_load => {
                try_load = true;
            }
            Err(err) if is_missing_session_error(&err) => {
                warn!(
                    %err,
                    session_id = %saved.acp_session_id,
                    "ACP session/resume reported missing conversation; starting fresh seeded session"
                );
                return Ok(None);
            }
            Err(err) => {
                return Err(err);
            }
        }
    }

    if try_load {
        let req = LoadSessionRequest::new(saved.acp_session_id.clone(), session_cwd.to_path_buf())
            .mcp_servers(mcp_servers)
            .meta(resume_meta);
        match connection
            .request_with_timeout::<_, LoadSessionResponse>(
                "session/load",
                &req,
                CONTROL_RPC_TIMEOUT,
                Some(cx.cancel()),
            )
            .await
        {
            Ok(res) => {
                adapter.on_session_meta(res.meta.map(Value::Object).as_ref());
                if let Some(opts) = &res.config_options {
                    config_snapshot.apply_options(adapter, opts);
                }
                return Ok(Some(saved.acp_session_id.clone()));
            }
            Err(err) if is_missing_session_error(&err) => {
                warn!(
                    %err,
                    session_id = %saved.acp_session_id,
                    "ACP session/load reported missing conversation; starting fresh seeded session"
                );
                return Ok(None);
            }
            Err(err) => {
                return Err(err);
            }
        }
    }

    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn open_or_resume_session(
    connection: &AcpConnection,
    adapter: &dyn AcpAdapter,
    cx: &DriverInitContext,
    agent_info: &AgentVersionInfo,
    session_cwd: &Path,
    mcp_servers: Vec<McpServer>,
    parsed_saved: Option<&AcpSavedState>,
    supports_resume: bool,
    supports_load: bool,
    config_snapshot: &mut ConfigSnapshot,
) -> Result<(String, bool), Error> {
    let mut replaced_missing_session = false;
    if let Some(saved) = parsed_saved
        && (supports_resume || supports_load)
    {
        match try_resume_or_load_session(
            connection,
            adapter,
            cx,
            agent_info,
            session_cwd,
            mcp_servers.clone(),
            saved,
            supports_resume,
            supports_load,
            config_snapshot,
        )
        .await?
        {
            Some(id) => return Ok((id, true)),
            None => replaced_missing_session = true,
        }
    }

    let id = new_session(
        connection,
        adapter,
        cx,
        agent_info,
        session_cwd,
        mcp_servers,
        config_snapshot,
    )
    .await?;
    if replaced_missing_session {
        let notice = format!(
            "Previous {} conversation could not be found on disk; started a fresh session seeded from conversation history.",
            adapter.display_name()
        );
        if let Err(err) = cx
            .append_notice("driver_resume_fallback".to_owned(), notice)
            .await
        {
            warn!(%err, "failed to append driver resume fallback notice");
        }
    }
    Ok((id, false))
}

fn build_exec_spec(launch: &crate::adapter::AcpLaunchSpec) -> ExecSpec {
    let mut env: EnvMap = std::env::vars_os().collect();
    for (k, v) in &launch.env {
        env.insert(OsString::from(k), OsString::from(v));
    }
    let program = if launch.program.is_absolute() {
        launch.program.clone()
    } else {
        let name = launch.program.to_string_lossy();
        find_on_path(&name, &env, &launch.cwd).unwrap_or_else(|| launch.program.clone())
    };
    ExecSpec {
        program,
        args: launch.args.iter().map(OsString::from).collect(),
        cwd: launch.cwd.clone(),
        env,
        sandbox: None,
    }
}

fn value_to_meta(value: Value) -> Option<Meta> {
    match value {
        Value::Object(map) if !map.is_empty() => Some(map),
        _ => None,
    }
}

fn detach_after(timeout: Duration) -> Option<Duration> {
    if timeout.is_zero() {
        return None;
    }
    let margin = DETACH_MARGIN.min(timeout / 4);
    Some(timeout.saturating_sub(margin).max(Duration::from_millis(1)))
}

type DetachedResult = (
    String,
    Result<Result<ToolOutput, axo::Error>, tokio::task::JoinError>,
);

enum DetachedWait {
    Completed(Vec<DetachedResult>),
    Cancelled,
    FatalAbort,
}

async fn join_detached(detached: Vec<DetachedTool>) -> Vec<DetachedResult> {
    let mut results = Vec::with_capacity(detached.len());
    for item in detached {
        results.push((item.tool_name, item.handle.await));
    }
    results
}

async fn await_detached_tools(
    detached: Vec<DetachedTool>,
    active_turn_cancel: &CancellationToken,
    cancel: &RunCancel,
    turn_abort: &CancellationToken,
) -> DetachedWait {
    let join_fut = join_detached(detached);
    tokio::pin!(join_fut);
    tokio::select! {
        results = &mut join_fut => DetachedWait::Completed(results),
        () = cancel.cancelled() => {
            active_turn_cancel.cancel();
            let _ = join_fut.await;
            DetachedWait::Cancelled
        }
        () = turn_abort.cancelled() => {
            active_turn_cancel.cancel();
            let _ = join_fut.await;
            DetachedWait::FatalAbort
        }
    }
}

fn detached_output_blocks(output: ToolOutput) -> Vec<UserBlock> {
    let mut blocks: Vec<UserBlock> = output
        .content
        .into_iter()
        .filter(|block| !matches!(block, UserBlock::Text { text } if text.is_empty()))
        .collect();
    if blocks.is_empty()
        && let Some(structured) = output.structured_content
    {
        blocks.push(UserBlock::Text {
            text: structured.to_string(),
        });
    }
    if blocks.is_empty() {
        blocks.push(UserBlock::Text {
            text: "(no output)".into(),
        });
    }
    blocks
}

async fn close_and_settle_detached_tools(bridge: &AcpRunBridge) {
    let (detached, unwinding) = bridge.close_and_take_detached();
    if !detached.is_empty() {
        let _ = join_detached(detached).await;
    }
    for handle in unwinding {
        let _ = handle.await;
    }
}

async fn build_continuation_blocks(
    bridge: &AcpRunBridge,
    run: &DriverRun,
    supports_image: bool,
) -> Result<Vec<ContentBlock>, axo::Error> {
    let mut out = Vec::new();
    let payloads = bridge.take_pending_tool_payloads();
    if !payloads.is_empty() {
        out.push(ContentBlock::Text(TextContent::new(
            "[Output/media returned by your tool call(s) above is attached below. Continue completing the user request.]",
        )));
        let multiple = payloads.len() > 1;
        for payload in payloads {
            if payload.is_error {
                out.push(ContentBlock::Text(TextContent::new(format!(
                    "[{} error]",
                    payload.tool_name
                ))));
            } else if multiple {
                out.push(ContentBlock::Text(TextContent::new(format!(
                    "[{} output]",
                    payload.tool_name
                ))));
            }
            push_user_blocks(&mut out, &payload.blocks, supports_image);
        }
    }

    let image_steer_ids: Vec<String> = run
        .peek_mid_turn()
        .steers
        .iter()
        .filter(|msg| is_image_steer(msg))
        .filter_map(|msg| msg.id.clone())
        .collect();
    if !image_steer_ids.is_empty() {
        let acked = run
            .ack_mid_turn(MidTurnAck {
                steer_ids: image_steer_ids,
                latch_setup: false,
                take_deliveries: false,
            })
            .await?;
        out.extend(build_prompt_blocks(&acked.deliveries, supports_image));
        out.extend(build_prompt_blocks(&acked.steers, supports_image));
        out.extend(build_prompt_blocks(&acked.notices, supports_image));
    }
    Ok(out)
}

fn build_prompt_blocks(input: &[QueuedMessage], supports_image: bool) -> Vec<ContentBlock> {
    let mut out = Vec::new();
    for queued in input {
        push_user_blocks(&mut out, queued_user_blocks(queued), supports_image);
    }
    out
}

/// Appends `blocks` as ACP prompt content, skipping empty text and replacing images with a
/// notice when the agent does not accept image prompts.
fn push_user_blocks(out: &mut Vec<ContentBlock>, blocks: &[UserBlock], supports_image: bool) {
    for block in blocks {
        match block {
            UserBlock::Text { text } if !text.is_empty() => {
                out.push(ContentBlock::Text(TextContent::new(text.clone())));
            }
            UserBlock::Text { .. } => {}
            UserBlock::Image { data, mime_type } if supports_image => {
                out.push(ContentBlock::Image(ImageContent::new(
                    data.as_ref(),
                    mime_type.clone(),
                )));
            }
            UserBlock::Image { .. } => {
                out.push(ContentBlock::Text(TextContent::new(
                    "[image omitted: ACP agent does not advertise image prompt support]",
                )));
            }
        }
    }
}

fn format_side_prompt(request: &DriverSideRequest) -> String {
    let mut parts = Vec::new();
    if !request.system_rules.trim().is_empty() {
        parts.push(request.system_rules.trim().to_owned());
    }
    if !request.thread.is_empty() {
        let mut thread = String::from("Earlier side conversation:\n");
        for (q, a) in &request.thread {
            thread.push_str("User: ");
            thread.push_str(q);
            thread.push_str("\nAssistant: ");
            thread.push_str(a);
            thread.push('\n');
        }
        parts.push(thread);
    }
    parts.push(request.prompt.clone());
    parts.join("\n\n")
}
