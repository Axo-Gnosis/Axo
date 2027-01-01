//! Vendor-neutral ACP adapter, hook-bridge, and permission seams.
//!
//! [`AcpAdapter`] and [`HookBridge`] keep harness-specific launch flags, `_meta`
//! extensions, tool-call unwrapping, and lifecycle hooks strictly outside `crates/axo-acp`.
//! [`GenericAcpAdapter`] implements [`AcpAdapter`] for any standard ACP binary.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    DeliveryMode, DriverInitContext, DriverModel, DriverRun, GuidanceOptions, PendingMidTurn,
    SessionCapabilities, SessionGuidance, SessionToolInfo,
};
use axo_agent::{AgentMessage, QueuedMessage, ToolOutput};
use axo_ai::{JsonMap, Message, Usage, UserBlock};
use axo_mcp::server::{CallIdResolver, McpServerOptions};
use serde_json::Value;
use tokio::task::JoinHandle;
use uuid::Uuid;

/// Information describing an inbound ACP `session/request_permission` prompt.
#[derive(Debug, Clone)]
pub struct PermissionRequestInfo {
    pub session_id: String,
    pub tool_call_id: String,
    pub title: String,
    pub tool_name: Option<String>,
    pub kind: Option<String>,
    pub raw_input: Option<Value>,
    pub options: Vec<PermissionOptionInfo>,
}

/// One candidate option offered by the ACP agent in `session/request_permission`.
#[derive(Debug, Clone)]
pub struct PermissionOptionInfo {
    pub option_id: String,
    pub name: String,
    pub kind: String,
}

/// Host decision for an inbound ACP permission request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionDecision {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
    SelectOption(String),
    Cancel,
}

/// Interactive host handler invoked by [`BuiltinToolPolicy::AskHost`].
#[async_trait]
pub trait PermissionHandler: Send + Sync {
    async fn decide(&self, req: PermissionRequestInfo) -> PermissionDecision;
}

/// Policy applied to non-`axo` built-in or foreign tool permission requests.
#[derive(Clone, Default)]
pub enum BuiltinToolPolicy {
    /// Reject every built-in or foreign tool permission request (default).
    #[default]
    BlockAll,
    /// Allow read-only built-ins (`read`, `search`, `fetch`, `think`) and reject mutating ones.
    AllowReadOnly,
    /// Allow only built-in tools whose name or title matches an entry in this list.
    AllowList(Vec<String>),
    /// Delegate each non-`axo` permission request to a host callback.
    AskHost(Arc<dyn PermissionHandler>),
    /// Approve every non-`axo` permission request.
    AllowAll,
}

impl fmt::Debug for BuiltinToolPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BlockAll => f.write_str("BuiltinToolPolicy::BlockAll"),
            Self::AllowReadOnly => f.write_str("BuiltinToolPolicy::AllowReadOnly"),
            Self::AllowList(list) => f
                .debug_tuple("BuiltinToolPolicy::AllowList")
                .field(list)
                .finish(),
            Self::AskHost(_) => f.write_str("BuiltinToolPolicy::AskHost(..)"),
            Self::AllowAll => f.write_str("BuiltinToolPolicy::AllowAll"),
        }
    }
}

/// Subprocess launch parameters produced by [`AcpAdapter::prepare_launch`].
#[derive(Debug, Clone)]
pub struct AcpLaunchSpec {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    /// Optional override for ACP `session/new.cwd`, `session/resume.cwd`, and `session/fork.cwd`.
    /// When `None`, `axo`'s session `cwd` is used. Adapters can pass an isolated directory so
    /// the harness never discovers untrusted workspace hook or rule files.
    pub session_cwd: Option<PathBuf>,
}

/// Authenticated loopback MCP endpoint exposed to the ACP agent.
#[derive(Clone)]
pub struct AcpMcpEndpoint {
    pub server_name: String,
    pub url: String,
    pub token: String,
}

impl fmt::Debug for AcpMcpEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpMcpEndpoint")
            .field("server_name", &self.server_name)
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Unwrapped MCP or harness tool invocation extracted from an ACP `tool_call`.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedToolCall {
    pub server: Option<String>,
    pub tool: String,
    pub arguments: JsonMap,
}

/// Context-window and per-turn token usage extracted from an ACP `usage_update`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ParsedUsage {
    pub used: Option<u64>,
    pub window: Option<u64>,
    pub turn_usage: Option<Usage>,
}

/// Agent identity returned by ACP `initialize`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentVersionInfo {
    pub name: String,
    pub version: String,
}

/// Role of an ACP conversation registered on a [`HookBridge`].
#[derive(Clone)]
pub enum ConversationRole {
    /// The primary session conversation backed by an [`AcpRunBridge`].
    Main(Arc<AcpRunBridge>),
    /// An ephemeral forked conversation serving [`axo::Session::side`].
    Side(String),
}

impl fmt::Debug for ConversationRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Main(bridge) => f
                .debug_tuple("ConversationRole::Main")
                .field(&bridge.session_id())
                .finish(),
            Self::Side(id) => f.debug_tuple("ConversationRole::Side").field(id).finish(),
        }
    }
}

/// Internal round-flush hook wired by [`crate::client::AcpDriver`] into [`AcpRunBridge`].
#[async_trait]
pub(crate) trait RoundFlusher: Send + Sync {
    async fn flush_round(&self) -> Result<(), axo::Error>;
}

#[derive(Debug, Clone)]
struct QueuedCall {
    call_id: String,
    tool_name: String,
    arguments: JsonMap,
}

#[derive(Default)]
struct CallMatcherInner {
    pre_queue: VecDeque<QueuedCall>,
    unmatched_mcp: VecDeque<QueuedCall>,
    known_pre_ids: HashSet<String>,
    bound: HashMap<String, String>,
}

/// Correlates ACP `toolCallId`s (from `PreToolUse` hooks or `session/update` notifications)
/// with `axo-mcp` `tools/call` executions in FIFO order regardless of arrival order.
#[derive(Default)]
pub(crate) struct CallMatcher {
    inner: Mutex<CallMatcherInner>,
}

impl CallMatcher {
    pub(crate) fn enqueue_pre(&self, call_id: String, tool_name: String, arguments: JsonMap) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.known_pre_ids.insert(call_id.clone()) {
            inner.pre_queue.push_back(QueuedCall {
                call_id,
                tool_name,
                arguments,
            });
        }
    }

    pub(crate) fn correlate_acp_call(
        &self,
        acp_id: &str,
        tool_name: &str,
        arguments: &JsonMap,
    ) -> String {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(bound) = inner.bound.get(acp_id) {
            return bound.clone();
        }
        if inner.known_pre_ids.contains(acp_id) {
            inner.bound.insert(acp_id.to_owned(), acp_id.to_owned());
            return acp_id.to_owned();
        }
        if let Some(matched) = pop_matching(&mut inner.unmatched_mcp, tool_name, arguments) {
            inner
                .bound
                .insert(acp_id.to_owned(), matched.call_id.clone());
            return matched.call_id;
        }
        inner.known_pre_ids.insert(acp_id.to_owned());
        inner.pre_queue.push_back(QueuedCall {
            call_id: acp_id.to_owned(),
            tool_name: tool_name.to_owned(),
            arguments: arguments.clone(),
        });
        inner.bound.insert(acp_id.to_owned(), acp_id.to_owned());
        acp_id.to_owned()
    }

    pub(crate) fn try_late_correlate(
        &self,
        acp_id: &str,
        tool_name: &str,
        arguments: &JsonMap,
    ) -> Option<String> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(bound) = inner.bound.get(acp_id)
            && bound != acp_id
        {
            return Some(bound.clone());
        }
        if let Some(matched) = pop_matching(&mut inner.unmatched_mcp, tool_name, arguments) {
            inner
                .bound
                .insert(acp_id.to_owned(), matched.call_id.clone());
            return Some(matched.call_id);
        }
        None
    }

    pub(crate) fn clear(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.pre_queue.clear();
        inner.unmatched_mcp.clear();
        inner.known_pre_ids.clear();
        inner.bound.clear();
    }
}

impl CallIdResolver for CallMatcher {
    fn resolve(&self, tool_name: &str, arguments: &JsonMap) -> Option<String> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(matched) = pop_matching(&mut inner.pre_queue, tool_name, arguments) {
            return Some(matched.call_id);
        }
        let minted = format!("call_{}", Uuid::now_v7());
        inner.unmatched_mcp.push_back(QueuedCall {
            call_id: minted.clone(),
            tool_name: tool_name.to_owned(),
            arguments: arguments.clone(),
        });
        Some(minted)
    }
}

fn pop_matching(
    queue: &mut VecDeque<QueuedCall>,
    tool_name: &str,
    arguments: &JsonMap,
) -> Option<QueuedCall> {
    if let Some(pos) = queue
        .iter()
        .position(|entry| entry.tool_name == tool_name && entry.arguments == *arguments)
    {
        return queue.remove(pos);
    }
    queue
        .iter()
        .position(|entry| entry.tool_name == tool_name)
        .and_then(|pos| queue.remove(pos))
}

/// Tool output stashed for delivery via a hidden ACP `session/prompt` continuation.
#[derive(Debug, Clone)]
pub(crate) struct PendingToolPayload {
    pub(crate) tool_name: String,
    pub(crate) blocks: Vec<UserBlock>,
    pub(crate) is_error: bool,
}

/// Long-running MCP tool execution detached before the harness's MCP tool-call timeout.
///
/// The task keeps running in the background while the active `session/prompt` wave pauses;
/// [`crate::client::AcpDriver`] awaits it, commits its `DriverToolOutcome` on completion (or
/// fails the turn on infrastructure error or task panic), and sends a continuation prompt
/// carrying its result unless the turn ended (`end_run_requested`, cancel, or fatal error).
pub(crate) struct DetachedTool {
    pub(crate) tool_name: String,
    pub(crate) handle: JoinHandle<Result<ToolOutput, axo::Error>>,
}

#[derive(Default)]
struct DetachedState {
    closed: bool,
    detached: Vec<DetachedTool>,
    unwinding: Vec<JoinHandle<Result<ToolOutput, axo::Error>>>,
}

/// User-visible content blocks of a queued user or custom message; empty for anything else.
pub(crate) fn queued_user_blocks(msg: &QueuedMessage) -> &[UserBlock] {
    match &msg.message {
        AgentMessage::Llm(Message::User(user)) => &user.content,
        AgentMessage::Custom(custom) => &custom.content,
        _ => &[],
    }
}

/// An acknowledgeable steer carrying an image, which only a fresh `session/prompt` can deliver.
pub(crate) fn is_image_steer(msg: &QueuedMessage) -> bool {
    msg.id.is_some()
        && queued_user_blocks(msg)
            .iter()
            .any(|b| matches!(b, UserBlock::Image { .. }))
}

/// Live bridge owned by [`crate::client::AcpDriver`] and handed to a [`HookBridge`] for the
/// active main conversation.
pub struct AcpRunBridge {
    cx: DriverInitContext,
    flusher: Mutex<Option<Arc<dyn RoundFlusher>>>,
    matcher: Arc<CallMatcher>,
    setup_dirty: AtomicBool,
    pending_payloads: Mutex<Vec<PendingToolPayload>>,
    detached: Mutex<DetachedState>,
    continuation_requested: AtomicBool,
}

impl AcpRunBridge {
    pub(crate) fn new(cx: DriverInitContext) -> Self {
        Self {
            cx,
            flusher: Mutex::new(None),
            matcher: Arc::new(CallMatcher::default()),
            setup_dirty: AtomicBool::new(false),
            pending_payloads: Mutex::new(Vec::new()),
            detached: Mutex::new(DetachedState::default()),
            continuation_requested: AtomicBool::new(false),
        }
    }

    pub(crate) fn attach_flusher(&self, flusher: Arc<dyn RoundFlusher>) {
        *self.flusher.lock().unwrap_or_else(PoisonError::into_inner) = Some(flusher);
    }

    pub(crate) fn matcher(&self) -> &Arc<CallMatcher> {
        &self.matcher
    }

    /// The `axo` session identifier backing this bridge.
    pub fn session_id(&self) -> &str {
        self.cx.session_id()
    }

    /// Active [`DriverRun`] if a turn is currently executing on this session.
    pub fn driver_run(&self) -> Option<Arc<DriverRun>> {
        self.cx.active_run()
    }

    /// Flushes Round `k-1`'s `(Assistant, ToolResults...)` into the journal before a
    /// `PreInvocation` hook drains mid-turn steers, preserving call-result adjacency.
    pub async fn flush_round_before_next_invocation(&self) -> Result<(), axo::Error> {
        let flusher = self
            .flusher
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(flusher) = flusher {
            flusher.flush_round().await?;
        }
        Ok(())
    }

    /// Enqueues an exact `(call_id, tool_name, arguments)` observed in a `PreToolUse` hook so
    /// [`axo_mcp::server::CallIdResolver`] reuses the exact harness `toolCallId`.
    pub fn enqueue_pre_tool_use(&self, call_id: String, tool_name: String, arguments: JsonMap) {
        self.matcher.enqueue_pre(call_id, tool_name, arguments);
    }

    /// Current structured session guidance.
    pub fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        self.cx.guidance(opts)
    }

    /// Current tool catalog using default delivery wording.
    pub fn tool_catalog(&self) -> Vec<SessionToolInfo> {
        self.cx.tool_catalog()
    }

    /// Current tool catalog tailored for `delivery`.
    pub fn tool_catalog_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo> {
        self.cx.tool_catalog_for(delivery)
    }

    /// Marks mode, persona, or tool setup as changed since the last hook injection.
    pub fn set_setup_dirty(&self) {
        self.setup_dirty.store(true, Ordering::Release);
    }

    /// Atomically reads and clears the setup-dirty flag.
    pub fn take_setup_dirty(&self) -> bool {
        self.setup_dirty.swap(false, Ordering::AcqRel)
    }

    /// Stashes tool output blocks (images, oversized text, or detached tool results) to attach
    /// on a continuation prompt.
    pub(crate) fn push_pending_tool_payload(
        &self,
        tool_name: String,
        blocks: Vec<UserBlock>,
        is_error: bool,
    ) {
        if blocks.is_empty() {
            return;
        }
        self.pending_payloads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(PendingToolPayload {
                tool_name,
                blocks,
                is_error,
            });
    }

    /// Attempts to register a long-running MCP tool task detached before the harness's tool-call
    /// timeout. Returns `Err(handle)` if turn teardown has already closed detached registration.
    pub(crate) fn try_push_detached_tool(
        &self,
        tool_name: String,
        handle: JoinHandle<Result<ToolOutput, axo::Error>>,
    ) -> Result<(), JoinHandle<Result<ToolOutput, axo::Error>>> {
        let mut state = self.detached.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Err(handle);
        }
        state.detached.push(DetachedTool { tool_name, handle });
        Ok(())
    }

    /// Tracks a cancelled pre-detach tool task whose outer MCP handler future was dropped so turn
    /// teardown still awaits its `STOP_GRACE` / `jobs.settle` cleanup.
    pub(crate) fn push_unwinding_tool(&self, handle: JoinHandle<Result<ToolOutput, axo::Error>>) {
        self.detached
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwinding
            .push(handle);
    }

    /// Whether any MCP tool call from the active wave is still running detached.
    pub(crate) fn has_detached_tools(&self) -> bool {
        !self
            .detached
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .detached
            .is_empty()
    }

    /// Drains detached tool handles in detach order.
    pub(crate) fn take_detached_tools(&self) -> Vec<DetachedTool> {
        std::mem::take(
            &mut self
                .detached
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .detached,
        )
    }

    /// Atomically closes detached registration for the active turn and drains all detached and
    /// unwinding handles so teardown can await them without racing late MCP detach timers.
    pub(crate) fn close_and_take_detached(
        &self,
    ) -> (
        Vec<DetachedTool>,
        Vec<JoinHandle<Result<ToolOutput, axo::Error>>>,
    ) {
        let mut state = self.detached.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        (
            std::mem::take(&mut state.detached),
            std::mem::take(&mut state.unwinding),
        )
    }

    /// Decides, before the next model invocation, whether the active `session/prompt` must pause
    /// so a continuation prompt can deliver stashed tool payloads, detached tool results, or an
    /// image-bearing steer in `pending`. When it returns `true` the request is latched: the hook
    /// bridge must then end the current prompt, and the driver sends the continuation once it
    /// returns.
    pub fn request_continuation(&self, pending: &PendingMidTurn) -> bool {
        let wanted = !self
            .pending_payloads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
            || self.has_detached_tools()
            || pending.steers.iter().any(is_image_steer);
        if wanted {
            self.continuation_requested.store(true, Ordering::Release);
        }
        wanted
    }

    /// Drains queued tool output payloads in call order.
    pub(crate) fn take_pending_tool_payloads(&self) -> Vec<PendingToolPayload> {
        std::mem::take(
            &mut *self
                .pending_payloads
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Clears per-turn state: correlated call ids, stashed payloads, detached/unwinding tools,
    /// and a latched continuation, reopening detached registration for the next turn.
    pub(crate) fn reset_turn(&self) {
        self.matcher.clear();
        self.pending_payloads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        let (detached, unwinding) = {
            let mut state = self.detached.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = false;
            (
                std::mem::take(&mut state.detached),
                std::mem::take(&mut state.unwinding),
            )
        };
        for item in detached {
            item.handle.abort();
        }
        for handle in unwinding {
            handle.abort();
        }
        self.continuation_requested.store(false, Ordering::Release);
    }

    /// Atomically reads and clears the continuation-requested flag.
    pub(crate) fn take_continuation_requested(&self) -> bool {
        self.continuation_requested.swap(false, Ordering::AcqRel)
    }

    /// Returns the built-in FIFO [`CallIdResolver`] fed by [`Self::enqueue_pre_tool_use`] and
    /// ACP `tool_call` notifications.
    pub fn call_id_resolver(&self) -> Arc<dyn CallIdResolver> {
        self.matcher.clone()
    }
}

/// Optional adapter-provided hook server bridging external harness lifecycle hooks into `axo`.
///
/// Tool-payload offload and detached tool continuations
/// ([`AcpAdapter::deliver_tool_images_via_prompt`], [`AcpAdapter::mcp_inline_text_limit`],
/// [`AcpAdapter::mcp_tool_call_timeout`]) are enabled only with a hook bridge, and rely on it:
/// before each model invocation after the first, the bridge must call
/// [`AcpRunBridge::request_continuation`] and, when it returns `true`, end the current
/// `session/prompt`. Otherwise stashed payloads are never delivered, and detached tools let the
/// harness keep running further model invocations on the in-progress placeholder inside the same
/// wave instead of pausing until they finish.
#[async_trait]
pub trait HookBridge: Send + Sync {
    /// Environment variables injected into the ACP subprocess (e.g. `AXO_BRIDGE_URL`, token).
    fn env(&self) -> BTreeMap<String, String>;

    /// Associates an ACP conversation id with either the main session or a side fork.
    fn register_conversation(&self, conversation_id: String, role: ConversationRole);

    /// Removes a closed or finished ACP conversation id.
    fn unregister_conversation(&self, conversation_id: &str);

    /// Optional custom [`CallIdResolver`]; when `None`, [`AcpRunBridge::call_id_resolver`] is used.
    fn call_id_resolver(&self) -> Option<Arc<dyn CallIdResolver>> {
        None
    }

    /// Shuts down the hook bridge after the ACP subprocess has exited.
    async fn shutdown(&self);
}

/// Vendor-neutral adapter customizing how [`crate::client::AcpDriver`] launches and talks to
/// one ACP binary.
#[async_trait]
pub trait AcpAdapter: Send + Sync {
    fn id(&self) -> &str;
    fn display_name(&self) -> &str;

    fn mcp_server_name(&self) -> &str {
        "axo"
    }

    fn builtin_policy(&self) -> BuiltinToolPolicy {
        BuiltinToolPolicy::BlockAll
    }

    fn models(&self) -> Vec<DriverModel>;

    /// Whether `model_id` advertised by the ACP agent should be exposed to `axo`.
    fn accepts_model(&self, _model_id: &str) -> bool {
        true
    }

    async fn refresh_models(&self) -> Result<Vec<DriverModel>, axo::Error> {
        Ok(self.models())
    }

    /// Deletes whatever the agent keeps for one external conversation that `axo` no longer uses:
    /// a finished side fork, the conversation retired by compaction, a new conversation abandoned
    /// by a failed compaction, or the conversation of a deleted `axo` session. Called after
    /// `session/close` (when supported); errors are logged, except from
    /// [`axo::SessionDriverFactory::delete_session`], which returns them.
    async fn discard_session(&self, _external_session_id: &str) -> Result<(), axo::Error> {
        Ok(())
    }

    async fn start_hook_bridge(
        &self,
        _cx: &DriverInitContext,
    ) -> Result<Option<Arc<dyn HookBridge>>, axo::Error> {
        Ok(None)
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, axo::Error>;

    fn mcp_options(&self, resolver: Option<Arc<dyn CallIdResolver>>) -> McpServerOptions {
        let mut opts = McpServerOptions::driver();
        opts.call_id_resolver = resolver;
        opts
    }

    /// Deliver tool-returned images via a hidden ACP `session/prompt` continuation.
    fn deliver_tool_images_via_prompt(&self) -> bool {
        false
    }

    /// Maximum inline UTF-8 byte count sent back over MCP before routing tool output via a
    /// hidden ACP `session/prompt` continuation.
    fn mcp_inline_text_limit(&self) -> Option<usize> {
        None
    }

    /// Hard per-call MCP timeout enforced by the external ACP harness, if any.
    ///
    /// When set to a non-zero duration (and a [`HookBridge`] is active), [`crate::client::AcpDriver`]
    /// detaches any active-turn `axo` MCP tool call shortly before this limit (returning an
    /// in-progress placeholder over MCP while the real tool keeps running) and relies on the
    /// [`HookBridge`] calling [`AcpRunBridge::request_continuation`] to end the active
    /// `session/prompt` wave. Standalone / between-turn MCP calls and `Some(Duration::ZERO)` do
    /// not detach. Once the wave ends, the driver awaits detached tools to completion, commits
    /// their `DriverToolOutcome`s to the journal, and sends a continuation prompt carrying their
    /// results unless the turn ended (`end_run_requested`, cancel, or fatal error). Infrastructure
    /// errors (`Err(axo::Error)`) and task panics fail the turn fatally.
    fn mcp_tool_call_timeout(&self) -> Option<Duration> {
        None
    }

    /// Whether `usage_update` / `PromptResponse.usage` totals are cumulative across rounds of
    /// one `session/prompt` wave and should be diffed per round.
    fn turn_usage_is_cumulative(&self) -> bool {
        false
    }

    /// Whether this adapter supports manual compaction (`SessionDriver::reset_compacted`).
    fn supports_compaction(&self) -> bool {
        false
    }

    fn capabilities(
        &self,
        supports_fork: bool,
        supports_resume: bool,
        has_hook_bridge: bool,
    ) -> SessionCapabilities {
        SessionCapabilities {
            can_prompt: true,
            can_steer_mid_turn: has_hook_bridge,
            can_compact: self.supports_compaction(),
            can_shake: false,
            can_navigate: supports_resume,
            can_fork_leaf: true,
            can_fork_at_entry: true,
            can_fork_while_running: false,
            can_side: supports_fork,
            can_resume: supports_resume,
            can_switch_model: true,
            can_switch_thinking: true,
            can_switch_tier: false,
        }
    }

    /// Extracts a canonical provider-specific fork checkpoint message id from an ACP
    /// `ContentChunk.message_id`, or returns `None` when the adapter does not support
    /// per-turn native `session/fork` (or the id is not a valid checkpoint).
    fn fork_message_id(&self, _message_id: &str) -> Option<String> {
        None
    }

    /// Builds optional `_meta` for an ACP `session/fork` request targeting `message_id`.
    /// Returning `None` signals that native per-turn fork is unavailable for this agent/version
    /// and `Session::fork` should fall back to a seeded fresh conversation.
    fn session_fork_meta(
        &self,
        _message_id: &str,
        _agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        None
    }

    fn session_new_meta(
        &self,
        _cx: &DriverInitContext,
        _agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        None
    }

    fn session_resume_meta(
        &self,
        _cx: &DriverInitContext,
        _agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        None
    }

    /// Whether [`Self::session_new_meta`] already carries
    /// [`DriverInitContext::compacted_context`] into a fresh external conversation. When `false`
    /// (the default) and that context is present, the driver prepends it as a text block to the
    /// first `session/prompt` of each fresh conversation; it is never journaled as user text.
    fn seeds_context_in_session_meta(&self) -> bool {
        false
    }

    fn unwrap_tool_call(&self, title: &str, raw_input: Option<&Value>) -> Option<ParsedToolCall> {
        default_unwrap_tool_call(self.mcp_server_name(), title, raw_input)
    }

    fn parse_usage_update(&self, used: u64, size: u64, _meta: Option<&Value>) -> ParsedUsage {
        if used == 0 && size == 0 {
            return ParsedUsage::default();
        }
        ParsedUsage {
            used: Some(used),
            window: (size > 0).then_some(size),
            turn_usage: None,
        }
    }

    fn parse_prompt_usage(&self, usage: Option<&Value>) -> Option<Usage> {
        default_parse_prompt_usage(usage)
    }

    /// Called with `_meta` from `session/new`, `session/resume`, or `session/load` responses.
    fn on_session_meta(&self, _meta: Option<&Value>) {}

    fn model_config_id(&self) -> &str {
        "model"
    }

    fn thinking_config_id(&self) -> &str {
        "thought_level"
    }
}

/// Ready-to-use [`AcpAdapter`] for any standard ACP binary (`opencode acp`, `goose`, custom
/// scripts, etc.).
#[derive(Debug, Clone)]
pub struct GenericAcpAdapter {
    pub id: String,
    pub display_name: String,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub builtin_policy: BuiltinToolPolicy,
    pub models: Vec<DriverModel>,
}

impl GenericAcpAdapter {
    pub fn new(
        id: impl Into<String>,
        display_name: impl Into<String>,
        command: impl Into<PathBuf>,
    ) -> Self {
        Self {
            id: id.into(),
            display_name: display_name.into(),
            command: command.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            builtin_policy: BuiltinToolPolicy::BlockAll,
            models: Vec::new(),
        }
    }

    pub fn with_args(mut self, args: Vec<String>) -> Self {
        self.args = args;
        self
    }

    pub fn with_env(mut self, env: BTreeMap<String, String>) -> Self {
        self.env = env;
        self
    }

    pub fn with_builtin_policy(mut self, policy: BuiltinToolPolicy) -> Self {
        self.builtin_policy = policy;
        self
    }

    pub fn with_models(mut self, models: Vec<DriverModel>) -> Self {
        self.models = models;
        self
    }
}

#[async_trait]
impl AcpAdapter for GenericAcpAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        &self.display_name
    }

    fn builtin_policy(&self) -> BuiltinToolPolicy {
        self.builtin_policy.clone()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.models.clone()
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        _mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, axo::Error> {
        let mut env = self.env.clone();
        env.extend(hook_env.iter().map(|(k, v)| (k.clone(), v.clone())));
        Ok(AcpLaunchSpec {
            program: self.command.clone(),
            args: self.args.clone(),
            env,
            cwd: cx.cwd().to_path_buf(),
            session_cwd: None,
        })
    }
}

/// Default MCP tool-call unwrapper recognizing common `<server>/<tool>`, `<server>:<tool>`,
/// `<server>.<tool>`, and `mcp__<server>__<tool>` naming conventions.
pub fn default_unwrap_tool_call(
    mcp_server_name: &str,
    title: &str,
    raw_input: Option<&Value>,
) -> Option<ParsedToolCall> {
    let trimmed = title.trim();
    let arguments = raw_input
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    if let Some(rest) = trimmed.strip_prefix("mcp__")
        && let Some((server, tool)) = rest.split_once("__")
        && !server.is_empty()
        && !tool.is_empty()
    {
        return Some(ParsedToolCall {
            server: Some(server.to_owned()),
            tool: tool.to_owned(),
            arguments,
        });
    }

    for sep in ['/', ':', '.'] {
        if let Some((server, tool)) = trimmed.split_once(sep)
            && server == mcp_server_name
            && !tool.is_empty()
        {
            return Some(ParsedToolCall {
                server: Some(server.to_owned()),
                tool: tool.to_owned(),
                arguments,
            });
        }
    }

    None
}

/// Default parser for ACP `PromptResponse.usage` payloads.
pub fn default_parse_prompt_usage(usage: Option<&Value>) -> Option<Usage> {
    let obj = usage?.as_object()?;
    let pick = |keys: &[&str]| -> Option<u64> {
        keys.iter()
            .find_map(|key| obj.get(*key).and_then(Value::as_u64))
    };
    let input = pick(&["inputTokens", "input_tokens", "input"]);
    let output = pick(&["outputTokens", "output_tokens", "output"]);
    let cache_read = pick(&[
        "cachedReadTokens",
        "cachedInputTokens",
        "cacheReadTokens",
        "cache_read_input_tokens",
        "cacheRead",
        "cache_read",
    ]);
    let cache_write = pick(&[
        "cachedWriteTokens",
        "cacheWriteTokens",
        "cache_creation_input_tokens",
        "cacheWrite",
        "cache_write",
    ]);
    let reasoning = pick(&[
        "thoughtTokens",
        "reasoningTokens",
        "reasoning_tokens",
        "reasoning",
    ]);
    let total = pick(&["totalTokens", "total_tokens", "total"]);

    if input.is_none()
        && output.is_none()
        && cache_read.is_none()
        && cache_write.is_none()
        && reasoning.is_none()
        && total.is_none()
    {
        return None;
    }

    let input = input.unwrap_or(0);
    let output = output.unwrap_or(0);
    let cache_read = cache_read.unwrap_or(0);
    let cache_write = cache_write.unwrap_or(0);
    let total_tokens = total.unwrap_or_else(|| {
        input
            .saturating_add(output)
            .saturating_add(cache_read)
            .saturating_add(cache_write)
    });

    Some(Usage {
        input,
        output,
        cache_read,
        cache_write,
        cache_write_1h: None,
        reasoning,
        total_tokens,
        cost: None,
    })
}

/// Selects the first permission option matching `preferred` order, or cancels.
pub fn pick_permission_option(
    options: &[agent_client_protocol_schema::v1::PermissionOption],
    preferred: &[agent_client_protocol_schema::v1::PermissionOptionKind],
) -> agent_client_protocol_schema::v1::RequestPermissionOutcome {
    for kind in preferred {
        if let Some(opt) = options.iter().find(|opt| opt.kind == *kind) {
            return agent_client_protocol_schema::v1::RequestPermissionOutcome::Selected(
                agent_client_protocol_schema::v1::SelectedPermissionOutcome::new(
                    opt.option_id.clone(),
                ),
            );
        }
    }
    agent_client_protocol_schema::v1::RequestPermissionOutcome::Cancelled
}

/// Calls `adapter.unwrap_tool_call` on `title`, falling back to `name` when present.
pub(crate) fn unwrap_tool_call_with_name(
    adapter: &dyn AcpAdapter,
    title: &str,
    name: Option<&str>,
    raw_input: Option<&Value>,
) -> Option<ParsedToolCall> {
    adapter
        .unwrap_tool_call(title, raw_input)
        .or_else(|| name.and_then(|n| adapter.unwrap_tool_call(n, raw_input)))
}

/// Composes an optional adapter-provided [`CallIdResolver`] with [`AcpRunBridge`]'s fallback
/// FIFO matcher.
pub(crate) struct ChainedCallIdResolver {
    primary: Arc<dyn CallIdResolver>,
    fallback: Arc<dyn CallIdResolver>,
}

impl ChainedCallIdResolver {
    pub(crate) fn new(primary: Arc<dyn CallIdResolver>, fallback: Arc<dyn CallIdResolver>) -> Self {
        Self { primary, fallback }
    }
}

impl CallIdResolver for ChainedCallIdResolver {
    fn resolve(&self, tool_name: &str, arguments: &JsonMap) -> Option<String> {
        self.primary
            .resolve(tool_name, arguments)
            .or_else(|| self.fallback.resolve(tool_name, arguments))
    }
}
