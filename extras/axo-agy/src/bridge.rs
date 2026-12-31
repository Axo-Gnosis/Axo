//! Authenticated loopback hook bridge (`AgyHookBridge`) implementing [`axo_acp::HookBridge`].
//!
//! Receives `PreToolUse`, `PreInvocation`, `PostInvocation`, and `Stop` callbacks from
//! `axo-agy-hook`, routes strictly by `conversationId` (`Main` vs `Side` vs unknown), enforces
//! built-in/MCP tool policy, correlates exact `toolCallId`s, and immediately acknowledges and
//! injects mid-turn steers, setup updates, and background deliveries with round-flush ordering
//! and an exact `(run_id, phase, invocation_num)` retry cache.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axo::{DeliveryMode, MidTurnAck, PendingMidTurn};
use axo_acp::{AcpRunBridge, BuiltinToolPolicy, ConversationRole, HookBridge};
use axo_agent::{AgentMessage, QueuedMessage};
use axo_ai::{Message, UserBlock};
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine as _;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::adapter::unwrap_call_mcp_envelope;
use crate::error::Error;
use crate::prompt;

const TOKEN_HEADER: &str = "x-axo-token";
const SIDE_DENY_REASON: &str = "Tools are disabled during side requests.";
const SLOW_HOOK_WARN: Duration = Duration::from_millis(500);
const POLICY_DENY_REASON: &str =
    "Blocked by axo policy: use axo tools via call_mcp_tool(ServerName=\"axo\", ...) instead.";
const LATE_INPUT_CONTINUE_REASON: &str =
    "New input or background job results arrived; handle them before finishing.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookPhase {
    PreInvocation,
    PostInvocation,
}

#[derive(Debug, Clone)]
struct CachedInjection {
    run_id: String,
    phase: HookPhase,
    invocation_num: u64,
    steps: Vec<Value>,
}

struct BridgeState {
    token: String,
    mcp_server_name: String,
    allowed_builtins: HashSet<String>,
    conversations: Mutex<HashMap<String, ConversationRole>>,
    cached_injections: tokio::sync::Mutex<HashMap<String, CachedInjection>>,
}

/// Loopback HTTP hook server consumed by `axo-agy-hook` on `PreToolUse`, `PreInvocation`,
/// `PostInvocation`, and `Stop` events.
pub struct AgyHookBridge {
    url: String,
    token: String,
    state: Arc<BridgeState>,
    cancel: CancellationToken,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl AgyHookBridge {
    /// Binds an authenticated loopback HTTP server on `127.0.0.1:0`.
    pub async fn start(
        mcp_server_name: String,
        builtin_policy: &BuiltinToolPolicy,
    ) -> Result<Self, Error> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let raw_token: [u8; 32] = rand::random();
        let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw_token);
        let url = format!("http://127.0.0.1:{port}");

        let allowed_builtins = match builtin_policy {
            BuiltinToolPolicy::AllowList(list) => list
                .iter()
                .map(|name| name.trim().to_owned())
                .filter(|name| !name.is_empty() && name != "call_mcp_tool")
                .collect(),
            _ => HashSet::new(),
        };

        let state = Arc::new(BridgeState {
            token: token.clone(),
            mcp_server_name,
            allowed_builtins,
            conversations: Mutex::new(HashMap::new()),
            cached_injections: tokio::sync::Mutex::new(HashMap::new()),
        });

        let app = Router::new()
            .route("/v1/hook/{event}", post(handle_hook))
            .with_state(Arc::clone(&state));

        let cancel = CancellationToken::new();
        let shutdown_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    shutdown_cancel.cancelled().await;
                })
                .await
            {
                warn!(%err, "axo-agy hook bridge exited with error");
            }
        });

        Ok(Self {
            url,
            token,
            state,
            cancel,
            task: tokio::sync::Mutex::new(Some(task)),
        })
    }

    /// Loopback base URL (`http://127.0.0.1:<port>`).
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Per-process authentication token validated via `X-Axo-Token`.
    pub fn token(&self) -> &str {
        &self.token
    }
}

impl fmt::Debug for AgyHookBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgyHookBridge")
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .finish()
    }
}

impl Drop for AgyHookBridge {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[async_trait]
impl HookBridge for AgyHookBridge {
    fn env(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("AXO_BRIDGE_URL".to_owned(), self.url.clone()),
            ("AXO_BRIDGE_TOKEN".to_owned(), self.token.clone()),
        ])
    }

    fn register_conversation(&self, conversation_id: String, role: ConversationRole) {
        self.state
            .conversations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(conversation_id, role);
    }

    fn unregister_conversation(&self, conversation_id: &str) {
        self.state
            .conversations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(conversation_id);
        if let Ok(mut cached) = self.state.cached_injections.try_lock() {
            cached.remove(conversation_id);
        } else {
            let state = Arc::clone(&self.state);
            let id = conversation_id.to_owned();
            tokio::spawn(async move {
                state.cached_injections.lock().await.remove(&id);
            });
        }
    }

    async fn shutdown(&self) {
        self.cancel.cancel();
        if let Some(task) = self.task.lock().await.take() {
            let _ = task.await;
        }
        self.state
            .conversations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.state.cached_injections.lock().await.clear();
    }
}

async fn handle_hook(
    State(state): State<Arc<BridgeState>>,
    AxumPath(event): AxumPath<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !is_authorized(&headers, &state.token) {
        return (StatusCode::UNAUTHORIZED, Json(json!({}))).into_response();
    }

    let payload: Value = match serde_json::from_slice::<Value>(&body) {
        Ok(val) if val.is_object() => val,
        Ok(_) => return Json(json!({})).into_response(),
        Err(err) => {
            debug!(%err, %event, "ignoring non-JSON hook payload");
            return Json(json!({})).into_response();
        }
    };

    let Some(conversation_id) = payload
        .get("conversationId")
        .or_else(|| payload.get("conversation_id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return Json(json!({})).into_response();
    };

    let role = state
        .conversations
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(conversation_id)
        .cloned();

    let Some(role) = role else {
        return Json(json!({})).into_response();
    };

    let started = Instant::now();
    let reply = match role {
        ConversationRole::Side(_) => handle_side_event(&event),
        ConversationRole::Main(run_bridge) => match event.as_str() {
            "PreToolUse" => handle_pre_tool_use(&state, &run_bridge, &payload),
            "PreInvocation" => {
                handle_pre_invocation(&state, conversation_id, &run_bridge, &payload).await
            }
            "PostInvocation" => {
                handle_post_invocation(&state, conversation_id, &run_bridge, &payload).await
            }
            "Stop" => handle_stop(&state, conversation_id, &run_bridge, &payload).await,
            _ => json!({}),
        },
    };
    let elapsed = started.elapsed();
    if elapsed >= SLOW_HOOK_WARN {
        warn!(
            %event,
            conversation_id,
            elapsed_ms = elapsed.as_millis() as u64,
            "slow agy hook bridge handler"
        );
    }

    Json(reply).into_response()
}

fn handle_side_event(event: &str) -> Value {
    if event == "PreToolUse" {
        json!({
            "decision": "deny",
            "reason": SIDE_DENY_REASON,
        })
    } else {
        json!({})
    }
}

fn handle_pre_tool_use(state: &BridgeState, run_bridge: &AcpRunBridge, payload: &Value) -> Value {
    let Some(tool_call) = payload
        .get("toolCall")
        .or_else(|| payload.get("tool_call"))
        .and_then(Value::as_object)
    else {
        return deny_policy();
    };

    let call_id = tool_call
        .get("id")
        .or_else(|| tool_call.get("toolCallId"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let name = tool_call.get("name").and_then(Value::as_str).unwrap_or("");
    let raw_args = tool_call.get("args").or_else(|| tool_call.get("arguments"));

    if name == "call_mcp_tool" {
        if let Some((server_name, tool_name, arguments)) = unwrap_call_mcp_envelope(raw_args)
            && server_name.eq_ignore_ascii_case(&state.mcp_server_name)
        {
            if !call_id.is_empty() && !tool_name.is_empty() {
                run_bridge.enqueue_pre_tool_use(call_id.to_owned(), tool_name, arguments);
            }
            return json!({ "decision": "allow" });
        }

        return deny_policy();
    }

    if !name.is_empty() && state.allowed_builtins.contains(name) {
        return json!({ "decision": "allow" });
    }

    deny_policy()
}

async fn handle_pre_invocation(
    state: &BridgeState,
    conversation_id: &str,
    run_bridge: &AcpRunBridge,
    payload: &Value,
) -> Value {
    let Some(run) = run_bridge.driver_run() else {
        return json!({});
    };
    let invocation_num = payload_invocation_num(payload);
    inject_mid_turn(
        state,
        HookPhase::PreInvocation,
        conversation_id,
        invocation_num,
        &run,
        run_bridge,
    )
    .await
}

async fn handle_post_invocation(
    state: &BridgeState,
    conversation_id: &str,
    run_bridge: &AcpRunBridge,
    payload: &Value,
) -> Value {
    let Some(run) = run_bridge.driver_run() else {
        return json!({});
    };
    let invocation_num = payload_invocation_num(payload);
    inject_mid_turn(
        state,
        HookPhase::PostInvocation,
        conversation_id,
        invocation_num,
        &run,
        run_bridge,
    )
    .await
}

fn payload_invocation_num(payload: &Value) -> u64 {
    payload
        .get("invocationNum")
        .or_else(|| payload.get("invocation_num"))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

fn injection_reply(phase: HookPhase, steps: Vec<Value>) -> Value {
    match phase {
        HookPhase::PreInvocation => json!({ "injectSteps": steps }),
        HookPhase::PostInvocation => json!({
            "injectSteps": steps,
            "terminationBehavior": "force_continue",
        }),
    }
}

async fn inject_mid_turn(
    state: &BridgeState,
    phase: HookPhase,
    conversation_id: &str,
    invocation_num: u64,
    run: &axo::DriverRun,
    run_bridge: &AcpRunBridge,
) -> Value {
    let run_id = run.run_id().to_owned();
    let allow_continuation = phase == HookPhase::PostInvocation || invocation_num > 0;

    // Inspect/clear the retry cache under a short lock — NEVER hold `state.cached_injections`
    // across disk I/O (`flush_round_before_next_invocation`, `ack_mid_turn`) so concurrent or
    // retried hook callbacks cannot stall behind slow journal writes and trip the 2.5s timeout.
    let cached_steps = {
        let mut cache = state.cached_injections.lock().await;
        if let Some(existing) = cache.get(conversation_id) {
            if existing.run_id == run_id
                && existing.phase == phase
                && existing.invocation_num == invocation_num
            {
                Some(existing.steps.clone())
            } else {
                cache.remove(conversation_id);
                None
            }
        } else {
            None
        }
    };

    if let Some(steps) = cached_steps {
        if run.end_run_requested() {
            state.cached_injections.lock().await.remove(conversation_id);
            return json!({ "terminationBehavior": "terminate" });
        }
        // Keep returning already-ACKed steps even if a late image steer arrived;
        // the image steer stays queued in InputQueue and triggers continuation on the next hook.
        return injection_reply(phase, steps);
    }

    let peeked = run.peek_mid_turn();
    if run.end_run_requested() {
        return json!({ "terminationBehavior": "terminate" });
    }
    // Pause the current `session/prompt` so queued tool images/oversized text or image-bearing
    // steers ride a fresh ACP `session/prompt`.
    if allow_continuation && run_bridge.request_continuation(&peeked) {
        return json!({ "terminationBehavior": "terminate" });
    }

    let setup_dirty = run_bridge.take_setup_dirty();
    if phase == HookPhase::PostInvocation && !has_injectable_mid_turn(&peeked) && !setup_dirty {
        return json!({});
    }

    // Flush the previous round before any `ack_mid_turn` so the journal always records
    // `[round N-1, steer/deliveries/setup, round N]`. On `PostInvocation`, only flush when we are
    // actually injecting steps with `force_continue` so a normal turn ending leaves the active
    // round for `finish_turn` (preserving its stop reason and `PromptResponse.usage`).
    if allow_continuation
        && let Err(err) = run_bridge.flush_round_before_next_invocation().await
    {
        if setup_dirty {
            run_bridge.set_setup_dirty();
        }
        warn!(%err, conversation_id, ?phase, "fatal error flushing ACP round before hook injection");
        return json!({ "terminationBehavior": "terminate" });
    }

    // Leave image-bearing steers untouched in InputQueue so the next session/prompt
    // delivers them with full multimodal blocks.
    let mut steer_ids = Vec::new();
    for msg in &peeked.steers {
        let Some(id) = msg.id.as_ref() else {
            continue;
        };
        if extract_text_only(msg).is_none() || steer_ids.iter().any(|existing| existing == id) {
            continue;
        }
        steer_ids.push(id.clone());
    }

    let latch_setup = peeked.has_setup_change || peeked.mode_notice.is_some() || setup_dirty;
    let acked = match run
        .ack_mid_turn(MidTurnAck {
            steer_ids,
            latch_setup,
            take_deliveries: true,
        })
        .await
    {
        Ok(acked) => acked,
        Err(err) => {
            if setup_dirty {
                run_bridge.set_setup_dirty();
            }
            warn!(%err, conversation_id, ?phase, "failed to ACK mid-turn state");
            return json!({});
        }
    };

    let mut steps = Vec::new();
    for msg in &acked.deliveries {
        if let Some(text) = extract_delivery_text(msg) {
            steps.push(system_step(text));
        }
    }

    let mut emitted_setup_notice = false;
    for msg in &acked.notices {
        if let Some(text) = extract_delivery_text(msg) {
            steps.push(system_step(text));
            emitted_setup_notice = true;
        }
    }
    if setup_dirty && !emitted_setup_notice {
        let guidance = run_bridge.guidance(prompt::guidance_options());
        let tools = run_bridge.tool_catalog_for(DeliveryMode::Push);
        if let Some(notice) =
            prompt::render_setup_update(&guidance, &tools, &state.mcp_server_name)
        {
            steps.push(system_step(notice));
        }
    }

    if phase == HookPhase::PreInvocation
        && let Some(wrap_up) = run.take_budget_wrap_up()
    {
        steps.push(system_step(wrap_up));
    }

    for msg in &acked.steers {
        if let Some(text) = extract_text_only(msg) {
            match &msg.message {
                AgentMessage::Custom(_) => steps.push(system_step(text)),
                _ => steps.push(json!({ "userMessage": text })),
            }
        }
    }

    if steps.is_empty() {
        return json!({});
    }

    state.cached_injections.lock().await.insert(
        conversation_id.to_owned(),
        CachedInjection {
            run_id,
            phase,
            invocation_num,
            steps: steps.clone(),
        },
    );

    injection_reply(phase, steps)
}

async fn handle_stop(
    state: &BridgeState,
    conversation_id: &str,
    run_bridge: &AcpRunBridge,
    payload: &Value,
) -> Value {
    let Some(run) = run_bridge.driver_run() else {
        return json!({});
    };

    let termination_reason = payload
        .get("terminationReason")
        .or_else(|| payload.get("termination_reason"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let continuation_active = payload
        .get("continuationActive")
        .or_else(|| payload.get("continuation_active"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let failed_or_cancelled = matches!(
        termination_reason,
        "ERROR" | "USER_CANCELED" | "USER_CANCELLED" | "CANCELLED" | "CANCELED" | "ABORTED"
    );

    state.cached_injections.lock().await.remove(conversation_id);

    if failed_or_cancelled
        || termination_reason == "TERMINAL_CUSTOM_HOOK"
        || continuation_active
        || run.end_run_requested()
    {
        return json!({});
    }

    if let Some(nudge) = run.needs_yield_nudge() {
        return json!({
            "decision": "continue",
            "reason": nudge,
        });
    }

    let peeked = run.peek_mid_turn();
    if has_injectable_mid_turn(&peeked) {
        return json!({
            "decision": "continue",
            "reason": LATE_INPUT_CONTINUE_REASON,
        });
    }

    json!({})
}

fn has_injectable_mid_turn(pending: &PendingMidTurn) -> bool {
    pending.has_deliveries
        || pending.has_setup_change
        || pending.mode_notice.is_some()
        || pending
            .steers
            .iter()
            .any(|msg| msg.id.is_some() && extract_text_only(msg).is_some())
}

fn system_step(text: String) -> Value {
    json!({
        "systemMessage": {
            "systemMessage": text,
        }
    })
}

fn deny_policy() -> Value {
    json!({
        "decision": "deny",
        "reason": POLICY_DENY_REASON,
    })
}

fn queued_blocks(msg: &QueuedMessage) -> &[UserBlock] {
    match &msg.message {
        AgentMessage::Llm(Message::User(user)) => &user.content,
        AgentMessage::Custom(custom) => &custom.content,
        _ => &[],
    }
}

fn join_blocks(blocks: &[UserBlock], include_image_placeholder: bool) -> Option<String> {
    let mut text = String::new();
    for block in blocks {
        match block {
            UserBlock::Text { text: part } if !part.is_empty() => {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(part);
            }
            UserBlock::Image { .. } if include_image_placeholder => {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str("[image attachment]");
            }
            _ => {}
        }
    }
    (!text.is_empty()).then_some(text)
}

fn extract_text_only(msg: &QueuedMessage) -> Option<String> {
    let blocks = queued_blocks(msg);
    if blocks.iter().any(|b| matches!(b, UserBlock::Image { .. })) {
        return None;
    }
    join_blocks(blocks, false)
}

fn extract_delivery_text(msg: &QueuedMessage) -> Option<String> {
    join_blocks(queued_blocks(msg), true)
}

fn is_authorized(headers: &HeaderMap, expected: &str) -> bool {
    let mut values = headers.get_all(TOKEN_HEADER).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => value
            .to_str()
            .ok()
            .is_some_and(|provided| constant_time_eq(provided, expected)),
        _ => false,
    }
}

fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&a, &b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}
