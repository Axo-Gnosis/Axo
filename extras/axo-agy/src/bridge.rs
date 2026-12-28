//! Authenticated loopback hook bridge (`AgyHookBridge`) implementing [`axo_acp::HookBridge`].
//!
//! Receives `PreToolUse`, `PreInvocation`, and `Stop` callbacks from `axo-agy-hook`, routes
//! strictly by `conversationId` (`Main` vs `Side` vs unknown), enforces built-in/MCP tool
//! policy, correlates exact `toolCallId`s, and performs two-phase mid-turn steer, setup, and
//! background-delivery injection with round-flush ordering.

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

#[derive(Debug, Clone)]
struct PendingInjection {
    run_id: String,
    invocation_num: u64,
    ack: MidTurnAck,
    steps: Vec<Value>,
}

struct BridgeState {
    token: String,
    mcp_server_name: String,
    allowed_builtins: HashSet<String>,
    conversations: Mutex<HashMap<String, ConversationRole>>,
    pending: tokio::sync::Mutex<HashMap<String, PendingInjection>>,
}

/// Loopback HTTP hook server consumed by `axo-agy-hook` on `PreToolUse`, `PreInvocation`,
/// and `Stop` events.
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
            pending: tokio::sync::Mutex::new(HashMap::new()),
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
        if let Ok(mut pending) = self.state.pending.try_lock() {
            pending.remove(conversation_id);
        } else {
            let state = Arc::clone(&self.state);
            let id = conversation_id.to_owned();
            tokio::spawn(async move {
                state.pending.lock().await.remove(&id);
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
        self.state.pending.lock().await.clear();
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
    let run_id = run.run_id().to_owned();
    let invocation_num = payload
        .get("invocationNum")
        .or_else(|| payload.get("invocation_num"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    // Inspect/take pending state under a short lock — NEVER hold `state.pending` across disk I/O
    // (`ack_mid_turn`, `flush_round_before_next_invocation`, `drain_mid_turn_state`) so concurrent
    // or retried hook callbacks cannot stall behind slow journal writes and trip the 2.5s timeout.
    let prev_to_ack = {
        let mut pending_map = state.pending.lock().await;
        if pending_map
            .get(conversation_id)
            .is_some_and(|prev| prev.run_id != run_id)
        {
            pending_map.remove(conversation_id);
        }
        if let Some(reply) =
            retry_same_invocation(&mut pending_map, conversation_id, invocation_num, &run)
        {
            return reply;
        }
        if invocation_num > 0
            && pending_map
                .get(conversation_id)
                .is_some_and(|prev| prev.invocation_num < invocation_num)
        {
            pending_map.remove(conversation_id)
        } else {
            None
        }
    };

    if invocation_num > 0 {
        if let Some(prev) = prev_to_ack
            && !prev.ack.steer_ids.is_empty()
            && let Err(err) = run.ack_mid_turn(prev.ack).await
        {
            warn!(%err, conversation_id, "failed to ACK previous PreInvocation steers");
        }
        if let Err(err) = run_bridge.flush_round_before_next_invocation().await {
            warn!(%err, conversation_id, "fatal error flushing ACP round before PreInvocation");
            state.pending.lock().await.remove(conversation_id);
            return json!({ "terminationBehavior": "terminate" });
        }
    }

    if run.end_run_requested() {
        state.pending.lock().await.remove(conversation_id);
        return json!({ "terminationBehavior": "terminate" });
    }

    let peeked = run.peek_mid_turn();
    // Pause the current `session/prompt` before the next model call so queued tool
    // images/oversized text or image-bearing steers ride a fresh ACP `session/prompt`.
    if invocation_num > 0 && run_bridge.request_continuation(&peeked) {
        state.pending.lock().await.remove(conversation_id);
        return json!({ "terminationBehavior": "terminate" });
    }

    let setup_dirty = run_bridge.take_setup_dirty();
    let mut steps = drain_mid_turn_state(
        state,
        conversation_id,
        &run,
        run_bridge,
        &peeked,
        setup_dirty,
    )
    .await;

    if let Some(wrap_up) = run.take_budget_wrap_up() {
        steps.push(system_step(wrap_up));
    }

    let mut steer_ids = Vec::new();
    append_text_steers(&peeked.steers, &mut steer_ids, &mut steps);

    if steps.is_empty() && steer_ids.is_empty() {
        return json!({});
    }

    state.pending.lock().await.insert(
        conversation_id.to_owned(),
        PendingInjection {
            run_id,
            invocation_num,
            ack: MidTurnAck {
                steer_ids,
                latch_setup: false,
                take_deliveries: false,
            },
            steps: steps.clone(),
        },
    );

    json!({ "injectSteps": steps })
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
    let run_id = run.run_id().to_owned();
    let invocation_num = payload
        .get("invocationNum")
        .or_else(|| payload.get("invocation_num"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    // An invocation just finished cleanly: ACK any steps injected for this or an earlier
    // invocation before peeking for newly arrived steers.
    let completed = {
        let mut pending_map = state.pending.lock().await;
        if pending_map
            .get(conversation_id)
            .is_some_and(|prev| prev.run_id == run_id && prev.invocation_num <= invocation_num)
        {
            pending_map.remove(conversation_id)
        } else {
            None
        }
    };
    if let Some(prev) = completed
        && !prev.ack.steer_ids.is_empty()
        && let Err(err) = run.ack_mid_turn(prev.ack).await
    {
        warn!(%err, conversation_id, "failed to ACK steers on PostInvocation");
    }

    if run.end_run_requested() {
        return json!({ "terminationBehavior": "terminate" });
    }

    let peeked = run.peek_mid_turn();
    if run_bridge.request_continuation(&peeked) {
        return json!({ "terminationBehavior": "terminate" });
    }
    if !has_injectable_mid_turn(&peeked) {
        return json!({});
    }

    if let Err(err) = run_bridge.flush_round_before_next_invocation().await {
        warn!(%err, conversation_id, "fatal error flushing ACP round on PostInvocation");
        return json!({ "terminationBehavior": "terminate" });
    }

    let setup_dirty = run_bridge.take_setup_dirty();
    let mut steps = drain_mid_turn_state(
        state,
        conversation_id,
        &run,
        run_bridge,
        &peeked,
        setup_dirty,
    )
    .await;
    let mut steer_ids = Vec::new();
    append_text_steers(&peeked.steers, &mut steer_ids, &mut steps);
    if steps.is_empty() && steer_ids.is_empty() {
        return json!({});
    }

    let next_invocation = invocation_num.saturating_add(1);
    state.pending.lock().await.insert(
        conversation_id.to_owned(),
        PendingInjection {
            run_id,
            invocation_num: next_invocation,
            ack: MidTurnAck {
                steer_ids,
                latch_setup: false,
                take_deliveries: false,
            },
            steps: steps.clone(),
        },
    );

    // Inject late steers right after the invocation finishes and force continuation in one step,
    // avoiding a wasted Stop -> generic continue -> PreInvocation round trip.
    json!({
        "injectSteps": steps,
        "terminationBehavior": "force_continue",
    })
}

fn retry_same_invocation(
    pending_map: &mut HashMap<String, PendingInjection>,
    conversation_id: &str,
    invocation_num: u64,
    run: &axo::DriverRun,
) -> Option<Value> {
    let existing = pending_map.get_mut(conversation_id)?;
    if existing.invocation_num != invocation_num {
        return None;
    }
    if run.end_run_requested() {
        pending_map.remove(conversation_id);
        return Some(json!({ "terminationBehavior": "terminate" }));
    }
    let peeked = run.peek_mid_turn();
    append_text_steers(
        &peeked.steers,
        &mut existing.ack.steer_ids,
        &mut existing.steps,
    );
    Some(if existing.steps.is_empty() {
        json!({})
    } else {
        json!({ "injectSteps": existing.steps })
    })
}

async fn drain_mid_turn_state(
    state: &BridgeState,
    conversation_id: &str,
    run: &axo::DriverRun,
    run_bridge: &AcpRunBridge,
    peeked: &PendingMidTurn,
    setup_dirty: bool,
) -> Vec<Value> {
    let mut steps = Vec::new();

    // Always drain during PreInvocation so passive quiet notes piggyback on the model
    // invocation that is already about to run without keeping `handle_stop` alive.
    match run
        .ack_mid_turn(MidTurnAck {
            steer_ids: Vec::new(),
            latch_setup: false,
            take_deliveries: true,
        })
        .await
    {
        Ok(committed) => {
            for msg in &committed {
                if let Some(text) = extract_delivery_text(msg) {
                    steps.push(system_step(text));
                }
            }
        }
        Err(err) => {
            warn!(%err, conversation_id, "failed to drain mid-turn deliveries");
        }
    }

    let latch_setup = peeked.has_setup_change || peeked.mode_notice.is_some() || setup_dirty;
    if latch_setup {
        let mut emitted_setup_notice = false;
        match run
            .ack_mid_turn(MidTurnAck {
                steer_ids: Vec::new(),
                latch_setup: true,
                take_deliveries: false,
            })
            .await
        {
            Ok(committed) => {
                for msg in &committed {
                    if let Some(text) = extract_delivery_text(msg) {
                        steps.push(system_step(text));
                        emitted_setup_notice = true;
                    }
                }
            }
            Err(err) => {
                warn!(%err, conversation_id, "failed to latch mid-turn setup change");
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
    }

    steps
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
    let run_id = run.run_id().to_owned();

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

    let prev = state.pending.lock().await.remove(conversation_id);
    if !failed_or_cancelled
        && let Some(prev) = prev
        && prev.run_id == run_id
        && !prev.ack.steer_ids.is_empty()
        && let Err(err) = run.ack_mid_turn(prev.ack).await
    {
        warn!(%err, conversation_id, "failed to ACK pending mid-turn steers on Stop");
    }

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

fn append_text_steers(
    steers: &[QueuedMessage],
    steer_ids: &mut Vec<String>,
    steps: &mut Vec<Value>,
) {
    for msg in steers {
        let Some(id) = msg.id.as_ref() else {
            continue;
        };
        if steer_ids.iter().any(|existing| existing == id) {
            continue;
        }
        // Leave image-bearing steers untouched in InputQueue so the next session/prompt
        // delivers them with full multimodal blocks.
        let Some(text) = extract_text_only(msg) else {
            continue;
        };
        steer_ids.push(id.clone());
        match &msg.message {
            AgentMessage::Custom(_) => steps.push(system_step(text)),
            _ => steps.push(json!({ "userMessage": text })),
        }
    }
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
