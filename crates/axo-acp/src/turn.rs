//! Incremental per-round turn state machine coordinating ACP `session/update` notifications,
//! `axo-mcp` executed tool correlation, and `HookBridge` `PreInvocation` flushes.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use agent_client_protocol_schema::v1::{
    ContentBlock, SessionUpdate, StopReason as AcpStopReason, ToolCall as AcpToolCall,
    ToolCallContent, ToolCallStatus, ToolCallUpdate,
};
use async_trait::async_trait;
use axo::{DriverInitContext, DriverRun, DriverToolOutcome};
use axo_agent::ToolOutput;
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, JsonMap, ServiceTier, StopReason,
    ThinkingLevel, ToolCall, ToolResultMessage, Usage, UserBlock, now_ms,
};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::adapter::{AcpAdapter, AcpRunBridge, RoundFlusher, unwrap_tool_call_with_name};
use crate::config::ConfigSnapshot;
use crate::protocol::SessionStreamItem;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AcpForkCheckpoint {
    pub(crate) lineage: String,
    pub(crate) message_id: String,
}

pub(crate) struct TurnCoordinator {
    adapter: Arc<dyn AcpAdapter>,
    bridge: Arc<AcpRunBridge>,
    state: tokio::sync::Mutex<Option<TurnState>>,
}

struct TurnState {
    run: Arc<DriverRun>,
    lineage_id: String,
    provider: String,
    model: String,
    thinking: Option<ThinkingLevel>,
    round: RoundState,
    committed_tool_calls: HashSet<String>,
    abort_token: CancellationToken,
    fatal_error: Option<axo::Error>,
    usage: UsageTracker,
}

struct RoundState {
    started: bool,
    started_at: i64,
    started_instant: Instant,
    blocks: Vec<AssistantBlock>,
    open_thought_index: Option<usize>,
    open_text_index: Option<usize>,
    tool_calls: IndexMap<String, TrackedToolCall>,
    usage: Option<Usage>,
    last_message_id: Option<String>,
}

struct TrackedToolCall {
    acp_id: String,
    effective_id: String,
    tool_name: String,
    arguments: JsonMap,
    content_index: usize,
    is_axo_mcp: bool,
    emitted_tool_start: bool,
    finished: bool,
    is_error: bool,
    acp_result_content: Vec<UserBlock>,
    axo_outcome: Option<DriverToolOutcome>,
    started_instant: Instant,
}

impl RoundState {
    fn new() -> Self {
        Self {
            started: false,
            started_at: now_ms(),
            started_instant: Instant::now(),
            blocks: Vec::new(),
            open_thought_index: None,
            open_text_index: None,
            tool_calls: IndexMap::new(),
            usage: None,
            last_message_id: None,
        }
    }

    fn is_empty(&self) -> bool {
        !self.started && self.blocks.is_empty() && self.tool_calls.is_empty()
    }

    fn in_flight(&self) -> usize {
        self.tool_calls.values().filter(|tc| !tc.finished).count()
    }
}

impl TurnCoordinator {
    pub(crate) fn new(adapter: Arc<dyn AcpAdapter>, bridge: Arc<AcpRunBridge>) -> Self {
        Self {
            adapter,
            bridge,
            state: tokio::sync::Mutex::new(None),
        }
    }

    pub(crate) async fn begin_turn(
        &self,
        run: Arc<DriverRun>,
        lineage_id: String,
        provider: String,
        model: String,
        thinking: Option<ThinkingLevel>,
    ) -> CancellationToken {
        let abort_token = CancellationToken::new();
        *self.state.lock().await = Some(TurnState {
            run,
            lineage_id,
            provider,
            model,
            thinking,
            round: RoundState::new(),
            committed_tool_calls: HashSet::new(),
            abort_token: abort_token.clone(),
            fatal_error: None,
            usage: UsageTracker::new(self.adapter.turn_usage_is_cumulative()),
        });
        abort_token
    }

    pub(crate) async fn begin_prompt_wave(&self) {
        if let Some(turn) = self.state.lock().await.as_mut() {
            turn.usage.reset();
        }
    }

    pub(crate) async fn flush_open_round(&self) -> Result<(), axo::Error> {
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return Ok(());
        };
        if let Some(err) = turn.fatal_error.take() {
            return Err(err);
        }
        self.flush_round_locked(turn, None, None).await
    }

    pub(crate) async fn end_turn(&self) {
        *self.state.lock().await = None;
    }

    pub(crate) async fn take_fatal_error(&self) -> Option<axo::Error> {
        let mut guard = self.state.lock().await;
        guard.as_mut().and_then(|turn| turn.fatal_error.take())
    }

    fn record_message_id(&self, round: &mut RoundState, message_id: Option<&str>) {
        if let Some(raw) = message_id
            && let Some(id) = self.adapter.fork_message_id(raw)
        {
            round.last_message_id = Some(id);
        }
    }

    async fn apply_thought_chunk(&self, text: String, message_id: Option<&str>) {
        if text.is_empty() {
            return;
        }
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return;
        };
        if !self
            .flush_completed_round_if_ready(turn, "thought chunk")
            .await
        {
            return;
        }
        self.record_message_id(&mut turn.round, message_id);
        turn.close_open_text();
        turn.ensure_started();
        let idx = match turn.round.open_thought_index {
            Some(idx) => idx,
            None => {
                let idx = turn.round.blocks.len();
                turn.round.blocks.push(AssistantBlock::Thinking {
                    thinking: String::new(),
                    replay: None,
                    redacted: false,
                });
                turn.run
                    .emit_assistant_delta(AssistantEvent::ThinkingStart { content_index: idx });
                turn.round.open_thought_index = Some(idx);
                idx
            }
        };
        if let Some(AssistantBlock::Thinking { thinking, .. }) = turn.round.blocks.get_mut(idx) {
            thinking.push_str(&text);
        }
        turn.run
            .emit_assistant_delta(AssistantEvent::ThinkingDelta {
                content_index: idx,
                delta: text,
            });
    }

    async fn apply_message_chunk(&self, text: String, message_id: Option<&str>) {
        if text.is_empty() {
            return;
        }
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return;
        };
        if !self
            .flush_completed_round_if_ready(turn, "message chunk")
            .await
        {
            return;
        }
        self.record_message_id(&mut turn.round, message_id);
        turn.close_open_thought();
        turn.ensure_started();
        let idx = match turn.round.open_text_index {
            Some(idx) => idx,
            None => {
                let idx = turn.round.blocks.len();
                turn.round.blocks.push(AssistantBlock::Text {
                    text: String::new(),
                    text_signature: None,
                });
                turn.run
                    .emit_assistant_delta(AssistantEvent::TextStart { content_index: idx });
                turn.round.open_text_index = Some(idx);
                idx
            }
        };
        if let Some(AssistantBlock::Text { text: buf, .. }) = turn.round.blocks.get_mut(idx) {
            buf.push_str(&text);
        }
        turn.run.emit_assistant_delta(AssistantEvent::TextDelta {
            content_index: idx,
            delta: text,
        });
    }

    async fn apply_tool_call(&self, tc: AcpToolCall) {
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return;
        };
        if turn.fatal_error.is_some() {
            return;
        }
        let acp_id = tc.tool_call_id.0.to_string();
        if turn.committed_tool_calls.contains(&acp_id) {
            return;
        }
        if turn.round.tool_calls.contains_key(&acp_id) {
            let upd = ToolCallUpdate::from(tc);
            self.apply_tool_call_update_locked(turn, upd);
            return;
        }
        if !self
            .flush_completed_round_if_ready(turn, "next tool call")
            .await
        {
            return;
        }
        self.register_tool_call_locked(
            turn,
            acp_id,
            &tc.title,
            tc.name.as_deref(),
            tc.raw_input.as_ref(),
            Some(tc.status),
            (!tc.content.is_empty()).then_some(&tc.content),
            tc.raw_output.as_ref(),
        );
    }

    async fn apply_tool_call_update(&self, upd: ToolCallUpdate) {
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return;
        };
        if turn.fatal_error.is_some() {
            return;
        }
        let acp_id = upd.tool_call_id.0.to_string();
        if turn.committed_tool_calls.contains(&acp_id) {
            return;
        }
        if !turn.round.tool_calls.contains_key(&acp_id) {
            if !self
                .flush_completed_round_if_ready(turn, "synthesized tool call")
                .await
            {
                return;
            }
            let title = upd.fields.title.as_deref().unwrap_or("");
            self.register_tool_call_locked(
                turn,
                acp_id,
                title,
                upd.fields.name.as_deref(),
                upd.fields.raw_input.as_ref(),
                upd.fields.status,
                upd.fields.content.as_deref(),
                upd.fields.raw_output.as_ref(),
            );
            return;
        }
        self.apply_tool_call_update_locked(turn, upd);
    }

    async fn record_turn_usage(&self, usage: Usage) {
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return;
        };
        let delta = turn.usage.delta(usage);
        match &mut turn.round.usage {
            Some(existing) => *existing += &delta,
            None => turn.round.usage = Some(delta),
        }
    }

    pub(crate) async fn finish_turn(
        &self,
        stop_reason: StopReason,
        prompt_usage: Option<Usage>,
    ) -> Result<(), axo::Error> {
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return Ok(());
        };
        if let Some(err) = turn.fatal_error.take() {
            return Err(err);
        }
        let prompt_usage = prompt_usage.map(|pu| turn.usage.delta(pu));
        self.flush_round_locked(turn, Some(stop_reason), prompt_usage)
            .await
    }

    pub(crate) async fn take_partial_for_abort(&self) -> Option<AssistantMessage> {
        let mut guard = self.state.lock().await;
        let turn = guard.as_mut()?;
        if turn.round.is_empty() {
            return None;
        }
        turn.close_open_thought();
        turn.close_open_text();
        sync_tool_call_blocks(&mut turn.round);
        let round = std::mem::replace(&mut turn.round, RoundState::new());
        let duration_ms = Some(round.started_instant.elapsed().as_millis() as u64);
        Some(make_assistant_message(
            turn,
            round.blocks,
            round.usage.unwrap_or_default(),
            StopReason::Aborted,
            round.started_at,
            duration_ms,
        ))
    }

    async fn flush_completed_round_if_ready(&self, turn: &mut TurnState, context: &str) -> bool {
        if turn.fatal_error.is_some() {
            return false;
        }
        if !turn.round.tool_calls.is_empty()
            && turn.round.in_flight() == 0
            && let Err(err) = self.flush_round_locked(turn, None, None).await
        {
            warn!(%err, context, "failed to flush ACP round");
            if turn.fatal_error.is_none() {
                turn.fatal_error = Some(err);
            }
            turn.abort_token.cancel();
            return false;
        }
        true
    }

    fn take_axo_outcome(
        &self,
        run: &DriverRun,
        tracked: &mut TrackedToolCall,
    ) -> Option<DriverToolOutcome> {
        run.take_executed_tool(&tracked.effective_id).or_else(|| {
            let late_id = self.bridge.matcher().try_late_correlate(
                &tracked.acp_id,
                &tracked.tool_name,
                &tracked.arguments,
            )?;
            let outcome = run.take_executed_tool(&late_id)?;
            tracked.effective_id = late_id;
            Some(outcome)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn register_tool_call_locked(
        &self,
        turn: &mut TurnState,
        acp_id: String,
        title: &str,
        name: Option<&str>,
        raw_input: Option<&Value>,
        status: Option<ToolCallStatus>,
        content: Option<&[ToolCallContent]>,
        raw_output: Option<&Value>,
    ) {
        turn.close_open_thought();
        turn.close_open_text();
        turn.ensure_started();

        let (is_axo_mcp, tool_name, arguments) = self.classify_tool_call(title, name, raw_input);
        let effective_id = if is_axo_mcp {
            self.bridge
                .matcher()
                .correlate_acp_call(&acp_id, &tool_name, &arguments)
        } else {
            acp_id.clone()
        };

        let content_index = turn.round.blocks.len();
        let block = AssistantBlock::ToolCall(ToolCall {
            id: effective_id.clone(),
            name: tool_name.clone(),
            arguments: arguments.clone(),
            arguments_error: None,
            thought_signature: None,
        });
        turn.round.blocks.push(block.clone());
        turn.run
            .emit_assistant_delta(AssistantEvent::ToolCallStart {
                content_index,
                id: effective_id.clone(),
                name: tool_name.clone(),
            });
        turn.run.emit_assistant_delta(AssistantEvent::ToolCallEnd {
            content_index,
            block,
        });

        // Suppress duplicate ToolExecutionStart for axo-mcp calls; axo-mcp -> DriverRun::execute_tool
        // emits ToolExecutionStart/End directly.
        let emitted_tool_start = !is_axo_mcp;
        if emitted_tool_start {
            turn.run
                .emit_tool_start(effective_id.clone(), tool_name.clone(), arguments.clone());
        }

        let acp_result_content = extract_tool_result_blocks(content, raw_output);
        let tracked = TrackedToolCall {
            acp_id: acp_id.clone(),
            effective_id,
            tool_name,
            arguments,
            content_index,
            is_axo_mcp,
            emitted_tool_start,
            finished: false,
            is_error: false,
            acp_result_content,
            axo_outcome: None,
            started_instant: Instant::now(),
        };
        turn.round.tool_calls.insert(acp_id.clone(), tracked);

        if let Some(status) = status
            && matches!(status, ToolCallStatus::Completed | ToolCallStatus::Failed)
        {
            self.complete_tool_call_locked(turn, &acp_id, status == ToolCallStatus::Failed);
        }
    }

    fn apply_tool_call_update_locked(&self, turn: &mut TurnState, upd: ToolCallUpdate) {
        let acp_id = upd.tool_call_id.0.to_string();
        let Some(tracked) = turn.round.tool_calls.get_mut(&acp_id) else {
            return;
        };

        if upd.fields.raw_input.is_some() || upd.fields.title.is_some() || upd.fields.name.is_some()
        {
            let title = upd.fields.title.as_deref().unwrap_or(&tracked.tool_name);
            let name = upd.fields.name.as_deref();
            let raw_input = upd.fields.raw_input.as_ref();
            if let Some(parsed) =
                unwrap_tool_call_with_name(self.adapter.as_ref(), title, name, raw_input)
            {
                if parsed.server.as_deref() == Some(self.adapter.mcp_server_name()) {
                    let was_axo = tracked.is_axo_mcp;
                    tracked.is_axo_mcp = true;
                    tracked.tool_name = parsed.tool;
                    if raw_input.is_some() || !parsed.arguments.is_empty() {
                        tracked.arguments = parsed.arguments;
                    }
                    if !was_axo {
                        tracked.effective_id = self.bridge.matcher().correlate_acp_call(
                            &tracked.acp_id,
                            &tracked.tool_name,
                            &tracked.arguments,
                        );
                    }
                } else if !parsed.arguments.is_empty() {
                    tracked.arguments = parsed.arguments;
                }
            } else if let Some(map) = raw_input.and_then(Value::as_object) {
                tracked.arguments = map.clone();
            }
        }

        let updated_blocks = extract_tool_result_blocks(
            upd.fields.content.as_deref(),
            upd.fields.raw_output.as_ref(),
        );
        if !updated_blocks.is_empty() {
            tracked.acp_result_content = updated_blocks;
        }

        if let Some(status) = upd.fields.status
            && matches!(status, ToolCallStatus::Completed | ToolCallStatus::Failed)
        {
            self.complete_tool_call_locked(turn, &acp_id, status == ToolCallStatus::Failed);
        }
    }

    fn complete_tool_call_locked(&self, turn: &mut TurnState, acp_id: &str, is_error: bool) {
        let Some((is_axo_mcp, finished)) = turn
            .round
            .tool_calls
            .get(acp_id)
            .map(|t| (t.is_axo_mcp, t.finished))
        else {
            return;
        };
        if finished {
            return;
        }

        if is_axo_mcp {
            let outcome = {
                let Some(slot) = turn.round.tool_calls.get_mut(acp_id) else {
                    return;
                };
                slot.finished = true;
                slot.is_error = is_error;
                self.take_axo_outcome(&turn.run, slot)
            };
            let Some(slot) = turn.round.tool_calls.get_mut(acp_id) else {
                return;
            };
            if let Some(outcome) = outcome {
                slot.is_error = outcome.output.is_error;
                slot.axo_outcome = Some(outcome);
            } else if is_error {
                // Denied before reaching axo-mcp (e.g., PreToolUse hook denial): emit tool
                // start/end so live UIs observe the blocked call cleanly.
                if !slot.emitted_tool_start {
                    slot.emitted_tool_start = true;
                    turn.run.emit_tool_start(
                        slot.effective_id.clone(),
                        slot.tool_name.clone(),
                        slot.arguments.clone(),
                    );
                }
                let content = if slot.acp_result_content.is_empty() {
                    vec![UserBlock::Text {
                        text: "Tool call blocked or failed".into(),
                    }]
                } else {
                    slot.acp_result_content.clone()
                };
                turn.run.emit_tool_end(
                    slot.effective_id.clone(),
                    slot.tool_name.clone(),
                    build_tool_output(content, true),
                    Some(slot.started_instant.elapsed().as_millis() as u64),
                );
            }
        } else {
            let (effective_id, tool_name, content, duration_ms) = {
                let Some(slot) = turn.round.tool_calls.get_mut(acp_id) else {
                    return;
                };
                slot.finished = true;
                slot.is_error = is_error;
                (
                    slot.effective_id.clone(),
                    slot.tool_name.clone(),
                    slot.acp_result_content.clone(),
                    slot.started_instant.elapsed().as_millis() as u64,
                )
            };
            turn.run.emit_tool_end(
                effective_id,
                tool_name,
                build_tool_output(content, is_error),
                Some(duration_ms),
            );
        }
    }

    fn classify_tool_call(
        &self,
        title: &str,
        name: Option<&str>,
        raw_input: Option<&Value>,
    ) -> (bool, String, JsonMap) {
        if let Some(parsed) =
            unwrap_tool_call_with_name(self.adapter.as_ref(), title, name, raw_input)
        {
            let is_axo = parsed.server.as_deref() == Some(self.adapter.mcp_server_name());
            let effective_name = if is_axo {
                parsed.tool
            } else if let Some(server) = parsed.server {
                format!("{server}/{}", parsed.tool)
            } else {
                parsed.tool
            };
            return (is_axo, effective_name, parsed.arguments);
        }
        let fallback_name = name
            .filter(|n| !n.is_empty())
            .or((!title.is_empty()).then_some(title))
            .unwrap_or("tool")
            .to_owned();
        let arguments = raw_input
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        (false, fallback_name, arguments)
    }

    async fn flush_round_locked(
        &self,
        turn: &mut TurnState,
        final_stop_reason: Option<StopReason>,
        prompt_usage: Option<Usage>,
    ) -> Result<(), axo::Error> {
        if turn.round.is_empty() {
            return Ok(());
        }
        turn.close_open_thought();
        turn.close_open_text();

        // Finalize any axo-mcp tool call whose execution already completed in DriverRun
        // (even if ACP's tool_call_update notification hasn't drained yet on PreInvocation).
        let acp_ids: Vec<String> = turn.round.tool_calls.keys().cloned().collect();
        for acp_id in &acp_ids {
            let needs_outcome = turn
                .round
                .tool_calls
                .get(acp_id)
                .is_some_and(|t| t.is_axo_mcp && t.axo_outcome.is_none());
            if !needs_outcome {
                continue;
            }
            let mut tracked = match turn.round.tool_calls.swap_remove_full(acp_id) {
                Some((_, _, t)) => t,
                None => continue,
            };
            if let Some(outcome) = self.take_axo_outcome(&turn.run, &mut tracked) {
                tracked.finished = true;
                tracked.is_error = outcome.output.is_error;
                tracked.axo_outcome = Some(outcome);
            }
            turn.round.tool_calls.insert(acp_id.clone(), tracked);
        }

        sync_tool_call_blocks(&mut turn.round);
        let round = std::mem::replace(&mut turn.round, RoundState::new());

        let mut results = Vec::with_capacity(round.tool_calls.len());
        for (acp_id, mut tracked) in round.tool_calls {
            turn.committed_tool_calls.insert(acp_id);
            if tracked.is_axo_mcp {
                if let Some(outcome) = tracked.axo_outcome.take() {
                    results.push(ToolResultMessage {
                        tool_call_id: outcome.call_id,
                        tool_name: outcome.name,
                        content: outcome.output.content,
                        details: outcome.output.details,
                        is_error: outcome.output.is_error,
                        timestamp: now_ms(),
                        duration_ms: Some(outcome.duration_ms),
                    });
                } else {
                    let content = if tracked.acp_result_content.is_empty() {
                        vec![UserBlock::Text {
                            text: "Tool call did not complete".into(),
                        }]
                    } else {
                        tracked.acp_result_content
                    };
                    results.push(ToolResultMessage {
                        tool_call_id: tracked.effective_id,
                        tool_name: tracked.tool_name,
                        content,
                        details: None,
                        is_error: tracked.is_error,
                        timestamp: now_ms(),
                        duration_ms: Some(tracked.started_instant.elapsed().as_millis() as u64),
                    });
                }
            } else {
                let duration_ms = tracked.started_instant.elapsed().as_millis() as u64;
                if !tracked.finished {
                    turn.run.emit_tool_end(
                        tracked.effective_id.clone(),
                        tracked.tool_name.clone(),
                        build_tool_output(tracked.acp_result_content.clone(), tracked.is_error),
                        Some(duration_ms),
                    );
                }
                results.push(ToolResultMessage {
                    tool_call_id: tracked.effective_id,
                    tool_name: tracked.tool_name,
                    content: tracked.acp_result_content,
                    details: None,
                    is_error: tracked.is_error,
                    timestamp: now_ms(),
                    duration_ms: Some(duration_ms),
                });
            }
        }

        let stop_reason = if !results.is_empty() {
            StopReason::ToolUse
        } else {
            final_stop_reason.unwrap_or(StopReason::Stop)
        };
        let usage = round.usage.or(prompt_usage).unwrap_or_default();
        let assistant = make_assistant_message(
            turn,
            round.blocks,
            usage,
            stop_reason,
            round.started_at,
            Some(round.started_instant.elapsed().as_millis() as u64),
        );
        turn.run.emit_assistant_delta(AssistantEvent::Done {
            reason: stop_reason,
            message: assistant.clone(),
        });
        let driver_checkpoint = if !matches!(
            stop_reason,
            StopReason::ToolUse | StopReason::Error | StopReason::Aborted
        ) {
            round.last_message_id.map(|message_id| {
                serde_json::to_value(AcpForkCheckpoint {
                    lineage: turn.lineage_id.clone(),
                    message_id,
                })
                .expect("AcpForkCheckpoint serializes")
            })
        } else {
            None
        };
        turn.run
            .commit_round(assistant, results, driver_checkpoint)
            .await
    }
}

#[async_trait]
impl RoundFlusher for TurnCoordinator {
    async fn flush_round(&self) -> Result<(), axo::Error> {
        let mut guard = self.state.lock().await;
        let Some(turn) = guard.as_mut() else {
            return Ok(());
        };
        if let Some(err) = &turn.fatal_error {
            return Err(axo::Error::Completion {
                message: err.to_string(),
                details: None,
            });
        }
        if let Err(err) = self.flush_round_locked(turn, None, None).await {
            let message = err.to_string();
            warn!(%message, "failed to flush ACP round before next invocation");
            if turn.fatal_error.is_none() {
                turn.fatal_error = Some(err);
            }
            turn.abort_token.cancel();
            return Err(axo::Error::Completion {
                message,
                details: None,
            });
        }
        Ok(())
    }
}

impl TurnState {
    fn ensure_started(&mut self) {
        if self.round.started {
            return;
        }
        self.round.started = true;
        self.round.started_at = now_ms();
        self.round.started_instant = Instant::now();
        let partial = make_assistant_message(
            self,
            Vec::new(),
            Usage::default(),
            StopReason::Stop,
            self.round.started_at,
            None,
        );
        self.run.emit_assistant_start(partial);
    }

    fn close_open_thought(&mut self) {
        if let Some(idx) = self.round.open_thought_index.take()
            && let Some(block) = self.round.blocks.get(idx).cloned()
        {
            self.run.emit_assistant_delta(AssistantEvent::ThinkingEnd {
                content_index: idx,
                block,
            });
        }
    }

    fn close_open_text(&mut self) {
        if let Some(idx) = self.round.open_text_index.take()
            && let Some(block) = self.round.blocks.get(idx).cloned()
        {
            self.run.emit_assistant_delta(AssistantEvent::TextEnd {
                content_index: idx,
                block,
            });
        }
    }
}

fn make_assistant_message(
    turn: &TurnState,
    content: Vec<AssistantBlock>,
    usage: Usage,
    stop_reason: StopReason,
    timestamp: i64,
    duration_ms: Option<u64>,
) -> AssistantMessage {
    AssistantMessage {
        content,
        api: ApiKind::ProviderEncoded,
        provider: turn.provider.clone(),
        model: turn.model.clone(),
        response_model: None,
        response_id: None,
        provider_thinking_level: None,
        thinking_level: turn.thinking,
        service_tier: ServiceTier::Standard,
        usage,
        stop_reason,
        error_message: None,
        failure: None,
        raw_stop_reason: None,
        timestamp,
        duration_ms,
    }
}

fn build_tool_output(content: Vec<UserBlock>, is_error: bool) -> ToolOutput {
    ToolOutput {
        content,
        details: None,
        structured_content: None,
        is_error,
        terminate: false,
        end_run: false,
    }
}

fn sync_tool_call_blocks(round: &mut RoundState) {
    for tracked in round.tool_calls.values() {
        if let Some(AssistantBlock::ToolCall(call)) = round.blocks.get_mut(tracked.content_index) {
            call.id = tracked.effective_id.clone();
            call.name = tracked.tool_name.clone();
            call.arguments = tracked.arguments.clone();
        }
    }
}

pub(crate) async fn run_main_updates(
    mut rx: mpsc::UnboundedReceiver<SessionStreamItem>,
    adapter: Arc<dyn AcpAdapter>,
    cx: DriverInitContext,
    config: Arc<Mutex<ConfigSnapshot>>,
    coordinator: Arc<TurnCoordinator>,
) {
    while let Some(item) = rx.recv().await {
        match item {
            SessionStreamItem::Barrier(ack) => {
                let _ = ack.send(());
            }
            SessionStreamItem::Update(notif) => match notif.update {
                SessionUpdate::AgentThoughtChunk(chunk) => {
                    let message_id = chunk.message_id.as_ref().map(|id| id.0.as_ref());
                    if let ContentBlock::Text(t) = chunk.content {
                        coordinator.apply_thought_chunk(t.text, message_id).await;
                    }
                }
                SessionUpdate::AgentMessageChunk(chunk) => {
                    let message_id = chunk.message_id.as_ref().map(|id| id.0.as_ref());
                    if let ContentBlock::Text(t) = chunk.content {
                        coordinator.apply_message_chunk(t.text, message_id).await;
                    }
                }
                SessionUpdate::ToolCall(tc) => {
                    coordinator.apply_tool_call(tc).await;
                }
                SessionUpdate::ToolCallUpdate(upd) => {
                    coordinator.apply_tool_call_update(upd).await;
                }
                SessionUpdate::UsageUpdate(u) => {
                    let parsed = adapter.parse_usage_update(
                        u.used,
                        u.size,
                        u.meta.map(Value::Object).as_ref(),
                    );
                    if let Some(used) = parsed.used {
                        let fallback_window = config
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .current_model
                            .as_ref()
                            .and_then(|m| m.context_window)
                            .unwrap_or(0);
                        let window = parsed.window.unwrap_or(fallback_window);
                        cx.set_context_usage(used, window);
                    }
                    if let Some(turn_usage) = parsed.turn_usage {
                        coordinator.record_turn_usage(turn_usage).await;
                    }
                }
                SessionUpdate::SessionInfoUpdate(info) => {
                    if let agent_client_protocol_schema::MaybeUndefined::Value(title) = info.title
                        && let Err(err) = cx.set_title(title).await
                    {
                        debug!(%err, "failed to record ACP session title");
                    }
                }
                SessionUpdate::ConfigOptionUpdate(upd) => {
                    config
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .apply_options(adapter.as_ref(), &upd.config_options);
                }
                _ => {}
            },
        }
    }
}

fn extract_tool_result_blocks(
    content: Option<&[ToolCallContent]>,
    raw_output: Option<&Value>,
) -> Vec<UserBlock> {
    let mut blocks = Vec::new();
    if let Some(items) = content {
        for item in items {
            match item {
                ToolCallContent::Content(inner) => match &inner.content {
                    ContentBlock::Text(t) if !t.text.is_empty() => {
                        blocks.push(UserBlock::Text {
                            text: t.text.clone(),
                        });
                    }
                    ContentBlock::Image(img) => {
                        blocks.push(UserBlock::Image {
                            data: Arc::from(img.data.as_str()),
                            mime_type: img.mime_type.clone(),
                        });
                    }
                    _ => {}
                },
                ToolCallContent::Diff(diff) => {
                    blocks.push(UserBlock::Text {
                        text: format!("Modified {}", diff.path.display()),
                    });
                }
                _ => {}
            }
        }
    }
    if blocks.is_empty()
        && let Some(raw) = raw_output
    {
        let text = match raw {
            Value::String(s) => s.clone(),
            Value::Null => String::new(),
            other => other.to_string(),
        };
        if !text.is_empty() {
            blocks.push(UserBlock::Text { text });
        }
    }
    blocks
}

pub(crate) fn map_stop_reason(reason: AcpStopReason) -> StopReason {
    match reason {
        AcpStopReason::EndTurn | AcpStopReason::Refusal => StopReason::Stop,
        AcpStopReason::MaxTokens | AcpStopReason::MaxTurnRequests => StopReason::Length,
        AcpStopReason::Cancelled => StopReason::Aborted,
        _ => StopReason::Stop,
    }
}

/// Converts the usage reports of one `session/prompt` wave into per-report deltas. Adapters
/// with [`AcpAdapter::turn_usage_is_cumulative`] report running totals, which are diffed
/// against the previous report; others report deltas already and pass through unchanged.
pub(crate) struct UsageTracker {
    cumulative: bool,
    last: Option<Usage>,
}

impl UsageTracker {
    pub(crate) fn new(cumulative: bool) -> Self {
        Self {
            cumulative,
            last: None,
        }
    }

    /// Forgets the previous total, for a new prompt wave whose counters start over.
    pub(crate) fn reset(&mut self) {
        self.last = None;
    }

    pub(crate) fn delta(&mut self, usage: Usage) -> Usage {
        if !self.cumulative {
            return usage;
        }
        let delta = diff_cumulative_usage(&usage, self.last.as_ref());
        self.last = Some(usage);
        delta
    }
}

/// `current - prev`, except that any decreasing counter means the agent started counting
/// again, so `current` is already a delta.
fn diff_cumulative_usage(current: &Usage, prev: Option<&Usage>) -> Usage {
    let Some(prev) = prev else {
        return current.clone();
    };
    if current.total_tokens < prev.total_tokens
        || current.input < prev.input
        || current.output < prev.output
    {
        return current.clone();
    }
    let reasoning = match (current.reasoning, prev.reasoning) {
        (Some(cur), Some(old)) => Some(cur.saturating_sub(old)),
        (Some(cur), None) => Some(cur),
        (None, _) => None,
    };
    let cache_write_1h = match (current.cache_write_1h, prev.cache_write_1h) {
        (Some(cur), Some(old)) => Some(cur.saturating_sub(old)),
        (Some(cur), None) => Some(cur),
        (None, _) => None,
    };
    Usage {
        input: current.input.saturating_sub(prev.input),
        output: current.output.saturating_sub(prev.output),
        cache_read: current.cache_read.saturating_sub(prev.cache_read),
        cache_write: current.cache_write.saturating_sub(prev.cache_write),
        cache_write_1h,
        reasoning,
        total_tokens: current.total_tokens.saturating_sub(prev.total_tokens),
        cost: current.cost,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use agent_client_protocol_schema::v1::ToolCall as AcpToolCall;
    use async_trait::async_trait;
    use axo::{
        Axo, DriverInitContext, DriverModel, DriverRun, JsonlStore, RunCancel, SessionBackend,
        SessionCapabilities, SessionDriver, SessionDriverFactory, SessionOptions, store::Entry,
    };
    use axo_agent::{AgentMessage, QueuedMessage, RunOutcome};
    use axo_ai::{FileCredentialStore, Models, ModelsConfig, ModelsOptions, StopReason, Usage};
    use serde_json::Value;

    use super::{TurnCoordinator, diff_cumulative_usage};
    use crate::adapter::{AcpAdapter, AcpRunBridge, GenericAcpAdapter};

    struct MultiRoundNoFinalMessageIdDriver {
        cx: DriverInitContext,
    }

    #[async_trait]
    impl SessionDriver for MultiRoundNoFinalMessageIdDriver {
        fn capabilities(&self) -> SessionCapabilities {
            SessionCapabilities {
                can_prompt: true,
                can_fork_leaf: true,
                can_fork_at_entry: true,
                ..SessionCapabilities::default()
            }
        }

        async fn run(
            &self,
            run: Arc<DriverRun>,
            _input: Vec<QueuedMessage>,
            _cancel: RunCancel,
        ) -> Result<RunOutcome, axo::Error> {
            let adapter: Arc<dyn AcpAdapter> = Arc::new(GenericAcpAdapter::new(
                "turn-test",
                "Turn Test",
                "/bin/true",
            ));
            let bridge = Arc::new(AcpRunBridge::new(self.cx.clone()));
            let coordinator = TurnCoordinator::new(adapter, bridge);
            let _abort = coordinator
                .begin_turn(
                    Arc::clone(&run),
                    "lineage-1".to_owned(),
                    "turn-test".to_owned(),
                    "test-model".to_owned(),
                    None,
                )
                .await;

            // Round 1: emits a message chunk with a message_id and a completed tool call.
            coordinator
                .apply_message_chunk("Calling tool...".to_owned(), Some("step-1"))
                .await;
            let tc: AcpToolCall = serde_json::from_value(serde_json::json!({
                "toolCallId": "tc-1",
                "title": "echo",
                "status": "completed"
            }))
            .expect("valid AcpToolCall");
            coordinator.apply_tool_call(tc).await;

            // Round 2 (final answer): arrives without a message_id.
            // It must NOT inherit Round 1's step-1 id into driver_checkpoint.
            coordinator
                .apply_message_chunk("Final answer.".to_owned(), None)
                .await;
            coordinator.finish_turn(StopReason::Stop, None).await?;
            coordinator.end_turn().await;
            Ok(RunOutcome::Done)
        }
    }

    struct MultiRoundFactory;

    #[async_trait]
    impl SessionDriverFactory for MultiRoundFactory {
        fn id(&self) -> &str {
            "turn-test"
        }

        fn display_name(&self) -> &str {
            "Turn Test"
        }

        fn models(&self) -> Vec<DriverModel> {
            vec![DriverModel {
                driver: "turn-test".to_owned(),
                id: "test-model".to_owned(),
                name: "Test Model".to_owned(),
                context_window: Some(32_000),
                thinking_levels: Vec::new(),
            }]
        }

        async fn create(
            &self,
            cx: DriverInitContext,
        ) -> Result<Arc<dyn SessionDriver>, axo::Error> {
            Ok(Arc::new(MultiRoundNoFinalMessageIdDriver { cx }))
        }

        async fn resume(
            &self,
            cx: DriverInitContext,
            _saved_state: Option<Value>,
        ) -> Result<Arc<dyn SessionDriver>, axo::Error> {
            self.create(cx).await
        }
    }

    #[tokio::test]
    async fn final_round_without_message_id_does_not_inherit_prior_round_checkpoint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let models = Arc::new(
            Models::load(ModelsOptions {
                http_client: None,
                websocket_client: None,
                cache_dir: None,
                config: ModelsConfig::default(),
                extended_context: false,
                credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
            })
            .await
            .expect("load models"),
        );
        let axo = Arc::new(
            Axo::builder(
                models,
                Arc::new(JsonlStore::new(dir.path().join("sessions"))),
            )
            .cache_dir(dir.path().join("cache"))
            .driver(Arc::new(MultiRoundFactory))
            .expect("register driver")
            .build(),
        );

        let opts = SessionOptions {
            cwd: dir.path().to_path_buf(),
            backend: Some(SessionBackend::Driver {
                driver: "turn-test".to_owned(),
            }),
            ..Default::default()
        };
        let session = axo.create_session(opts).await.expect("create session");
        session.prompt("run tool").await.expect("prompt");

        let snapshot = session.attach(None).await;
        let assistant_entries: Vec<(&axo_ai::AssistantMessage, &Option<Value>)> = snapshot
            .missed
            .iter()
            .filter_map(|e| match &*e.entry {
                Entry::Message {
                    message: AgentMessage::Llm(axo_ai::Message::Assistant(msg)),
                    driver_checkpoint,
                    ..
                } => Some((msg, driver_checkpoint)),
                _ => None,
            })
            .collect();

        assert_eq!(
            assistant_entries.len(),
            2,
            "expected tool-use round + final round"
        );
        assert_eq!(assistant_entries[0].0.stop_reason, StopReason::ToolUse);
        assert!(
            assistant_entries[0].1.is_none(),
            "tool-use round must not carry a fork checkpoint"
        );
        assert_eq!(assistant_entries[1].0.stop_reason, StopReason::Stop);
        assert!(
            assistant_entries[1].1.is_none(),
            "final round without message_id must emit driver_checkpoint: None instead of inheriting round 1"
        );
        session.shutdown().await;
    }

    #[test]
    fn diff_cumulative_usage_handles_accumulation_reset_and_matching_total() {
        let u1 = Usage {
            input: 712,
            output: 115,
            cache_read: 0,
            cache_write: 0,
            cache_write_1h: None,
            reasoning: Some(96),
            total_tokens: 827,
            cost: None,
        };
        let u2 = Usage {
            input: 1560,
            output: 164,
            cache_read: 0,
            cache_write: 0,
            cache_write_1h: None,
            reasoning: Some(112),
            total_tokens: 1724,
            cost: None,
        };
        assert_eq!(diff_cumulative_usage(&u1, None), u1);
        let d2 = diff_cumulative_usage(&u2, Some(&u1));
        assert_eq!(d2.input, 848);
        assert_eq!(d2.output, 49);
        assert_eq!(d2.reasoning, Some(16));
        assert_eq!(d2.total_tokens, 897);

        // Matching PromptResponse.usage yields zero delta.
        let d_same = diff_cumulative_usage(&u2, Some(&u2));
        assert_eq!(d_same.input, 0);
        assert_eq!(d_same.output, 0);
        assert_eq!(d_same.reasoning, Some(0));
        assert_eq!(d_same.total_tokens, 0);

        // Lower values indicate a fresh prompt wave.
        let fresh = Usage {
            input: 300,
            output: 20,
            total_tokens: 320,
            ..Usage::default()
        };
        assert_eq!(diff_cumulative_usage(&fresh, Some(&u2)), fresh);
    }
}
