//! Live per-session driver bridges: [`DriverInitContext`] and [`DriverRun`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use axo_agent::{AgentEvent, AgentMessage, MessageOrigin, QueuedMessage, SteerSignal, ToolOutput};
use axo_ai::{
    Accumulator, ApiKind, AssistantEvent, AssistantMessage, JsonMap, Message, StopReason,
    ThinkingLevel, ToolCall, ToolResultMessage, UserBlock, now_ms,
};
use axo_macros::expose;
use serde_json::Value;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use super::{AckedMidTurn, DriverToolOutcome, MidTurnAck, PendingMidTurn};
use crate::error::Error;
use crate::exec::host::ProcessSupervisor;
use crate::jobs::child::turn_budget_wrap_up;
use crate::session::events::{ContextUsage, SessionEvent};
use crate::session::prompt::{DeliveryMode, GuidanceOptions, SessionGuidance};
use crate::session::{SessionHooks, SessionToolInfo, journal};
use crate::store::{Entry, EntryId, NameSource};
use crate::tools::SessionTools;
use crate::tools::output::{MAX_YIELD_FAILURES, YIELD};

const YIELD_NUDGE_TEXT: &str = "You ended your turn without calling yield. Call yield now with your final result; your run ends when it is accepted.";

/// Handle passed to [`super::SessionDriverFactory::create`] and
/// [`super::SessionDriverFactory::resume`]. Holds a `Weak` reference to session internals
/// so dropping [`crate::Session`] always drops the driver cleanly without reference cycles.
#[derive(Clone)]
pub struct DriverInitContext {
    hooks: Weak<SessionHooks>,
    session_id: String,
    driver_id: String,
    cwd: PathBuf,
    supervisor: Arc<ProcessSupervisor>,
    tools: Arc<SessionTools>,
    initial_model_id: Option<String>,
    initial_thinking: Option<ThinkingLevel>,
    seed_override: Option<(EntryId, String)>,
    explicit_seed: Option<Option<String>>,
    cancel: CancellationToken,
}

impl DriverInitContext {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::session) fn new(
        hooks: Weak<SessionHooks>,
        session_id: String,
        driver_id: String,
        cwd: PathBuf,
        supervisor: Arc<ProcessSupervisor>,
        tools: Arc<SessionTools>,
        initial_model_id: Option<String>,
        initial_thinking: Option<ThinkingLevel>,
    ) -> Self {
        Self {
            hooks,
            session_id,
            driver_id,
            cwd,
            supervisor,
            tools,
            initial_model_id,
            initial_thinking,
            seed_override: None,
            explicit_seed: None,
            cancel: CancellationToken::new(),
        }
    }

    pub(in crate::session) fn with_seed_override(
        mut self,
        seed: Option<(EntryId, String)>,
    ) -> Self {
        self.seed_override = seed;
        self
    }

    pub(in crate::session) fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    fn upgrade(&self) -> Result<Arc<SessionHooks>, Error> {
        self.hooks.upgrade().ok_or(Error::SessionClosed)
    }
}

#[expose]
impl DriverInitContext {
    #[ext(skip = "driver initialization context")]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    #[ext(skip = "driver initialization context")]
    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    #[ext(skip = "driver initialization context")]
    pub fn supervisor(&self) -> &Arc<ProcessSupervisor> {
        &self.supervisor
    }

    #[ext(skip = "driver initialization context")]
    pub fn tools(&self) -> &Arc<SessionTools> {
        &self.tools
    }

    #[ext(skip = "driver initialization context")]
    pub fn initial_model_id(&self) -> Option<&str> {
        self.initial_model_id.as_deref()
    }

    #[ext(skip = "driver initialization context")]
    pub fn initial_thinking(&self) -> Option<ThinkingLevel> {
        self.initial_thinking
    }

    /// Returns a cloned context whose [`Self::history_seed`] and [`Self::compacted_context`]
    /// unconditionally return `seed`, overriding journal reads.
    #[ext(skip = "driver initialization context")]
    pub fn with_explicit_seed(&self, seed: Option<String>) -> Self {
        let mut next = self.clone();
        next.explicit_seed = Some(seed);
        next
    }

    /// Cancellation token tripped if the host aborts an in-progress backend switch or shuts down
    /// the session while the driver is initializing or resuming.
    #[ext(skip = "driver initialization context")]
    pub fn cancel(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Current structured session guidance; returns empty guidance if the session has closed.
    #[ext(skip = "driver initialization context")]
    pub fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        self.hooks
            .upgrade()
            .map(|hooks| hooks.guidance(opts.clone()))
            .unwrap_or(SessionGuidance {
                sections: Default::default(),
                mode: None,
                delivery: opts.delivery,
                invocation: opts.invocation,
            })
    }

    /// Serialized compaction summary plus kept pre-compaction turns from the latest
    /// `Entry::Compaction` on the active branch, if any. When [`Self::with_explicit_seed`] was
    /// set, returns that value without reading the journal (including `Some(None)` suppressing
    /// journal reads).
    #[ext(skip = "driver initialization context")]
    pub fn compacted_context(&self) -> Option<String> {
        if let Some(seed) = &self.explicit_seed {
            return seed.clone();
        }
        let hooks = self.hooks.upgrade()?;
        if let Some((pending_id, text)) = &self.seed_override
            && !hooks.journal.view().has(pending_id.as_str())
        {
            return Some(text.clone());
        }
        hooks.compacted_context_for_driver()
    }

    /// Best-effort conversation history seed for starting a fresh external conversation when
    /// resuming a prior external session failed because it no longer exists, or during
    /// [`super::SessionDriver::navigate`] on `Fresh` and fallback paths. Prefers
    /// [`Self::compacted_context`], falling back to the active branch's serialized messages.
    /// When [`Self::with_explicit_seed`] was set, returns that value without reading the
    /// journal (including `Some(None)` suppressing journal reads).
    #[ext(skip = "driver initialization context")]
    pub fn history_seed(&self) -> Option<String> {
        if let Some(seed) = &self.explicit_seed {
            return seed.clone();
        }
        if let Some(compacted) = self.compacted_context() {
            return Some(compacted);
        }
        let hooks = self.hooks.upgrade()?;
        hooks.history_seed_for_driver()
    }

    /// Appends a visible custom notice to the journal (e.g. when a missing external session had
    /// to be replaced with a fresh history-seeded conversation).
    #[ext(skip = "driver initialization context")]
    pub async fn append_notice(&self, custom_type: String, text: String) -> Result<(), Error> {
        let hooks = self.upgrade()?;
        hooks
            .append(vec![Entry::CustomMessage {
                base: journal::base(),
                custom_type,
                content: vec![UserBlock::Text { text }],
                display: true,
                details: None,
            }])
            .await
            .map(drop)
    }

    #[ext(skip = "driver initialization context")]
    pub fn tool_catalog(&self) -> Vec<SessionToolInfo> {
        self.hooks
            .upgrade()
            .map(|hooks| hooks.tool_infos())
            .unwrap_or_default()
    }

    #[ext(skip = "driver initialization context")]
    pub fn tool_catalog_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo> {
        self.hooks
            .upgrade()
            .map(|hooks| hooks.tool_infos_for(delivery))
            .unwrap_or_default()
    }

    /// Routes a tool call through the active [`DriverRun`] when a turn is running,
    /// otherwise executes it as a standalone `HostToolCall`.
    #[ext(skip = "driver initialization context")]
    pub async fn execute_tool(
        &self,
        call_id: Option<String>,
        name: String,
        args: JsonMap,
        cancel: CancellationToken,
    ) -> Result<DriverToolOutcome, Error> {
        let hooks = self.upgrade()?;
        hooks.execute_tool(call_id, name, args, cancel).await
    }

    /// Persists opaque driver resume metadata as `Entry::DriverState` for mid-session updates
    /// (such as `run` or `reset_compacted`). Do not call this from `create` or `resume`;
    /// `Session` persists [`super::SessionDriver::initial_state`] once on start/resume (when new
    /// or changed) and on in-place backend switch.
    /// NEVER store secrets, tokens, or credentials in `state` (entries are saved to
    /// disk and observable by extensions).
    #[ext(skip = "driver initialization context")]
    pub async fn save_state(
        &self,
        state: Value,
        last_dispatched_submission_id: Option<String>,
    ) -> Result<(), Error> {
        let hooks = self.upgrade()?;
        hooks
            .append(vec![Entry::DriverState {
                base: journal::base(),
                driver: self.driver_id.clone(),
                state,
                last_dispatched_submission_id,
            }])
            .await
            .map(drop)
    }

    /// Updates driver-reported context usage and broadcasts `SessionEvent::Context`.
    /// When `window == 0`, preserves the last known non-zero window (or the selected model's
    /// advertised context window) so partial updates never zero out the gauge ceiling.
    #[ext(skip = "driver initialization context")]
    pub fn set_context_usage(&self, used: u64, window: u64) {
        if let Some(hooks) = self.hooks.upgrade() {
            let mut guard = hooks
                .driver_context
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let effective_window = if window > 0 {
                window
            } else {
                guard
                    .map(|prev| prev.window)
                    .filter(|&w| w > 0)
                    .or_else(|| {
                        hooks
                            .selection()
                            .model
                            .as_ref()
                            .and_then(|model| model.context_window())
                            .filter(|&w| w > 0)
                    })
                    .unwrap_or(0)
            };
            let usage = ContextUsage {
                tokens: used,
                window: effective_window,
                trigger: None,
                reserve: None,
            };
            *guard = Some(usage);
            drop(guard);
            let _ = hooks.events.send(Arc::new(SessionEvent::Context(usage)));
        }
    }

    /// Updates the session title only when the session has no title yet (driver titles act as a
    /// fallback for hosts without their own titler and never overwrite host- or user-set titles
    /// or wipe existing icons).
    #[ext(skip = "driver initialization context")]
    pub async fn set_title(&self, title: String) -> Result<(), Error> {
        let hooks = self.upgrade()?;
        let (has_title, user_named, existing_icon) = hooks
            .latest_info(|name, icon, source| {
                let has_title = name.as_deref().is_some_and(|n| !n.trim().is_empty());
                Some((has_title, *source == Some(NameSource::User), icon.clone()))
            })
            .unwrap_or((false, false, None));
        if has_title || user_named {
            return Ok(());
        }
        let name = crate::session::normalize_single_line(Some(title));
        if name.is_none() {
            return Ok(());
        }
        hooks
            .append_session_info(name, existing_icon, NameSource::Generated)
            .await
            .map(drop)
    }

    #[ext(skip = "driver initialization context")]
    pub fn subscribe_events(&self) -> Option<broadcast::Receiver<Arc<SessionEvent>>> {
        self.hooks.upgrade().map(|hooks| hooks.events.subscribe())
    }

    #[ext(skip = "driver initialization context")]
    pub fn active_run(&self) -> Option<Arc<DriverRun>> {
        self.hooks
            .upgrade()
            .and_then(|hooks| hooks.active_driver_run())
    }
}

/// Active-run bridge passed to [`super::SessionDriver::run`] for streaming deltas, executing
/// axo-managed tools with immediate job-receipt settlement, committing incremental rounds,
/// and two-phase mid-turn steer/setup/delivery acknowledgment.
pub struct DriverRun {
    hooks: Arc<SessionHooks>,
    run_id: String,
    can_steer_mid_turn: bool,
    executed: Mutex<HashMap<String, DriverToolOutcome>>,
    end_run_requested: AtomicBool,
    wrap_up_emitted: AtomicBool,
}

impl DriverRun {
    pub(in crate::session) fn new(
        hooks: Arc<SessionHooks>,
        run_id: String,
        can_steer_mid_turn: bool,
    ) -> Self {
        Self {
            hooks,
            run_id,
            can_steer_mid_turn,
            executed: Mutex::new(HashMap::new()),
            end_run_requested: AtomicBool::new(false),
            wrap_up_emitted: AtomicBool::new(false),
        }
    }
}

#[expose]
impl DriverRun {
    #[ext(skip = "driver run bridge")]
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    #[ext(skip = "driver run bridge")]
    pub fn emit_assistant_start(&self, partial: AssistantMessage) {
        let start_event = AgentEvent::MessageStart {
            message: AgentMessage::Llm(Message::Assistant(partial.clone())),
        };
        let assistant_start = AssistantEvent::Start { partial };
        let mut live = self.hooks.live();
        live.streaming
            .get_or_insert_with(Accumulator::new)
            .apply(&assistant_start);
        let _ = self
            .hooks
            .events
            .send(Arc::new(SessionEvent::Agent(start_event)));
        let _ = self
            .hooks
            .events
            .send(Arc::new(SessionEvent::Agent(AgentEvent::MessageUpdate {
                event: assistant_start,
            })));
    }

    #[ext(skip = "driver run bridge")]
    pub fn emit_assistant_delta(&self, event: AssistantEvent) {
        let wrapped = AgentEvent::MessageUpdate {
            event: event.clone(),
        };
        self.hooks.relay_live(&wrapped, |live| {
            live.streaming
                .get_or_insert_with(Accumulator::new)
                .apply(&event);
        });
    }

    /// Emits `ToolExecutionStart` for driver built-ins or hook-denied calls not executed
    /// through [`Self::execute_tool`].
    #[ext(skip = "driver run bridge")]
    pub fn emit_tool_start(&self, call_id: String, name: String, args: JsonMap) {
        let call = ToolCall {
            id: call_id,
            name,
            arguments: args,
            arguments_error: None,
            thought_signature: None,
        };
        self.hooks.relay_tool_start(call);
    }

    /// Emits `ToolExecutionEnd` for driver built-ins or hook-denied calls.
    #[ext(skip = "driver run bridge")]
    pub fn emit_tool_end(
        &self,
        call_id: String,
        name: String,
        mut result: ToolOutput,
        duration_ms: Option<u64>,
    ) {
        result.structured_content = None;
        self.hooks
            .relay_tool_end(call_id, name, result, duration_ms);
    }

    /// Executes an axo-managed tool through `axo_agent::execute_top_level_call`, immediately
    /// settling any `JobRegistry` receipts with `Entry::JobReceipt` before releasing the
    /// invocation guard (so same-prompt `bash`/`spawn` -> `wait` works and aborts never leak
    /// pending jobs).
    #[ext(skip = "driver run bridge")]
    pub async fn execute_tool(
        &self,
        call_id: String,
        name: String,
        args: JsonMap,
        cancel: CancellationToken,
    ) -> Result<DriverToolOutcome, Error> {
        let steer = if self.can_steer_mid_turn {
            self.hooks.queue.steer_signal()
        } else {
            SteerSignal::never()
        };
        let (top, _) = self
            .hooks
            .execute_and_settle_tool(call_id, name, args, steer, cancel, |top, receipts| {
                let has_receipts = receipts.start.is_some()
                    || !receipts.admitted_jobs.is_empty()
                    || !receipts.delivered_jobs.is_empty();
                has_receipts.then(|| Entry::JobReceipt {
                    base: journal::base(),
                    call_id: top.call_id.clone(),
                    admitted_jobs: std::mem::take(&mut receipts.admitted_jobs),
                    delivered_jobs: std::mem::take(&mut receipts.delivered_jobs),
                })
            })
            .await?;

        if top.output.end_run || top.output.terminate {
            self.end_run_requested.store(true, Ordering::Release);
        }

        // Record `yield` tool errors immediately so `Stop` hooks and fatal failure checks
        // see them before `session/prompt` returns and `commit_round` runs.
        if top.name == YIELD
            && top.output.is_error
            && let Some(output) = self.hooks.yield_state()
            && output.record_failures(1) >= MAX_YIELD_FAILURES
        {
            self.end_run_requested.store(true, Ordering::Release);
            let outcome = DriverToolOutcome {
                call_id: top.call_id.clone(),
                name: top.name,
                arguments: top.arguments,
                output: top.output,
                duration_ms: top.duration_ms,
            };
            self.executed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(top.call_id, outcome);
            return Err(Error::InvalidInput(format!(
                "yield was rejected {MAX_YIELD_FAILURES} times"
            )));
        }

        let outcome = DriverToolOutcome {
            call_id: top.call_id.clone(),
            name: top.name,
            arguments: top.arguments,
            output: top.output,
            duration_ms: top.duration_ms,
        };
        self.executed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(top.call_id, outcome.clone());
        Ok(outcome)
    }

    #[ext(skip = "driver run bridge")]
    pub fn take_executed_tool(&self, call_id: &str) -> Option<DriverToolOutcome> {
        self.executed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(call_id)
    }

    /// Atomically commits one internal round (`[Assistant, ToolResults...]`), stamping
    /// `ApiKind::ProviderEncoded`, `prompt_estimate: None`, and `setup: Some(reply_setup())`,
    /// merging cached `details` / `duration_ms` from [`Self::execute_tool`], updating live
    /// usage and child progress, and clearing live streaming state.
    #[ext(skip = "driver run bridge")]
    pub async fn commit_round(
        &self,
        mut assistant: AssistantMessage,
        mut results: Vec<ToolResultMessage>,
        driver_checkpoint: Option<Value>,
    ) -> Result<(), Error> {
        assistant.api = ApiKind::ProviderEncoded;
        let is_aborted = assistant.stop_reason == StopReason::Aborted;
        {
            let mut executed = self.executed.lock().unwrap_or_else(PoisonError::into_inner);
            for result in &mut results {
                if let Some(outcome) = executed.remove(&result.tool_call_id) {
                    if result.details.is_none() {
                        result.details = outcome.output.details;
                    }
                    if result.duration_ms.is_none() {
                        result.duration_ms = Some(outcome.duration_ms);
                    }
                    if result.content.is_empty() {
                        result.content = outcome.output.content;
                    }
                }
            }
        }
        self.hooks.live().streaming = None;
        let setup = Some(self.hooks.reply_setup());
        let assistant_usage = assistant.usage.clone();
        let assistant_msg = AgentMessage::Llm(Message::Assistant(assistant));
        let mut batch = Vec::with_capacity(1 + results.len());
        batch.push(Entry::Message {
            base: journal::base(),
            message: assistant_msg.clone(),
            submission_id: None,
            admitted_jobs: Vec::new(),
            delivered_jobs: Vec::new(),
            setup,
            prompt_estimate: None,
            driver_checkpoint,
        });
        for result in &results {
            batch.push(Entry::Message {
                base: journal::base(),
                message: AgentMessage::Llm(Message::ToolResult(result.clone())),
                submission_id: None,
                admitted_jobs: Vec::new(),
                delivered_jobs: Vec::new(),
                setup: None,
                prompt_estimate: None,
                driver_checkpoint: None,
            });
        }
        self.hooks.append(batch).await?;
        let (open, usage) = {
            let mut live = self.hooks.live();
            live.usage += &assistant_usage;
            (live.run_id.is_some(), live.usage.clone())
        };
        if !is_aborted {
            if open {
                self.hooks.publish_child_progress(usage);
            }
            if !results.is_empty()
                && let Some(child) = self.hooks.child_state()
            {
                child.budget.request();
            }
        }
        let _ = self
            .hooks
            .events
            .send(Arc::new(SessionEvent::Agent(AgentEvent::MessageEnd {
                message: assistant_msg.clone(),
                origin: MessageOrigin::Run,
            })));
        for result in &results {
            let _ = self
                .hooks
                .events
                .send(Arc::new(SessionEvent::Agent(AgentEvent::MessageEnd {
                    message: AgentMessage::Llm(Message::ToolResult(result.clone())),
                    origin: MessageOrigin::Run,
                })));
        }
        let _ = self
            .hooks
            .events
            .send(Arc::new(SessionEvent::Agent(AgentEvent::TurnEnd {
                message: assistant_msg,
                tool_results: results,
            })));
        if !is_aborted
            && self
                .hooks
                .yield_state()
                .is_some_and(|output| output.failures() >= MAX_YIELD_FAILURES)
        {
            return Err(Error::InvalidInput(format!(
                "yield was rejected {MAX_YIELD_FAILURES} times"
            )));
        }
        Ok(())
    }

    /// Commits user/host/delivery messages to the journal (`Entry::Message { submission_id }`).
    /// Must be called AFTER [`Self::commit_round`] flushes any preceding round so call-result
    /// adjacency is preserved.
    #[ext(skip = "driver run bridge")]
    pub async fn commit_user_messages(&self, messages: Vec<QueuedMessage>) -> Result<(), Error> {
        self.commit_user_messages_with_state(messages, None).await
    }

    /// Atomically commits an optional `Entry::DriverState` together with user/host/delivery
    /// messages in a single journal append (one fsync; ensures `last_dispatched_submission_id`
    /// is never persisted without the corresponding `Entry::Message`).
    #[ext(skip = "driver run bridge")]
    pub async fn commit_user_messages_with_state(
        &self,
        messages: Vec<QueuedMessage>,
        driver_state: Option<(String, Value, Option<String>)>,
    ) -> Result<(), Error> {
        if messages.is_empty() && driver_state.is_none() {
            return Ok(());
        }
        let jobs = &self.hooks.tools.runner.jobs;
        let mut batch = Vec::with_capacity(messages.len() + usize::from(driver_state.is_some()));
        let mut settled_receipts = Vec::with_capacity(messages.len());
        let mut events = Vec::with_capacity(messages.len());
        if let Some((driver, state, last_dispatched_submission_id)) = driver_state {
            batch.push(Entry::DriverState {
                base: journal::base(),
                driver,
                state,
                last_dispatched_submission_id,
            });
        }
        for queued in messages {
            let origin = MessageOrigin::Input(queued.id.clone());
            let mut receipts = jobs.receipts(&origin);
            batch.extend(receipts.start.take());
            batch.push(Entry::Message {
                base: journal::base(),
                message: queued.message.clone(),
                submission_id: receipts.submission_id.take(),
                admitted_jobs: std::mem::take(&mut receipts.admitted_jobs),
                delivered_jobs: std::mem::take(&mut receipts.delivered_jobs),
                setup: None,
                prompt_estimate: None,
                driver_checkpoint: None,
            });
            settled_receipts.push(receipts);
            events.push((queued.message, origin));
        }
        self.hooks
            .append_settled_many(batch, settled_receipts)
            .await?;
        for (message, origin) in events {
            let _ = self
                .hooks
                .events
                .send(Arc::new(SessionEvent::Agent(AgentEvent::MessageEnd {
                    message,
                    origin,
                })));
        }
        Ok(())
    }

    /// Non-destructively peeks pending steers, setup changes, deliveries, and mode notices
    /// (phase 1 of two-phase mid-turn ACK).
    #[ext(skip = "driver run bridge")]
    pub fn peek_mid_turn(&self) -> PendingMidTurn {
        let steers = self.hooks.queue.peek_steering();
        let has_setup_change = self.hooks.has_pending_setup();
        let has_deliveries = self.hooks.tools.runner.jobs.has_pending();
        let mode_notice = self.hooks.pending_mode_notice_text();
        PendingMidTurn {
            steers,
            has_setup_change,
            has_deliveries,
            mode_notice,
        }
    }

    /// Acknowledges and commits mid-turn steers, setup latches, and deliveries (phase 2 of
    /// two-phase mid-turn ACK), returning the committed messages grouped by stage.
    #[ext(skip = "driver run bridge")]
    pub async fn ack_mid_turn(&self, ack: MidTurnAck) -> Result<AckedMidTurn, Error> {
        let steers = if ack.steer_ids.is_empty() {
            Vec::new()
        } else {
            let _live = self.hooks.live();
            let acked = self.hooks.queue.ack_steering_ids(&ack.steer_ids);
            if !acked.is_empty() {
                let _ = self.hooks.events.send(Arc::new(SessionEvent::QueueChanged));
            }
            acked
        };
        if !steers.is_empty() {
            self.hooks.apply_keywords(&steers).await;
        }
        if ack.latch_setup || !steers.is_empty() {
            self.hooks.latch().await?;
        }
        let deliveries = if ack.take_deliveries {
            self.hooks.reserve_delivery()
        } else {
            Vec::new()
        };
        let mut committed = Vec::with_capacity(deliveries.len() + steers.len());
        committed.extend(deliveries.iter().cloned());
        committed.extend(steers.iter().cloned());
        if !committed.is_empty() {
            self.commit_user_messages(committed).await?;
        }
        let notices = if ack.latch_setup {
            self.hooks.announce_for_driver().await?
        } else {
            Vec::new()
        };
        Ok(AckedMidTurn {
            deliveries,
            steers,
            notices,
        })
    }

    #[ext(skip = "driver run bridge")]
    pub fn end_run_requested(&self) -> bool {
        self.end_run_requested.load(Ordering::Acquire)
    }

    /// Returns the one-shot child turn-budget wrap-up notice once the budget is reached.
    #[ext(skip = "driver run bridge")]
    pub fn take_budget_wrap_up(&self) -> Option<String> {
        let child = self.hooks.child_state()?;
        if child.budget.requests() < child.budget.limit {
            return None;
        }
        if self.wrap_up_emitted.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(turn_budget_wrap_up(
            child.budget.limit,
            child.output.is_some(),
        ))
    }

    /// Returns the yield nudge text when a child with an output schema ended without calling
    /// `yield`, consuming the one-shot nudge flag directly on `YieldState` so hooks such as
    /// `Stop` see it before `commit_round` runs.
    #[ext(skip = "driver run bridge")]
    pub fn needs_yield_nudge(&self) -> Option<String> {
        let output = self.hooks.yield_state()?;
        output.nudge().then(|| {
            let _ = output.take_nudge();
            YIELD_NUDGE_TEXT.into()
        })
    }

    /// Flushes any partial streaming assistant message and completed/pending tool calls as
    /// `StopReason::Aborted` on user cancellation or crash.
    #[ext(skip = "driver run bridge")]
    pub async fn flush_uncommitted_as_aborted(
        &self,
        partial_assistant: Option<AssistantMessage>,
    ) -> Result<(), Error> {
        let partial = partial_assistant.or_else(|| {
            self.hooks
                .live()
                .streaming
                .take()
                .and_then(|acc| acc.snapshot())
        });
        {
            let mut live = self.hooks.live();
            live.streaming = None;
            live.tool_calls.clear();
        }
        let Some(mut assistant) = partial else {
            return Ok(());
        };
        assistant.api = ApiKind::ProviderEncoded;
        assistant.stop_reason = StopReason::Aborted;
        let mut results = Vec::new();
        for call in assistant.tool_calls() {
            let result = if let Some(outcome) = self.take_executed_tool(&call.id) {
                ToolResultMessage {
                    tool_call_id: outcome.call_id,
                    tool_name: outcome.name,
                    content: outcome.output.content,
                    details: outcome.output.details,
                    is_error: outcome.output.is_error,
                    timestamp: now_ms(),
                    duration_ms: Some(outcome.duration_ms),
                }
            } else {
                ToolResultMessage {
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    content: vec![UserBlock::Text {
                        text: "Operation aborted".into(),
                    }],
                    details: None,
                    is_error: true,
                    timestamp: now_ms(),
                    duration_ms: None,
                }
            };
            results.push(result);
        }
        self.commit_round(assistant, results, None).await
    }
}
