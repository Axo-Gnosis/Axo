use std::sync::atomic::Ordering;
use std::sync::{Arc, MutexGuard, PoisonError};

use async_trait::async_trait;
use axo_agent::{
    Agent, AgentContext, AgentEvent, AgentMessage, CancelReason, HookError, IndependentGuard,
    LoopHooks, MessageOrigin, Persist, PersistError, QueuedMessage, RequestCache, RunOutcome,
    SteerSignal, Tool, ToolHost, ToolRuntime, TopLevelResult, TurnContext, TurnFinish,
};
use axo_ai::{
    Accumulator, AssistantMessage, JsonMap, Message, Model, StopReason, ToolCall,
    ToolResultMessage, Usage, UserBlock,
};
use futures::FutureExt;
use serde_json::Value;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use uuid::Uuid;

use super::children::ChildState;
use super::driver::{DriverRun, DriverToolOutcome, RunCancel, SessionDriver};
use super::{PendingNestedCall, SessionEvent, SessionHooks, journal};
use crate::compaction::{self, Limits};
use crate::error::Error;
use crate::jobs::{ChildProgress, Receipts, ToolActivity, tool_activity};
use crate::recovery;
use crate::store::{self, CompactionReason, Entry, EntryId, SeqEntry};
use crate::tools::output::{MAX_YIELD_FAILURES, YIELD, YIELD_NUDGE, YieldState};
use crate::tools::truncate::floor_char_boundary;

/// Outcome of one standalone top-level tool execution via [`crate::Session::call_tool`].
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallOutcome {
    pub call_id: String,
    /// Effective tool name after dispatcher routing.
    pub name: String,
    pub content: Vec<UserBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<Value>,
    pub is_error: bool,
    pub end_run: bool,
    pub duration_ms: u64,
    pub entry: SeqEntry,
}

/// The open run's live state, updated and relayed under the same lock.
#[derive(Default)]
pub(super) struct LiveRun {
    /// The open run's id, set by its `run_start` (or by recovery).
    pub(super) run_id: Option<String>,
    pub(super) streaming: Option<Accumulator>,
    pub(super) tool_calls: Vec<ToolCall>,
    pub(super) nested: Vec<PendingNestedCall>,
    /// Assistant usage of the open run so far; seeded from the journal when a run resumes.
    pub(super) usage: Usage,
}

/// How `run_to_settle` starts its run.
#[allow(clippy::large_enum_variant)] // One owned startup value; boxing would add an allocation.
pub(super) enum RunRequest {
    Prompt(Vec<QueuedMessage>),
    Continue,
    RecoverResponse {
        response: AssistantMessage,
        model: Model,
        results: Vec<ToolResultMessage>,
    },
}

async fn acquire_child_slot(hooks: &SessionHooks) -> Option<OwnedSemaphorePermit> {
    // ponytail: only a team's first runs reserve slots together; later member runs queue one by one
    let child = hooks.child.as_ref()?;
    let first_slot = child
        .first_slot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    let reserved = match first_slot {
        Some(receiver) => receiver.await.ok(),
        None => None,
    };
    Some(match reserved {
        Some(permit) => permit,
        None => match hooks.inherited.run_slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                if let Some(parent) = hooks
                    .inherited
                    .sessions
                    .registry(&child.link.parent_session_id)
                {
                    parent.child_queued(&hooks.session_id);
                }
                hooks
                    .inherited
                    .run_slots
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("never closed")
            }
        },
    })
}

struct RunActiveGuard {
    hooks: Arc<SessionHooks>,
    clear_driver_run: bool,
}

impl Drop for RunActiveGuard {
    fn drop(&mut self) {
        self.hooks.run_active.store(false, Ordering::Release);
        if self.clear_driver_run {
            *self
                .hooks
                .active_driver_run
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
        }
    }
}

struct SlotGuard {
    hooks: Arc<SessionHooks>,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        if let Some(child) = &self.hooks.child {
            drop(child.take_active_slot());
        }
    }
}

async fn run_guarded(
    hooks: &Arc<SessionHooks>,
    clear_driver_run: bool,
    panic_label: &'static str,
    work: impl std::future::Future<Output = Result<RunOutcome, Error>>,
    after: impl FnOnce(),
) -> Result<RunOutcome, Error> {
    let slot = acquire_child_slot(hooks).await;
    if let Some(child) = &hooks.child {
        child.set_active_slot(slot);
    }
    let _slot_guard = SlotGuard {
        hooks: hooks.clone(),
    };
    hooks.run_active.store(true, Ordering::Release);
    let active = RunActiveGuard {
        hooks: hooks.clone(),
        clear_driver_run,
    };
    let result = std::panic::AssertUnwindSafe(work).catch_unwind().await;
    drop(active);
    after();
    match result {
        Ok(result) => hooks.settle_run(result).await,
        Err(panic) => {
            let outcome = if hooks.shutdown.load(Ordering::Acquire) {
                RunOutcome::Aborted(CancelReason::Shutdown)
            } else {
                RunOutcome::Failed(panic_label.into())
            };
            let _ = hooks.settle_run(Ok(outcome)).await;
            std::panic::resume_unwind(panic)
        }
    }
}

/// Runs `request` on a native `Agent` and settles it. Callers spawn it, so the run ends
/// (and `run_end` is written) even when nobody awaits the result.
pub(super) async fn run_to_settle(
    agent: Arc<Agent>,
    hooks: Arc<SessionHooks>,
    request: RunRequest,
) -> Result<RunOutcome, Error> {
    let run_agent = agent.clone();
    run_guarded(
        &hooks,
        false,
        "Agent task panicked",
        async move {
            match request {
                RunRequest::Prompt(messages) => run_agent.prompt(messages).await,
                RunRequest::Continue => run_agent.continue_run().await,
                RunRequest::RecoverResponse {
                    response,
                    model,
                    results,
                } => run_agent.recover_response(response, model, results).await,
            }
            .map_err(Error::Agent)
        },
        || {
            // A fallible hook may have committed an omission or a prefix of edits before
            // failing. Reconcile even then; the next prompt must not resurrect raw failures.
            agent.set_messages(hooks.journal.view().projection.messages.clone());
        },
    )
    .await
}

/// Runs one prompt/delivery batch on an external [`SessionDriver`] and settles it.
pub(super) async fn run_external_to_settle(
    driver: Arc<dyn SessionDriver>,
    hooks: Arc<SessionHooks>,
    input: Vec<QueuedMessage>,
) -> Result<RunOutcome, Error> {
    let run_hooks = hooks.clone();
    run_guarded(
        &hooks,
        true,
        "Driver task panicked",
        async move {
            run_hooks.begin_child_run();
            if let Some(child) = &run_hooks.child {
                // Count round 1 at start so limit == 1 matches native prepare_request semantics.
                child.budget.request();
            }
            let run_id = Uuid::now_v7().to_string();
            run_hooks
                .append(vec![Entry::RunStart {
                    base: journal::base(),
                    run_id: run_id.clone(),
                }])
                .await?;
            {
                let mut live = run_hooks.live();
                live.run_id = Some(run_id.clone());
                live.usage = Usage::default();
            }
            let _ = run_hooks
                .events
                .send(Arc::new(SessionEvent::Agent(AgentEvent::AgentStart)));

            run_hooks.apply_keywords(&input).await;
            run_hooks.latch().await?;

            let cancel = RunCancel::new();
            let run = Arc::new(DriverRun::new(
                run_hooks.clone(),
                run_id,
                driver.capabilities().can_steer_mid_turn,
            ));
            // Publish the cancel handle before checking shutdown/stop_requested so a Stop
            // racing with startup is never lost.
            *run_hooks
                .active_driver_run
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some((run.clone(), cancel.clone()));
            if run_hooks.shutdown.load(Ordering::Acquire) {
                cancel.cancel(CancelReason::Shutdown);
            } else if run_hooks.stop_requested.swap(false, Ordering::AcqRel) {
                cancel.cancel(CancelReason::User);
            }

            driver.run(run, input, cancel).await
        },
        || {
            hooks.relay_live(
                &AgentEvent::AgentEnd {
                    messages: Vec::new(),
                },
                |live| {
                    live.streaming = None;
                    live.tool_calls.clear();
                },
            );
            hooks.publish_child_tools(Vec::new());
        },
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunOrigin {
    /// Initial spawn task or an inter-agent `send` (including mid-run user steers on it).
    Parent,
    /// Started from idle by a teammate's team-channel wake; stays inside the team.
    Peer,
    /// Started from idle by a user message from the Board (`!agent` / `!team`).
    UserBoard,
    /// Started from idle by a direct user message in the child's own side-chat tab.
    UserDirect,
}

/// Determines who initiated `run_id` from the durable journal entries of that run.
pub(super) fn run_origin(
    entries: &[store::SeqEntry],
    run_id: &str,
    parent_session_id: &str,
) -> RunOrigin {
    let mut first_run_seen = false;
    let mut is_first_run = false;
    let mut in_run = false;
    let mut first_user_sub_id: Option<&str> = None;

    for seq in entries {
        match &*seq.entry {
            Entry::RunStart { run_id: id, .. } => {
                if !first_run_seen {
                    first_run_seen = true;
                    if id == run_id {
                        is_first_run = true;
                    }
                }
                if id == run_id {
                    in_run = true;
                }
            }
            Entry::RunEnd { run_id: id, .. } if in_run && id == run_id => break,
            Entry::Message {
                message: AgentMessage::Llm(Message::User(_)),
                submission_id: Some(sub_id),
                ..
            } if in_run => {
                first_user_sub_id = Some(sub_id.as_str());
                break;
            }
            _ => {}
        }
    }

    let Some(sub_id) = first_user_sub_id else {
        return RunOrigin::Parent;
    };
    let provenance = entries.iter().find_map(|seq| match &*seq.entry {
        Entry::Submission {
            submission_id,
            provenance,
            ..
        } if submission_id == sub_id => Some(provenance.as_ref()),
        _ => None,
    });
    match provenance {
        Some(Some(crate::coordination::SubmissionProvenance::Agent { session_id, .. })) => {
            if is_first_run || session_id == parent_session_id {
                RunOrigin::Parent
            } else {
                RunOrigin::Peer
            }
        }
        Some(Some(crate::coordination::SubmissionProvenance::User {
            coordination_id: Some(_),
            ..
        })) => RunOrigin::UserBoard,
        Some(Some(crate::coordination::SubmissionProvenance::User {
            coordination_id: None,
            ..
        })) => RunOrigin::UserDirect,
        Some(None) => {
            if is_first_run {
                RunOrigin::Parent
            } else {
                RunOrigin::UserDirect
            }
        }
        _ => RunOrigin::Parent,
    }
}

impl SessionHooks {
    pub(super) fn child_state(&self) -> Option<&ChildState> {
        self.child.as_ref()
    }

    pub(super) fn yield_state(&self) -> Option<&Arc<YieldState>> {
        self.child.as_ref().and_then(|child| child.output.as_ref())
    }

    pub(super) fn begin_child_run(&self) {
        if let Some(child) = &self.child {
            child.budget.reset();
            if let Some(output) = &child.output {
                output.reset();
            }
            if let Some(parent) = self
                .inherited
                .sessions
                .registry(&child.link.parent_session_id)
            {
                parent.child_running(&self.session_id);
            }
        }
    }

    pub(super) fn publish_child_progress(&self, usage: Usage) {
        if let Some(child) = &self.child
            && let Some(parent) = self.parent_registry()
        {
            let turns = child.budget.requests();
            parent.child_progress(
                &self.session_id,
                ChildProgress {
                    turns,
                    max_turns: child.budget.limit,
                    wrapping_up: turns >= child.budget.limit,
                    yield_failures: child.output.as_ref().map_or(0, |output| output.failures()),
                    usage,
                    tools: Vec::new(),
                    waiting: false,
                },
            );
        }
    }

    pub(super) fn relay_tool_start(&self, call: ToolCall) {
        let event = AgentEvent::ToolExecutionStart {
            call_id: call.id.clone(),
            name: call.name.clone(),
            args: call.arguments.clone(),
            parent_call_id: None,
        };
        let tools = self.relay_live(&event, |live| {
            live.tool_calls.push(call);
            tool_activities(live)
        });
        self.publish_child_tools(tools);
    }

    pub(super) fn relay_tool_end(
        &self,
        call_id: String,
        name: String,
        result: axo_agent::ToolOutput,
        duration_ms: Option<u64>,
    ) {
        let event = AgentEvent::ToolExecutionEnd {
            call_id: call_id.clone(),
            name,
            result,
            parent_call_id: None,
            invocation: None,
            duration_ms,
        };
        let tools = self.relay_live(&event, |live| {
            live.tool_calls.retain(|call| call.id != call_id);
            tool_activities(live)
        });
        self.publish_child_tools(tools);
    }

    /// Appends `batch` and settles `receipts` even if the append fails.
    pub(super) async fn append_settled(
        &self,
        batch: Vec<Entry>,
        receipts: Receipts,
    ) -> Result<Vec<SeqEntry>, Error> {
        let appended = self.append(batch).await;
        self.tools
            .runner
            .jobs
            .settle(receipts, appended.is_ok())
            .await;
        appended
    }

    /// Appends `batch` and settles every `Receipts` in order, even if the append fails.
    pub(super) async fn append_settled_many(
        &self,
        batch: Vec<Entry>,
        receipts: Vec<Receipts>,
    ) -> Result<Vec<SeqEntry>, Error> {
        let appended = self.append(batch).await;
        let ok = appended.is_ok();
        for receipt in receipts {
            self.tools.runner.jobs.settle(receipt, ok).await;
        }
        appended
    }

    /// Executes one top-level tool call and settles its `JobRegistry` receipts before
    /// releasing its `IndependentGuard`.
    pub(super) async fn execute_and_settle_tool(
        self: &Arc<Self>,
        call_id: String,
        name: String,
        arguments: JsonMap,
        steer: SteerSignal,
        cancel: CancellationToken,
        build_entry: impl FnOnce(&TopLevelResult, &mut Receipts) -> Option<Entry>,
    ) -> Result<(TopLevelResult, Option<SeqEntry>), Error> {
        let call = ToolCall {
            id: call_id,
            name,
            arguments,
            arguments_error: None,
            thought_signature: None,
        };
        let mut top = axo_agent::execute_top_level_call(self.clone(), call, steer, cancel).await;
        let guard: Option<IndependentGuard> = top.guard.take();
        let mut receipts = guard
            .as_ref()
            .map(|guard| {
                self.tools
                    .runner
                    .jobs
                    .receipts(&MessageOrigin::Tool(guard.id()))
            })
            .unwrap_or_default();
        let entry = build_entry(&top, &mut receipts);
        let settled = if let Some(entry) = entry {
            let mut batch = Vec::with_capacity(2);
            // The start first: a receipt never names a job whose start is not on disk.
            batch.extend(receipts.start.take());
            batch.push(entry);
            let appended = self.append_settled(batch, receipts).await;
            drop(guard);
            appended?.pop()
        } else {
            self.tools.runner.jobs.settle(receipts, true).await;
            drop(guard);
            None
        };
        Ok((top, settled))
    }

    pub(super) async fn execute_tool(
        self: &Arc<Self>,
        call_id: Option<String>,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<DriverToolOutcome, Error> {
        let call_id = call_id.unwrap_or_else(|| format!("call_{}", Uuid::now_v7()));
        if let Some(run) = self.active_driver_run() {
            return run.execute_tool(call_id, name, arguments, cancel).await;
        }
        let (outcome, _) = self
            .execute_standalone_tool(call_id, name, arguments, cancel)
            .await?;
        Ok(outcome)
    }

    async fn execute_standalone_tool(
        self: &Arc<Self>,
        call_id: String,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<(DriverToolOutcome, SeqEntry), Error> {
        let (top, entry) = self
            .execute_and_settle_tool(
                call_id,
                name,
                arguments,
                SteerSignal::never(),
                cancel,
                |top, receipts| {
                    Some(Entry::HostToolCall {
                        base: journal::base(),
                        call_id: top.call_id.clone(),
                        name: top.name.clone(),
                        arguments: top.arguments.clone(),
                        content: top.output.content.clone(),
                        details: top.output.details.clone(),
                        is_error: top.output.is_error,
                        admitted_jobs: std::mem::take(&mut receipts.admitted_jobs),
                        delivered_jobs: std::mem::take(&mut receipts.delivered_jobs),
                    })
                },
            )
            .await?;
        let entry = entry.expect("host_tool_call appended");
        Ok((
            DriverToolOutcome {
                call_id: top.call_id,
                name: top.name,
                arguments: top.arguments,
                output: top.output,
                duration_ms: top.duration_ms,
            },
            entry,
        ))
    }

    pub(super) async fn call_tool_with_id(
        self: &Arc<Self>,
        call_id: Option<String>,
        name: &str,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<ToolCallOutcome, Error> {
        let call_id = call_id.unwrap_or_else(|| format!("call_{}", Uuid::now_v7()));
        let (outcome, entry) = self
            .execute_standalone_tool(call_id, name.to_owned(), arguments, cancel)
            .await?;
        Ok(ToolCallOutcome {
            call_id: outcome.call_id,
            name: outcome.name,
            content: outcome.output.content,
            details: outcome.output.details,
            structured_content: outcome.output.structured_content,
            is_error: outcome.output.is_error,
            end_run: outcome.output.end_run,
            duration_ms: outcome.duration_ms,
            entry,
        })
    }

    pub(super) fn live(&self) -> MutexGuard<'_, LiveRun> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Forgets nested calls under `root` still pending once their calling tool is done:
    /// a crashed nested runner or a suppressed emit never sends their end.
    pub(super) fn forget_nested(&self, root: &str) {
        let tools = {
            let mut live = self.live();
            let before = live.nested.len();
            live.nested.retain(|pending| pending.parent_call_id != root);
            (live.nested.len() != before).then(|| tool_activities(&live))
        };
        if let Some(tools) = tools {
            self.publish_child_tools(tools);
        }
    }

    /// Keep live state and its event on the same side of an attach snapshot.
    pub(super) fn relay_live<T>(
        &self,
        event: &AgentEvent,
        update: impl FnOnce(&mut LiveRun) -> T,
    ) -> T {
        let mut live = self.live();
        let out = update(&mut live);
        let _ = self
            .events
            .send(Arc::new(SessionEvent::Agent(event.clone())));
        out
    }

    /// Show a child's executing tools on its parent's job row, so hosts see them without
    /// subscribing to the child.
    pub(super) fn publish_child_tools(&self, tools: Vec<ToolActivity>) {
        if let Some(child) = &self.child
            && let Some(parent) = self.parent_registry()
        {
            parent.child_tools(&self.session_id, tools, child.budget.limit);
        }
    }

    /// Commits pending passive quiet messages right before a real LLM request, preserving
    /// each submission's `submission_id` without ever triggering a turn on its own.
    async fn commit_quiet(&self) -> Result<bool, Error> {
        if self.shutting_down() {
            return Ok(false);
        }
        let messages = self.reserve_quiet();
        if messages.is_empty() {
            return Ok(false);
        }
        self.commit_queued_messages(messages, |mut restored| {
            let mut quiet = self.quiet.lock().unwrap_or_else(PoisonError::into_inner);
            restored.append(&mut *quiet);
            *quiet = restored;
        })
        .await?;
        Ok(true)
    }

    pub(super) fn self_sender(
        &self,
        log: Option<&super::coordination_log::CoordinationLog>,
    ) -> crate::coordination::Sender {
        let participant = log.and_then(|log| log.participant(&self.session_id));
        let label = participant
            .as_ref()
            .map(|p| p.label.clone())
            .unwrap_or_else(|| {
                if self.child.is_none() {
                    "main".to_owned()
                } else {
                    self.session_id.clone()
                }
            });
        crate::coordination::Sender::Agent {
            session_id: self.session_id.clone(),
            job_id: participant.and_then(|p| p.job_id),
            label,
        }
    }

    pub(super) fn child_label(
        &self,
        log: Option<&super::coordination_log::CoordinationLog>,
        fallback: &str,
    ) -> String {
        if let Some(p) = log.and_then(|log| log.participant(&self.session_id)) {
            return p.label;
        }
        if let Some(child) = &self.child {
            if let Some(team) = &child.link.team {
                return team.member.clone();
            }
            if let Some(name) = &child.link.name {
                return name.clone();
            }
        }
        fallback.to_owned()
    }

    pub(super) fn record_child_result(
        &self,
        log: &super::coordination_log::CoordinationLog,
        from: crate::coordination::Sender,
        ref_id: String,
        text: String,
        recipient: Option<crate::coordination::RecipientDelivery>,
    ) {
        if log.has_message_with_ref(crate::coordination::MessageKind::Result, &ref_id) {
            return;
        }
        log.append_message(super::coordination_log::NewCoordinationMessage {
            scope: crate::coordination::RoomScope::Board,
            from,
            kind: crate::coordination::MessageKind::Result,
            wake: Vec::new(),
            text,
            ref_id: Some(ref_id),
            recipients: recipient.into_iter().collect(),
        });
    }

    async fn settle_child_run(&self, run_id: &str) {
        let Some(child) = &self.child else {
            return;
        };
        let (origin, message) = {
            let view = self.journal.view();
            let origin = run_origin(&view.entries, run_id, &child.link.parent_session_id);
            let message = crate::jobs::child::run_message(
                &view.entries,
                run_id,
                child.link.spec.output.as_ref(),
            );
            (origin, message)
        };
        let (idle_error, idle_stopped) = match &message {
            Some(msg) => (msg.is_error, msg.stopped),
            None => (false, false),
        };
        let mut parent_updated = false;
        if let Some(message) = message {
            let result_text = message.text.clone();
            match origin {
                RunOrigin::Parent => {
                    if let Some(parent) = self
                        .inherited
                        .sessions
                        .registry(&child.link.parent_session_id)
                    {
                        match parent.child_message(&self.session_id, message, true).await {
                            Ok(Some(msg_ref)) => {
                                parent_updated = true;
                                if let Some(log) = self.coordination_log() {
                                    let ref_id = msg_ref.to_string();
                                    let job_id = msg_ref.job.to_string();
                                    let label = self.child_label(Some(&log), &job_id);
                                    let parent_label =
                                        log.label_of(&child.link.parent_session_id, "parent");
                                    self.record_child_result(
                                        &log,
                                        crate::coordination::Sender::Agent {
                                            session_id: self.session_id.clone(),
                                            job_id: Some(job_id),
                                            label,
                                        },
                                        ref_id.clone(),
                                        result_text,
                                        Some(crate::coordination::RecipientDelivery {
                                            session_id: child.link.parent_session_id.clone(),
                                            label: parent_label,
                                            submission_id: None,
                                            message_ref: Some(ref_id),
                                            status: crate::coordination::RecipientStatus::Queued,
                                        }),
                                    );
                                }
                            }
                            Ok(None) => {}
                            Err(error) => {
                                warn!(%error, "child result delivery failed");
                            }
                        }
                    }
                }
                RunOrigin::UserBoard => {
                    // User-initiated Board follow-up: surface the reply on the Board
                    // (`agent -> you`) without waking `main`.
                    if let Some(log) = self.coordination_log() {
                        let job_id = log.participant(&self.session_id).and_then(|p| p.job_id);
                        let label = self.child_label(Some(&log), &self.session_id);
                        self.record_child_result(
                            &log,
                            crate::coordination::Sender::Agent {
                                session_id: self.session_id.clone(),
                                job_id,
                                label,
                            },
                            format!("user-run:{run_id}"),
                            result_text,
                            None,
                        );
                    }
                }
                RunOrigin::Peer | RunOrigin::UserDirect => {
                    // Peer-woken runs stay inside the team; direct side-chat runs stay
                    // in the agent's chat tab. Neither wakes `main`.
                }
            }
        }
        if !parent_updated
            && let Some(parent) = self
                .inherited
                .sessions
                .registry(&child.link.parent_session_id)
        {
            parent.child_idle(&self.session_id, idle_error, idle_stopped);
        }
    }

    /// Hides the failed response at entry `at` and its tool results from the context.
    async fn omit_response(&self, at: usize, response: &AssistantMessage) -> Result<(), Error> {
        let edits: Vec<Entry> = {
            let view = self.journal.view();
            let path = view.projection.path();
            let mut targets = Vec::new();
            for index in path.iter().copied().filter(|&index| index >= at) {
                if index > at
                    && matches!(
                        &*view.entries[index].entry,
                        Entry::Message {
                            message: AgentMessage::Llm(Message::Assistant(_)),
                            ..
                        }
                    )
                {
                    break;
                }
                let entry = &*view.entries[index].entry;
                if (index == at
                    || matches!(entry,
                        Entry::Message { message: AgentMessage::Llm(Message::ToolResult(result)), .. }
                            if response.tool_calls().any(|call| call.id == result.tool_call_id)))
                    && let Some(id) = entry.id()
                    && !view.projection.is_omitted(id)
                {
                    targets.push(EntryId(id.to_owned()));
                }
            }
            targets
                .into_iter()
                .map(|target_id| Entry::ContextEdit {
                    base: journal::base(),
                    target_id,
                    replacement: None,
                })
                .collect()
        };
        // Only this run's own loop changes its transcript meanwhile, so the targets hold.
        self.append(edits).await?;
        Ok(())
    }

    fn projected_messages(&self) -> Vec<AgentMessage> {
        self.journal.view().projection.messages.clone()
    }

    /// Closes the run with `run_end` (none after a shutdown) and releases the session
    /// for the next run, or starts delivering pending job results. Reservations and
    /// admissions the run never committed are released first. A failed run, or a failed
    /// `run_end`, pauses automatic delivery until the user acts; a Stop already latched
    /// when pressed, so input sent since then still starts the next run.
    async fn settle_run(&self, result: Result<RunOutcome, Error>) -> Result<RunOutcome, Error> {
        self.tools
            .runner
            .jobs
            .release_uncommitted(|id| self.runtime.is_independent_active(id));
        if !matches!(
            result,
            Ok(RunOutcome::Done | RunOutcome::Aborted(CancelReason::User))
        ) {
            self.set_auto_paused(true);
        }
        let run_id = {
            let mut live = self.live();
            live.streaming = None;
            live.tool_calls.clear();
            live.run_id.take()
        };
        let mut closed = Ok(());
        if let Some(run_id) = run_id {
            let end = match &result {
                Ok(RunOutcome::Done) => Some((store::RunOutcome::Done, None)),
                Ok(RunOutcome::Aborted(CancelReason::User)) => {
                    Some((store::RunOutcome::Aborted, None))
                }
                Ok(RunOutcome::Aborted(CancelReason::Shutdown)) => None,
                Ok(RunOutcome::Failed(error)) => {
                    Some((store::RunOutcome::Failed, Some(error.clone())))
                }
                Err(error) => Some((store::RunOutcome::Failed, Some(error.to_string()))),
            };
            if let Some((outcome, reason)) = end {
                // Held across the snapshot and the write: input queued meanwhile lands either
                // in queued or after this run_end.
                let order = self.queue_order.lock().await;
                closed = self
                    .append(vec![Entry::RunEnd {
                        base: journal::base(),
                        run_id: run_id.clone(),
                        outcome,
                        reason,
                        usage: Some(store::run_usage(&self.journal.view().entries, &run_id)),
                        queued: self.queued_submissions(),
                    }])
                    .await
                    .map(drop);
                drop(order);
                if closed.is_ok() {
                    self.settle_child_run(&run_id).await;
                }
            }
        }
        if closed.is_err() {
            if let Some(child) = &self.child
                && let Some(parent) = self
                    .inherited
                    .sessions
                    .registry(&child.link.parent_session_id)
            {
                parent.child_idle(&self.session_id, true, false);
            }
            self.set_auto_paused(true);
        }
        // A change made during the run's last request becomes effective now.
        if let Err(error) = self.latch().await {
            warn!(%error, "setup latch after the run failed");
        }
        self.release_or_deliver();
        closed?;
        result
    }

    fn yield_nudge(&self) -> bool {
        self.child
            .as_ref()
            .and_then(|child| child.output.as_ref())
            .is_some_and(|output| output.nudge())
    }
}

/// Executing top-level and nested tool activities in start order.
fn tool_activities(live: &LiveRun) -> Vec<ToolActivity> {
    live.tool_calls
        .iter()
        .chain(live.nested.iter().map(|pending| &pending.call))
        .map(|call| tool_activity(&call.name, &call.arguments))
        .collect()
}

#[async_trait]
impl ToolHost for SessionHooks {
    fn tools_snapshot(&self) -> (Vec<Arc<dyn Tool>>, Vec<Arc<dyn Tool>>) {
        (
            self.declared_tools(),
            self.catalog().into_iter().map(|entry| entry.tool).collect(),
        )
    }

    fn context_snapshot(&self) -> AgentContext {
        let (tools, deferred) = self.tools_snapshot();
        AgentContext {
            messages: self.projected_messages(),
            tools,
            deferred,
        }
    }

    fn runtime(&self) -> &Arc<ToolRuntime> {
        &self.runtime
    }

    fn shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::Acquire) || self.runtime.is_stopped()
    }

    async fn emit_event(&self, event: &AgentEvent) -> Result<bool, axo_agent::Error> {
        if !matches!(event, AgentEvent::AgentEnd { .. }) && self.shutting_down() {
            return Ok(false);
        }
        Persist::persist(self, event)
            .await
            .map_err(axo_agent::Error::Persist)?;
        Ok(true)
    }
}

#[async_trait]
impl LoopHooks for SessionHooks {
    /// pi `convertToLlm` (`messages.ts:150-196`): a custom message reaches the model as a
    /// user message with its content.
    fn convert_to_llm(&self, messages: Vec<AgentMessage>) -> Vec<Message> {
        crate::context::lower_messages(messages)
    }

    fn should_skip_tools(&self, response: &AssistantMessage, model: &Model) -> bool {
        recovery::is_pressure(response, model)
            && (response.stop_reason != StopReason::Stop || response.tool_calls().next().is_some())
    }

    fn request_cache(&self, model: &Model) -> RequestCache {
        self.cache_policy(model)
    }

    async fn prepare_request(
        &self,
        _context: &AgentContext,
        cancel: &CancellationToken,
    ) -> Result<Option<Vec<AgentMessage>>, HookError> {
        if let Some(child) = &self.child {
            child.budget.request();
        }
        let compacted = self
            .automatic(CompactionReason::Threshold, cancel)
            .await
            .map_err(|error| HookError(error.to_string()))?;
        let announced = self
            .announce()
            .await
            .map_err(|error| HookError(error.to_string()))?;
        let quiet = self
            .commit_quiet()
            .await
            .map_err(|error| HookError(error.to_string()))?;
        if compacted || announced || quiet {
            Ok(Some(self.projected_messages()))
        } else {
            Ok(None)
        }
    }

    async fn finish_turn(
        &self,
        turn: TurnContext<'_>,
        cancel: &CancellationToken,
    ) -> Result<TurnFinish, HookError> {
        let result: Result<TurnFinish, Error> = async {
            let response = turn.message;
            self.check_live(cancel)?;
            let model = self.effective_registry_model().ok_or_else(|| {
                Error::InvalidHistory("Native turn without registry model".into())
            })?;
            if !recovery::served_by(response, &model) {
                let state = {
                    let view = self.journal.view();
                    recovery::failure_state(&view.entries, &view.projection, response, turn.model)?
                };
                let unusable = state.hidden || recovery::foreign_unusable(response, &model);
                if unusable {
                    self.omit_response(state.at, response).await?;
                    return Ok(TurnFinish {
                        continue_turn: true,
                        messages: Some(self.projected_messages()),
                    });
                }
                return Ok(TurnFinish::default());
            }
            let pressure = recovery::is_pressure(response, turn.model);
            let silent_success = pressure
                && response.stop_reason == StopReason::Stop
                && response.tool_calls().next().is_none();
            if silent_success {
                let changed = self.automatic(CompactionReason::Overflow, cancel).await?;
                let messages = changed.then(|| self.projected_messages());
                return Ok(TurnFinish {
                    continue_turn: self.yield_nudge(),
                    messages,
                });
            }
            let faulty =
                pressure || matches!(response.stop_reason, StopReason::Error | StopReason::Length);
            if faulty {
                // `Some((delay, shrink))` retries after omitting the response.
                let (at, retries, retry) = {
                    let view = self.journal.view();
                    let state = recovery::failure_state(
                        &view.entries,
                        &view.projection,
                        response,
                        turn.model,
                    )?;
                    let retry = if pressure {
                        if !self.maintenance.settings.enabled || state.overflow_used {
                            return Ok(TurnFinish::default());
                        }
                        let completed = Limits::resolve(&model, &self.maintenance.settings)
                            .is_ok_and(|limits| {
                                recovery::checkpoint_completed(
                                    &view.entries,
                                    &view.projection,
                                    &state,
                                    &limits,
                                )
                            });
                        Some((None, !(state.hidden && completed)))
                    } else {
                        recovery::retry_delay(
                            &self.inherited.config.settings.retry,
                            response,
                            state.retries,
                        )
                        .map(|delay| (Some(delay), false))
                    };
                    (state.at, state.retries, retry)
                };
                let Some((delay, shrink)) = retry else {
                    return Ok(TurnFinish::default());
                };
                self.omit_response(at, response).await?;
                if let Some(delay) = delay {
                    let _ = self.events.send(Arc::new(SessionEvent::Retry {
                        attempt: retries + 1,
                        delay_ms: delay.as_millis() as u64,
                        max_retries: self.inherited.config.settings.retry.max_retries,
                        error: response.error_message.clone(),
                        failure: response.failure.clone(),
                    }));
                    tokio::select! {
                        _ = cancel.cancelled() => return Err(Error::MaintenanceAborted),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
                if shrink {
                    self.automatic(CompactionReason::Overflow, cancel).await?;
                }
                return Ok(TurnFinish {
                    continue_turn: true,
                    messages: Some(self.projected_messages()),
                });
            }
            if response.tool_calls().next().is_none() {
                let changed = self.automatic(CompactionReason::Threshold, cancel).await?;
                let messages = changed.then(|| self.projected_messages());
                return Ok(TurnFinish {
                    continue_turn: self.yield_nudge(),
                    messages,
                });
            }
            Ok(TurnFinish::default())
        }
        .await;
        let result = result.map_err(|error| HookError(error.to_string()))?;
        if let Some(output) = self.child.as_ref().and_then(|child| child.output.as_ref()) {
            let failures = turn
                .tool_results
                .iter()
                .filter(|result| result.tool_name == YIELD && result.is_error)
                .count() as u32;
            if failures > 0 && output.record_failures(failures) >= MAX_YIELD_FAILURES {
                return Err(HookError(format!(
                    "yield was rejected {MAX_YIELD_FAILURES} times"
                )));
            }
        }
        Ok(result)
    }

    /// Applies delivered keywords, latches the selected setup, and returns pending system
    /// diffs (on a run's first request, after refreshing the prompt to today's date).
    async fn prepare_turn(
        &self,
        last: Option<TurnContext<'_>>,
        input: &[QueuedMessage],
        _cancel: &CancellationToken,
    ) -> Result<Vec<AgentMessage>, HookError> {
        let hook_error = |error: Error| HookError(error.to_string());
        self.apply_keywords(input).await;
        self.latch().await.map_err(hook_error)?;
        if last.is_none() {
            self.refresh_prompt(self.prompt.note());
        }
        let mut messages = self.take_system();
        if let Some(turn) = &last
            && let Some(child) = &self.child
            && child.budget.requests() == child.budget.limit
            && turn.message.tool_calls().next().is_some()
        {
            let text =
                crate::jobs::child::turn_budget_wrap_up(child.budget.limit, child.output.is_some());
            messages.push(AgentMessage::Custom(axo_agent::CustomMessage {
                custom_type: crate::jobs::child::TURN_BUDGET.into(),
                content: vec![UserBlock::Text { text }],
                display: true,
                details: None,
                timestamp: axo_ai::now_ms(),
            }));
        }
        if last.is_some()
            && self
                .child
                .as_ref()
                .and_then(|child| child.output.as_ref())
                .is_some_and(|output| output.take_nudge())
        {
            messages.push(AgentMessage::Custom(axo_agent::CustomMessage {
                custom_type: YIELD_NUDGE.into(),
                content: vec![UserBlock::Text {
                    text: "You ended your turn without calling yield. Call yield now with your final result; your run ends when it is accepted.".into(),
                }],
                display: true,
                details: None,
                timestamp: axo_ai::now_ms(),
            }));
        }
        Ok(messages)
    }

    /// Finished job results and teammate mail reach each steering drain point without
    /// setting the steer signal; mail also wakes `wait`. Quiet host messages are passive:
    /// they piggyback in `prepare_request` only when a turn is already going to run.
    async fn steering(&self) -> Vec<QueuedMessage> {
        self.reserve_active_delivery()
    }
}

/// Keep maps up to 8 KiB intact; for larger maps, trim strings at 1 KiB and add their original byte counts.
/// If the trimmed map still exceeds 16 KiB, keep the top-level keys with JSON byte counts in place of
/// their values. If that also exceeds 16 KiB, store one marker with the total trimmed JSON byte count.
fn bounded_arguments(mut arguments: JsonMap) -> JsonMap {
    fn json_bytes(value: &impl serde::Serialize) -> usize {
        serde_json::to_vec(value)
            .expect("JSON arguments serialize")
            .len()
    }

    const MAX_BYTES: usize = 16 * 1024;

    fn trim(value: &mut Value) {
        match value {
            Value::String(text) if text.len() > 1024 => {
                let bytes = text.len();
                text.truncate(floor_char_boundary(text, 1024));
                text.push_str(&format!("… [{bytes} bytes]"));
            }
            Value::Array(items) => items.iter_mut().for_each(trim),
            Value::Object(fields) => fields.values_mut().for_each(trim),
            _ => {}
        }
    }

    if json_bytes(&arguments) <= 8 * 1024 {
        return arguments;
    }
    arguments.values_mut().for_each(trim);
    let bytes = json_bytes(&arguments);
    if bytes > MAX_BYTES {
        for value in arguments.values_mut() {
            *value = Value::String(format!("… [{} bytes]", json_bytes(value)));
        }
        if json_bytes(&arguments) > MAX_BYTES {
            return JsonMap::from_iter([("…".into(), Value::String(format!("[{bytes} bytes]")))]);
        }
    }
    arguments
}

fn nested_result_text(content: &[UserBlock]) -> String {
    let mut result = String::new();
    for (i, text) in content.iter().filter_map(UserBlock::as_text).enumerate() {
        if result.len() == 2048 {
            break;
        }
        if i != 0 {
            result.push('\n');
        }
        let end = floor_char_boundary(text, 2048 - result.len());
        result.push_str(&text[..end]);
        if end != text.len() {
            break;
        }
    }
    result
}

#[async_trait]
impl Persist for SessionHooks {
    /// Saves the run's start and every finished message before the loop goes on, then
    /// relays the event onto the session channel. Only the writes await, and they await
    /// only the journal task; live state changes under a lock that is never held across
    /// an await.
    async fn persist(&self, event: &AgentEvent) -> Result<(), PersistError> {
        if matches!(event, AgentEvent::AgentStart) {
            self.begin_child_run();
        }
        match event {
            // A resumed run keeps the id of the run it continues.
            AgentEvent::AgentStart if self.live().run_id.is_none() => {
                let run_id = Uuid::now_v7().to_string();
                self.append(vec![Entry::RunStart {
                    base: journal::base(),
                    run_id: run_id.clone(),
                }])
                .await
                .map_err(|err| PersistError(err.to_string()))?;
                let mut live = self.live();
                live.run_id = Some(run_id);
                live.usage = Usage::default();
            }
            AgentEvent::MessageUpdate { event: update } => {
                self.relay_live(event, |live| {
                    live.streaming
                        .get_or_insert_with(Accumulator::new)
                        .apply(update);
                });
                return Ok(());
            }
            AgentEvent::MessageEnd { message, origin } => {
                // Cleared before the entry lands: an attach in between sees neither and
                // receives the entry.
                self.live().streaming = None;
                let jobs = &self.tools.runner.jobs;
                let mut receipts = jobs.receipts(origin);
                let mut batch = Vec::with_capacity(2);
                // The start first: a receipt never names a job whose start is not on disk.
                batch.extend(receipts.start.take());
                let is_assistant = matches!(message, AgentMessage::Llm(Message::Assistant(_)));
                let prompt_estimate = is_assistant.then(|| {
                    compaction::estimate_messages(&self.journal.view().projection.messages)
                });
                batch.push(Entry::Message {
                    base: journal::base(),
                    message: message.clone(),
                    submission_id: receipts.submission_id.take(),
                    admitted_jobs: std::mem::take(&mut receipts.admitted_jobs),
                    delivered_jobs: std::mem::take(&mut receipts.delivered_jobs),
                    setup: is_assistant.then(|| self.reply_setup()),
                    prompt_estimate,
                    driver_checkpoint: None,
                });
                self.append_settled(batch, receipts)
                    .await
                    .map_err(|err| PersistError(err.to_string()))?;
                let (open, usage) = {
                    let mut live = self.live();
                    if let AgentMessage::Llm(Message::Assistant(response)) = message {
                        live.usage += &response.usage;
                    }
                    (live.run_id.is_some(), live.usage.clone())
                };
                if matches!(message, AgentMessage::Llm(Message::Assistant(_))) && open {
                    self.publish_child_progress(usage);
                }
            }
            AgentEvent::ToolExecutionStart {
                call_id,
                name,
                args,
                parent_call_id,
            } => {
                let call = ToolCall {
                    id: call_id.clone(),
                    name: name.clone(),
                    arguments: args.clone(),
                    arguments_error: None,
                    thought_signature: None,
                };
                if let Some(root) = parent_call_id {
                    let tools = self.relay_live(event, |live| {
                        live.nested.push(PendingNestedCall {
                            parent_call_id: root.clone(),
                            call,
                        });
                        tool_activities(live)
                    });
                    self.publish_child_tools(tools);
                } else {
                    let tools = self.relay_live(event, |live| {
                        live.tool_calls.push(call);
                        tool_activities(live)
                    });
                    self.publish_child_tools(tools);
                }
                return Ok(());
            }
            AgentEvent::ToolExecutionEnd {
                call_id,
                name,
                result,
                parent_call_id: Some(root),
                invocation,
                duration_ms,
            } => {
                // As with message streaming, an attach in the append window receives the entry.
                let (pending, tools) = {
                    let mut live = self.live();
                    let pending = live
                        .nested
                        .extract_if(.., |pending| {
                            &pending.parent_call_id == root && &pending.call.id == call_id
                        })
                        .next();
                    (pending, tool_activities(&live))
                };
                self.publish_child_tools(tools);
                let arguments = pending.map_or_else(JsonMap::new, |pending| {
                    bounded_arguments(pending.call.arguments)
                });
                let jobs = &self.tools.runner.jobs;
                let mut receipts = invocation.map_or_else(Default::default, |invocation| {
                    jobs.receipts(&MessageOrigin::Tool(invocation))
                });
                let mut batch = Vec::with_capacity(2);
                batch.extend(receipts.start.take());
                batch.push(Entry::NestedToolCall {
                    base: journal::base(),
                    root_call_id: root.clone(),
                    call_id: call_id.clone(),
                    name: name.clone(),
                    arguments,
                    result: nested_result_text(&result.content),
                    is_error: result.is_error,
                    duration_ms: *duration_ms,
                    details: result.details.clone(),
                    admitted_jobs: std::mem::take(&mut receipts.admitted_jobs),
                    delivered_jobs: std::mem::take(&mut receipts.delivered_jobs),
                });
                let appended = self.append_settled(batch, receipts).await;
                // Subscribers see the end even if its record failed, so no call stays pending.
                let _ = self
                    .events
                    .send(Arc::new(SessionEvent::Agent(event.clone())));
                return appended
                    .map(|_| ())
                    .map_err(|err| PersistError(err.to_string()));
            }
            AgentEvent::ToolExecutionEnd {
                call_id,
                parent_call_id: None,
                ..
            } => {
                let tools = self.relay_live(event, |live| {
                    live.tool_calls.retain(|call| &call.id != call_id);
                    tool_activities(live)
                });
                self.publish_child_tools(tools);
                return Ok(());
            }
            AgentEvent::AgentEnd { .. } => {
                self.relay_live(event, |live| {
                    live.streaming = None;
                    live.tool_calls.clear();
                });
                self.publish_child_tools(Vec::new());
                return Ok(());
            }
            _ => {}
        }
        if matches!(event, AgentEvent::AgentStart)
            && self.stop_requested.swap(false, Ordering::AcqRel)
            && let Some(agent) = self.native_agent()
        {
            agent.cancel(CancelReason::User);
        }
        let _ = self
            .events
            .send(Arc::new(SessionEvent::Agent(event.clone())));
        Ok(())
    }
}
