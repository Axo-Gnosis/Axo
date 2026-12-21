//! The loop itself (pi `agent/src/agent-loop.ts`).

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Instant;

use axo_ai::transcript::{replay_tools, tool_state_changes};
use axo_ai::{
    Accumulator, AssistantEvent, AssistantMessage, Message, Model, ServiceTier,
    SimpleStreamOptions, StopReason, SystemMessage, ThinkingLevel, ToolCall, ToolResultMessage,
    ToolSpec, Transcript, now_ms,
};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::task::{Id, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::agent::{Agent, RunOutcome, SentRequest};
use crate::calls::Calls;
use crate::cancel::CancelReason;
use crate::error::Error;
use crate::event::{AgentEvent, MessageOrigin};
use crate::hooks::{AgentContext, BeforeToolCallContext, TurnContext};
use crate::message::{AgentMessage, QueuedMessage, last_non_system, unanswered_calls};
use crate::runtime::{
    Outcome, STOP_GRACE, ToolHost, after_tool_call, elapsed_ms, error_output, prepare_call, route,
};
use crate::tool::{
    ExecutionMode, Tool, ToolContext, ToolError, ToolInvocationId, ToolOutput, ToolUpdate,
    ToolUpdates, execute_call,
};

/// How a run starts.
#[allow(clippy::large_enum_variant)] // One owned startup value; boxing would add an allocation.
pub(crate) enum RunStart {
    /// `Agent::prompt`: append and emit these messages, then request a turn.
    Prompt(Vec<QueuedMessage>),
    /// `Agent::continue_run` on a non-empty transcript whose last message is a user or
    /// tool-result message, an assistant message with unanswered tool calls (those calls
    /// run first), or a settled reply with queued steering or follow-ups.
    Continue,
    RecoverResponse {
        response: AssistantMessage,
        model: Model,
        tool_results: Vec<ToolResultMessage>,
    },
}

/// Runs one agent run to completion. `cancel` is the run's token (already registered in
/// the agent's state with its reason slot); the caller clears the run state afterwards.
pub(crate) async fn run_loop(
    agent: &Agent,
    start: RunStart,
    cancel: CancellationToken,
) -> Result<RunOutcome, Error> {
    let context = agent.lock().context();
    let mut run = Run {
        agent,
        cancel,
        context,
        new_messages: Vec::new(),
    };
    run.run(start).await
}

struct Response {
    message: AssistantMessage,
    model: Model,
    results: Vec<ToolResultMessage>,
    recovered: bool,
}

struct Completed {
    results: Vec<ToolResultMessage>,
    continue_turn: bool,
    outcome: Option<RunOutcome>,
}

/// The spawned calls of one batch, their shared cancellation, and the channel their
/// updates arrive on.
// ponytail: a loop panic drops the batch unjoined; stragglers are bounded by the job registry's settle-time cleanup
struct Batch {
    tasks: JoinSet<(Result<ToolOutput, ToolError>, u64, bool)>,
    calls: HashMap<Id, Spawned>,
    /// A child of the run's token; also fired when persisting the batch fails.
    cancel: CancellationToken,
    hard_stop: CancellationToken,
    sender: mpsc::UnboundedSender<(Arc<str>, ToolUpdate)>,
    updates: mpsc::UnboundedReceiver<(Arc<str>, ToolUpdate)>,
}

impl Batch {
    fn new(run_cancel: &CancellationToken) -> Self {
        let (sender, updates) = mpsc::unbounded_channel();
        Self {
            tasks: JoinSet::new(),
            calls: HashMap::new(),
            cancel: run_cancel.child_token(),
            hard_stop: CancellationToken::new(),
            sender,
            updates,
        }
    }
}

/// One running call, keyed by its task id.
struct Spawned {
    index: usize,
    call: Arc<ToolCall>,
    invocation: ToolInvocationId,
    started: Instant,
}

/// The state of one run (pi `runLoop`'s locals).
struct Run<'a> {
    agent: &'a Agent,
    cancel: CancellationToken,
    /// The loop's working context; hooks may replace it. Its tools are refreshed from the
    /// agent before each turn's request, so `set_tools` applies from the next turn.
    context: AgentContext,
    /// Messages this run added, for `AgentEnd`.
    new_messages: Vec<AgentMessage>,
}

impl Run<'_> {
    async fn run(&mut self, start: RunStart) -> Result<RunOutcome, Error> {
        let agent = self.agent;
        self.emit(&AgentEvent::AgentStart).await?;

        let mut resume: Option<Response> = None;
        let mut pending = Vec::new();
        match start {
            RunStart::Prompt(messages) => {
                pending = messages;
                pending.extend(self.drain_queue(true).await);
            }
            RunStart::RecoverResponse {
                response,
                model,
                tool_results,
            } => {
                resume = Some(Response {
                    message: response,
                    model,
                    results: tool_results,
                    recovered: true,
                });
            }
            RunStart::Continue => {
                resume =
                    unanswered_calls(self.context.messages.iter()).map(|unanswered| Response {
                        message: unanswered.message.clone(),
                        model: self.model().0,
                        results: unanswered.results.into_iter().cloned().collect(),
                        recovered: false,
                    });
                if resume.is_none() {
                    pending = self.drain_queue(true).await;
                    let after_reply = matches!(
                        last_non_system(&self.context.messages),
                        Some(AgentMessage::Llm(Message::Assistant(_)))
                    );
                    if pending.is_empty() && after_reply {
                        pending = self.drain_queue(false).await;
                    }
                }
            }
        }
        // A resumed response's turn starts here; every requested turn starts after
        // `prepare_turn`.
        if resume.is_some() {
            self.emit(&AgentEvent::TurnStart).await?;
        }

        let mut last_turn: Option<Response> = None;
        loop {
            let Response {
                message,
                model,
                results,
                recovered,
            } = match resume.take() {
                Some(resumed) => resumed,
                None => {
                    if last_turn.is_some() && self.cancel.is_cancelled() {
                        return self.finish_aborted().await;
                    }
                    let last = last_turn.as_ref().map(
                        |Response {
                             message,
                             model,
                             results,
                             ..
                         }| TurnContext {
                            message,
                            model,
                            tool_results: results,
                            context: &self.context,
                        },
                    );
                    let prepared = agent.hooks.prepare_turn(last, &pending, &self.cancel).await;
                    // What `prepare_turn` installed is what this request uses.
                    let selection = {
                        let state = agent.lock();
                        self.context.tools = state.tools.clone();
                        self.context.deferred = state.deferred.clone();
                        (state.model.clone(), state.thinking, state.service_tier)
                    };
                    self.emit(&AgentEvent::TurnStart).await?;
                    // Input the hook has seen is always appended; cancellation is checked
                    // again after it is.
                    let (prepared, failed) = match prepared {
                        Ok(messages) => (messages, None),
                        Err(error) => (Vec::new(), Some(error)),
                    };
                    let mut prepared: Vec<_> = prepared
                        .into_iter()
                        .map(|message| (message, MessageOrigin::Run))
                        .collect();
                    prepared.extend(pending.drain(..).map(input));
                    for (message, origin) in declare_tool_changes(&self.context, prepared) {
                        self.add_message(message, origin).await?;
                    }
                    if let Some(error) = failed {
                        if self.cancel.is_cancelled() {
                            return self.finish_aborted().await;
                        }
                        return self.finish(RunOutcome::Failed(error.0)).await;
                    }
                    if self.cancel.is_cancelled() {
                        return self.finish_aborted().await;
                    }
                    let update = agent
                        .hooks
                        .prepare_request(&self.context, &self.cancel)
                        .await;
                    match update {
                        Ok(Some(messages)) => self.replace_messages(messages),
                        Ok(None) => {}
                        Err(_) if self.cancel.is_cancelled() => return self.finish_aborted().await,
                        Err(error) => return self.finish(RunOutcome::Failed(error.0)).await,
                    }
                    if self.cancel.is_cancelled() {
                        return self.finish_aborted().await;
                    }
                    let Some((message, model)) = self.stream_turn(selection).await? else {
                        return self.finish_aborted().await;
                    };
                    Response {
                        message,
                        model,
                        results: Vec::new(),
                        recovered: false,
                    }
                }
            };

            let Completed {
                results,
                continue_turn,
                outcome,
            } = self
                .complete_response(&message, &model, results, recovered)
                .await?;
            if let Some(outcome) = outcome {
                return self.finish(outcome).await;
            }
            pending = self.drain_queue(true).await;
            if !continue_turn && pending.is_empty() {
                pending = self.drain_queue(false).await;
                if pending.is_empty() {
                    return self.finish(RunOutcome::Done).await;
                }
            }
            last_turn = Some(Response {
                message,
                model,
                results,
                recovered,
            });
        }
    }

    /// Fresh and recovered responses share classification, result completion and
    /// maintenance ordering. Recovery never executes a missing call.
    async fn complete_response(
        &mut self,
        message: &AssistantMessage,
        model: &Model,
        existing: Vec<ToolResultMessage>,
        recovered: bool,
    ) -> Result<Completed, Error> {
        let calls: Vec<ToolCall> = message.tool_calls().cloned().collect();
        let mut results = Vec::with_capacity(calls.len());
        let skipped = self.agent.hooks.should_skip_tools(message, model);
        let failed = message.stop_reason == StopReason::Error;
        let aborted = message.stop_reason == StopReason::Aborted || self.cancel.is_cancelled();
        let missing: Vec<ToolCall> = calls
            .iter()
            .filter(|call| !existing.iter().any(|result| result.tool_call_id == call.id))
            .cloned()
            .collect();
        let mut terminate = false;
        let produced = if aborted {
            Vec::new()
        } else if skipped || failed {
            self.fail_calls(&missing, false).await?
        } else if message.stop_reason == StopReason::Length {
            self.fail_calls(&missing, true).await?
        } else if recovered {
            self.fail_calls(&missing, false).await?
        } else {
            let (produced, ended) = self.execute_tool_calls(message, &missing).await?;
            terminate = ended;
            produced
        };
        let mut available = existing;
        available.extend(produced);
        for call in &calls {
            if let Some(index) = available
                .iter()
                .position(|result| result.tool_call_id == call.id)
            {
                results.push(available.remove(index));
            }
        }
        if aborted || self.cancel.is_cancelled() {
            self.complete_aborted_results(&calls, &mut results).await?;
        }
        let finish = if self.cancel_reason() != Some(CancelReason::Shutdown) {
            Some(
                self.agent
                    .hooks
                    .finish_turn(
                        TurnContext {
                            message,
                            model,
                            tool_results: &results,
                            context: &self.context,
                        },
                        &self.cancel,
                    )
                    .await,
            )
        } else {
            None
        };
        // Cancellation wins over errors and continuation, even when the hook returned
        // just as cancellation arrived. Do not invoke the hook a second time.
        let cancelled = aborted || self.cancel.is_cancelled();
        let mut continue_turn = false;
        let mut outcome = None;
        if let Some(finish) = finish {
            match finish {
                Ok(finish) => {
                    if let Some(messages) = finish.messages {
                        self.replace_messages(messages);
                    }
                    continue_turn = finish.continue_turn;
                }
                Err(error) => outcome = Some(RunOutcome::Failed(error.0)),
            }
        }
        if cancelled {
            self.complete_aborted_results(&calls, &mut results).await?;
            outcome = Some(RunOutcome::Aborted(
                self.cancel_reason().unwrap_or(CancelReason::User),
            ));
        }
        self.emit(&AgentEvent::TurnEnd {
            message: AgentMessage::Llm(Message::Assistant(message.clone())),
            tool_results: results.clone(),
        })
        .await?;
        if outcome.is_none() && !continue_turn && (failed || skipped) {
            outcome = Some(RunOutcome::Failed(
                message
                    .error_message
                    .clone()
                    .unwrap_or_else(|| "Model response could not be used".into()),
            ));
        }
        continue_turn |= !calls.is_empty() && !terminate;
        Ok(Completed {
            results,
            continue_turn,
            outcome,
        })
    }

    async fn finish_aborted(&mut self) -> Result<RunOutcome, Error> {
        self.finish(RunOutcome::Aborted(
            self.cancel_reason().unwrap_or(CancelReason::User),
        ))
        .await
    }

    /// Streams one assistant response (pi `streamAssistantResponse`) and adds it to the
    /// transcript, unless the run is shutting down.
    async fn stream_turn(
        &mut self,
        (model, thinking, service_tier): (Model, ThinkingLevel, ServiceTier),
    ) -> Result<Option<(AssistantMessage, Model)>, Error> {
        let agent = self.agent;
        let messages = agent.hooks.convert_to_llm(self.context.messages.clone());
        if self.cancel.is_cancelled() {
            return Ok(None);
        }
        let transcript = Transcript::new(messages);
        let cache = agent.hooks.request_cache(&model);
        let options = SimpleStreamOptions {
            thinking,
            service_tier,
            session_id: agent.session_id.clone(),
            cache_retention: cache.retention,
            ..SimpleStreamOptions::default()
        };
        agent.last_request.send_replace(None);
        // One clone per request, only when warming may re-send it.
        let kept = cache
            .keep_warm
            .then(|| (transcript.clone(), options.clone()));
        let sent_at = Instant::now();
        let mut stream =
            agent
                .streamer
                .stream(&model, transcript, options, self.cancel.child_token());

        let mut accumulator = Accumulator::new();
        let mut started = false;
        let mut ended = false;
        while let Some(event) = stream.next().await {
            accumulator.apply(&event);
            if !started {
                let partial = match &event {
                    AssistantEvent::Start { partial } => Some(partial),
                    // A setup failure ends the stream without `Start`.
                    AssistantEvent::Done { message, .. }
                    | AssistantEvent::Error { message, .. } => Some(message),
                    _ => None,
                };
                if let Some(partial) = partial {
                    started = true;
                    let message = AgentMessage::Llm(Message::Assistant(partial.clone()));
                    self.emit(&AgentEvent::MessageStart { message }).await?;
                }
            }
            let terminal = event.is_terminal();
            self.emit(&AgentEvent::MessageUpdate { event }).await?;
            if terminal {
                ended = true;
                break;
            }
        }
        drop(stream);

        let mut message = match accumulator.into_message() {
            Some(message) if ended => message,
            partial => {
                let mut message = partial.unwrap_or_else(|| AssistantMessage::empty(&model));
                if self.cancel.is_cancelled() {
                    message.stop_reason = StopReason::Aborted;
                    message.error_message = Some("Request was aborted".into());
                } else {
                    message.stop_reason = StopReason::Error;
                    message.error_message =
                        Some("Provider stream ended without a final event".into());
                }
                message
            }
        };
        message.thinking_level = Some(thinking);
        if !started {
            let start = AgentMessage::Llm(Message::Assistant(message.clone()));
            self.emit(&AgentEvent::MessageStart { message: start })
                .await?;
        }
        self.end_message(
            AgentMessage::Llm(Message::Assistant(message.clone())),
            MessageOrigin::Run,
        )
        .await?;
        if let Some((transcript, options)) = kept
            && !matches!(message.stop_reason, StopReason::Error | StopReason::Aborted)
        {
            let usage = &message.usage;
            agent.last_request.send_replace(Some(Arc::new(SentRequest {
                model: model.clone(),
                transcript,
                options,
                started: sent_at,
                // A provider stream reports usage unchecked.
                prompt_tokens: usage
                    .input
                    .saturating_add(usage.cache_read)
                    .saturating_add(usage.cache_write),
            })));
        }
        Ok(Some((message, model)))
    }

    /// Runs the calls of one assistant message (pi `executeToolCalls`). Returns their
    /// result messages in call order and whether the batch asked to terminate.
    async fn execute_tool_calls(
        &mut self,
        message: &AssistantMessage,
        calls: &[ToolCall],
    ) -> Result<(Vec<ToolResultMessage>, bool), Error> {
        if calls.is_empty() {
            return Ok((Vec::new(), false));
        }
        let message = Arc::new(message.clone());
        let routed: Vec<_> = calls
            .iter()
            .map(|call| route(&self.context.tools, &self.context.deferred, call))
            .collect();
        // A sequential call is a barrier: earlier calls finish before it starts and later
        // calls start after it ends. Parallel calls between barriers run together.
        let mut groups = Vec::new();
        let mut start = 0;
        for (index, routed) in routed.iter().enumerate() {
            if routed
                .as_ref()
                .is_ok_and(|routed| routed.tool.execution_mode() == ExecutionMode::Sequential)
            {
                if start < index {
                    groups.push(start..index);
                }
                groups.push(index..index + 1);
                start = index + 1;
            }
        }
        if start < calls.len() {
            groups.push(start..calls.len());
        }
        // The batch terminates when every result asks for it, or one result ends the run.
        let mut terminates: Vec<bool> = Vec::with_capacity(calls.len());
        // Set to the first call left unrun once a result ends the run.
        let mut ended = None;
        let mut results = Vec::with_capacity(calls.len());

        for group in groups {
            let end = group.end;
            let (calls, routed) = (&calls[group.clone()], &routed[group]);
            let mut slots: Vec<Option<Outcome>> = calls.iter().map(|_| None).collect();
            let mut ready = Vec::with_capacity(calls.len());
            // Preparation, including `before_tool_call`, runs in source order and clears
            // the whole group before any of its calls starts.
            for (index, (call, routed)) in calls.iter().zip(routed).enumerate() {
                let effective = routed.as_ref().map_or(call, |routed| routed.call.as_ref());
                crate::runtime::emit_start(self.agent, effective, None).await?;
                let immediate = match routed {
                    Ok(routed) => {
                        prepare_call(
                            &self.agent.runtime.tool_hooks(),
                            call,
                            routed,
                            BeforeToolCallContext {
                                assistant_message: Some(&message),
                                tool_call: routed.call.as_ref(),
                                context: &self.context,
                                parent: None,
                            },
                            &self.cancel,
                            false,
                        )
                        .await
                    }
                    Err(text) => Some(error_output(text.clone())),
                };
                match (immediate, routed) {
                    (Some(output), _) => {
                        let outcome = Outcome::synthetic(effective, output);
                        self.emit_end(&outcome).await?;
                        slots[index] = Some(outcome);
                    }
                    (None, Ok(routed)) => {
                        ready.push((index, routed.tool.clone(), routed.call.as_ref().clone()))
                    }
                    (None, Err(_)) => unreachable!("unrouted call always yields immediate error"),
                }
                if self.cancel.is_cancelled() {
                    break;
                }
            }
            if self.cancel.is_cancelled() {
                for (index, _, call) in ready {
                    let outcome = Outcome::synthetic(&call, error_output("Operation aborted"));
                    self.emit_end(&outcome).await?;
                    slots[index] = Some(outcome);
                }
            } else {
                let mut batch = Batch::new(&self.cancel);
                for (index, tool, call) in ready {
                    self.spawn_call(&mut batch, index, tool, call, message.clone());
                }
                for (index, outcome) in self.drive(&message, batch).await? {
                    slots[index] = Some(outcome);
                }
            }
            // Result messages follow the order the model issued the calls.
            for outcome in slots.into_iter().flatten() {
                terminates.push(outcome.output.terminate);
                if outcome.output.end_run {
                    ended = Some(end);
                }
                results.push(self.add_tool_result(&outcome).await?);
            }
            if self.cancel.is_cancelled() || ended.is_some() {
                break;
            }
        }
        // Calls in groups after one that ended the run have not started; they still get a
        // result, in order. Calls running beside it in its own group have finished.
        if let Some(from) = ended
            && !self.cancel.is_cancelled()
        {
            for (call, routed) in calls[from..].iter().zip(&routed[from..]) {
                let effective = routed.as_ref().map_or(call, |routed| routed.call.as_ref());
                results.push(
                    self.skip_call(
                        effective,
                        "Not run: an earlier call in this step ended the run.".into(),
                    )
                    .await?,
                );
            }
        }

        let terminate = ended.is_some()
            || (!terminates.is_empty() && terminates.iter().all(|&terminate| terminate));
        Ok((results, terminate))
    }

    /// Starts one prepared call on its own task, so the loop never polls tool futures:
    /// a tool waiting on something the loop's `Persist` holds cannot stall the loop. The
    /// call's token is a child of the batch's, so Stop and a failed persist both reach it.
    fn spawn_call(
        &self,
        batch: &mut Batch,
        index: usize,
        tool: Arc<dyn Tool>,
        call: ToolCall,
        assistant: Arc<AssistantMessage>,
    ) {
        let call = Arc::new(call);
        let invocation = self.agent.runtime.next_invocation();
        let call_id: Arc<str> = Arc::from(call.id.as_str());
        let calls = Calls::new(
            self.agent.this.clone() as Weak<dyn ToolHost>,
            call_id.clone(),
            Some(assistant),
            self.agent.runtime.stop_token(),
        );
        let sender = batch.sender.clone();
        let cx = ToolContext {
            call: Arc::clone(&call),
            cancel: batch.cancel.child_token(),
            updates: ToolUpdates::new(move |update| {
                let _ = sender.send((Arc::clone(&call_id), update));
            }),
            steer: self.agent.queue.steer_signal(),
            invocation,
            parent: None,
            calls,
        };
        let started = Instant::now();
        let hard_stop = batch.hard_stop.clone();
        let task = batch.tasks.spawn(async move {
            let (result, executed) = execute_call(tool.as_ref(), cx, &hard_stop).await;
            (result, elapsed_ms(started), executed)
        });
        batch.calls.insert(
            task.id(),
            Spawned {
                index,
                call,
                invocation,
                started,
            },
        );
    }

    /// Awaits the batch's tasks, forwarding their updates, and emits each
    /// `ToolExecutionEnd` (after `after_tool_call`, on this task) as its call completes.
    /// Cancellation is cooperative: each call's token fires and the loop keeps joining;
    /// calls still running `STOP_GRACE` later are dropped and any armed recovery settles. A
    /// persistence failure stops the batch the same way and is returned only after every
    /// call was joined. A panicked call ends as an error. Returns the outcomes in
    /// completion order.
    async fn drive(
        &self,
        message: &AssistantMessage,
        mut batch: Batch,
    ) -> Result<Vec<(usize, Outcome)>, Error> {
        drop(batch.sender);
        let mut finished = Vec::with_capacity(batch.calls.len());
        let mut stopping: Option<Instant> = None;
        let mut failure: Option<Error> = None;
        loop {
            let joined = tokio::select! {
                biased;
                Some((call_id, update)) = batch.updates.recv() => {
                    if failure.is_none()
                        && let Err(error) = self.emit_update(call_id, update).await
                    {
                        failure = Some(error);
                        batch.cancel.cancel();
                    }
                    continue;
                }
                () = batch.cancel.cancelled(), if stopping.is_none() => {
                    stopping = Some(Instant::now() + STOP_GRACE);
                    continue;
                }
                () = tokio::time::sleep_until(stopping.unwrap_or_else(Instant::now).into()),
                    if stopping.is_some() && !batch.hard_stop.is_cancelled() =>
                {
                    batch.hard_stop.cancel();
                    continue;
                }
                joined = batch.tasks.join_next_with_id() => joined,
            };
            let Some(joined) = joined else { break };
            let (id, result) = match joined {
                Ok((id, result)) => (id, Ok(result)),
                Err(error) => (error.id(), Err(error)),
            };
            let Some(spawned) = batch.calls.remove(&id) else {
                continue;
            };
            if failure.is_some() {
                continue;
            }
            let (mut outcome, executed) =
                Outcome::joined(&spawned.call, spawned.invocation, spawned.started, result);
            if executed {
                after_tool_call(
                    &self.agent.runtime.tool_hooks(),
                    Some(message),
                    &spawned.call,
                    &self.context,
                    None,
                    &mut outcome.output,
                    &self.cancel,
                )
                .await;
            }
            let emitted = async {
                // Updates sent before the call returned precede its end.
                while let Ok((call_id, update)) = batch.updates.try_recv() {
                    self.emit_update(call_id, update).await?;
                }
                self.emit_end(&outcome).await
            }
            .await;
            match emitted {
                Ok(()) => finished.push((spawned.index, outcome)),
                Err(error) => {
                    failure = Some(error);
                    batch.cancel.cancel();
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(finished),
        }
    }

    async fn emit_update(&self, call_id: Arc<str>, update: ToolUpdate) -> Result<(), Error> {
        self.emit(&AgentEvent::ToolExecutionUpdate {
            call_id: call_id.as_ref().to_owned(),
            update,
            parent_call_id: None,
        })
        .await
    }

    /// Produces ordered nonexecuted results; ordinary Length keeps its diagnostic.
    async fn fail_calls(
        &mut self,
        calls: &[ToolCall],
        truncated: bool,
    ) -> Result<Vec<ToolResultMessage>, Error> {
        let mut results = Vec::with_capacity(calls.len());
        for call in calls {
            let text = if truncated {
                format!(
                    "Tool call \"{}\" was not executed: the response hit the output token limit, so its arguments may be truncated. Re-issue the tool call with complete arguments.",
                    call.name
                )
            } else {
                "Tool call was not executed because the model response could not be used.".into()
            };
            results.push(self.skip_call(call, text).await?);
        }
        Ok(results)
    }

    /// Answers a call that is not executed with an error result explaining why.
    async fn skip_call(
        &mut self,
        call: &ToolCall,
        text: String,
    ) -> Result<ToolResultMessage, Error> {
        crate::runtime::emit_start(self.agent, call, None).await?;
        let outcome = Outcome::synthetic(call, error_output(text));
        self.emit_end(&outcome).await?;
        self.add_tool_result(&outcome).await
    }

    /// User cancellation answers missing calls; shutdown leaves durable history open.
    async fn complete_aborted_results(
        &mut self,
        calls: &[ToolCall],
        tool_results: &mut Vec<ToolResultMessage>,
    ) -> Result<(), Error> {
        let reason = self.cancel_reason().unwrap_or(CancelReason::User);
        if reason == CancelReason::User {
            for call in calls {
                if tool_results
                    .iter()
                    .any(|result| result.tool_call_id == call.id)
                {
                    continue;
                }
                let outcome = Outcome::synthetic(call, error_output("Operation aborted"));
                tool_results.push(self.add_tool_result(&outcome).await?);
            }
        }
        tool_results
            .sort_by_key(|result| calls.iter().position(|call| call.id == result.tool_call_id));
        Ok(())
    }

    async fn finish(&mut self, outcome: RunOutcome) -> Result<RunOutcome, Error> {
        self.emit(&AgentEvent::AgentEnd {
            messages: self.new_messages.clone(),
        })
        .await?;
        Ok(outcome)
    }

    /// Takes the next messages of the steering (`true`) or follow-up queue per its mode,
    /// then the host's steering messages.
    async fn drain_queue(&self, steering: bool) -> Vec<QueuedMessage> {
        let agent = self.agent;
        let mut messages = agent.queue.take_queued(steering);
        if steering {
            messages.extend(agent.hooks.steering().await);
        }
        messages
    }

    fn model(&self) -> (Model, ThinkingLevel, ServiceTier) {
        let state = self.agent.lock();
        (state.model.clone(), state.thinking, state.service_tier)
    }

    /// Replaces the transcript in both the agent state and the run's working context.
    fn replace_messages(&mut self, messages: Vec<AgentMessage>) {
        self.agent.lock().messages = messages.clone();
        self.agent.last_request.send_replace(None);
        self.context.messages = messages;
    }

    fn cancel_reason(&self) -> Option<CancelReason> {
        self.agent.lock().run.as_ref().and_then(|run| run.reason)
    }

    async fn add_tool_result(&mut self, outcome: &Outcome) -> Result<ToolResultMessage, Error> {
        let result = ToolResultMessage {
            tool_call_id: outcome.call_id.clone(),
            tool_name: outcome.name.clone(),
            content: outcome.output.content.clone(),
            details: outcome.output.details.clone(),
            is_error: outcome.output.is_error,
            timestamp: now_ms(),
            duration_ms: outcome.duration_ms,
        };
        self.add_message(
            AgentMessage::Llm(Message::ToolResult(result.clone())),
            outcome
                .invocation
                .map_or(MessageOrigin::Run, MessageOrigin::Tool),
        )
        .await?;
        Ok(result)
    }

    /// Emits `MessageStart` and `MessageEnd` for a message the run adds.
    async fn add_message(
        &mut self,
        message: AgentMessage,
        origin: MessageOrigin,
    ) -> Result<(), Error> {
        self.emit(&AgentEvent::MessageStart {
            message: message.clone(),
        })
        .await?;
        self.end_message(message, origin).await
    }

    /// Emits `MessageEnd` and appends the supplied message. During a shutdown the
    /// message is neither persisted nor appended.
    async fn end_message(
        &mut self,
        message: AgentMessage,
        origin: MessageOrigin,
    ) -> Result<(), Error> {
        if self
            .persist(&AgentEvent::MessageEnd {
                message: message.clone(),
                origin,
            })
            .await?
        {
            self.agent.lock().messages.push(message.clone());
            self.context.messages.push(message.clone());
            self.new_messages.push(message);
        }
        Ok(())
    }

    async fn emit_end(&self, outcome: &Outcome) -> Result<(), Error> {
        self.emit(&outcome.end_event(None)).await
    }

    /// Delivers one event to the persistence sink.
    async fn emit(&self, event: &AgentEvent) -> Result<(), Error> {
        self.persist(event).await?;
        Ok(())
    }

    /// Hands the event to `Persist`. Once a shutdown is requested nothing but `AgentEnd`
    /// is persisted, so the run resumes from the last state saved before it; returns
    /// whether the event was persisted.
    async fn persist(&self, event: &AgentEvent) -> Result<bool, Error> {
        self.agent.emit(event).await
    }
}

/// A queued input as a pending message with its origin.
fn input(queued: QueuedMessage) -> (AgentMessage, MessageOrigin) {
    (queued.message, MessageOrigin::Input(queued.id))
}

/// Declares tool-set changes to the model (pi `declareToolChanges`): the transcript's
/// system messages must replay to exactly `context.tools`. The last pending system
/// message gets the real delta; otherwise a new system message carrying it is inserted,
/// with origin `Run`, before the first non-system pending message.
fn declare_tool_changes(
    context: &AgentContext,
    mut pending: Vec<(AgentMessage, MessageOrigin)>,
) -> Vec<(AgentMessage, MessageOrigin)> {
    let system_index = pending
        .iter()
        .rposition(|(message, _)| matches!(message, AgentMessage::Llm(Message::System(_))));
    let offset = context.messages.len();
    let declared = replay_tools(
        context
            .messages
            .iter()
            .chain(pending.iter().map(|(message, _)| message))
            .enumerate()
            // The pending system message's own tool fields are intent, not state.
            .filter_map(|(index, message)| match message {
                AgentMessage::Llm(Message::System(system))
                    if system_index.map(|pending_index| pending_index + offset) != Some(index) =>
                {
                    Some(system)
                }
                _ => None,
            }),
    );
    let executable: Vec<ToolSpec> = context
        .tools
        .iter()
        .map(|tool| ToolSpec {
            name: tool.name().to_owned(),
            description: tool.description().to_owned(),
            parameters: tool.parameters().clone(),
            raw_input: tool.raw_input().map(str::to_owned),
        })
        .collect();
    let changes = tool_state_changes(&declared, &executable);

    match system_index {
        Some(index) => {
            if let (AgentMessage::Llm(Message::System(system)), _) = &mut pending[index] {
                system.tools_added = changes.tools_added;
                system.tools_removed = changes.tools_removed;
            }
        }
        None if changes.tools_added.is_empty() && changes.tools_removed.is_empty() => {}
        None => {
            let at = pending
                .iter()
                .position(|(message, _)| !matches!(message, AgentMessage::Llm(Message::System(_))))
                .unwrap_or(pending.len());
            let update = SystemMessage {
                tools_added: changes.tools_added,
                tools_removed: changes.tools_removed,
                timestamp: now_ms(),
                ..SystemMessage::default()
            };
            pending.insert(
                at,
                (
                    AgentMessage::Llm(Message::System(update)),
                    MessageOrigin::Run,
                ),
            );
        }
    }
    pending
}
