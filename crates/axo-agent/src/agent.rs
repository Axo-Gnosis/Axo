//! The stateful agent: owns the transcript, queues and run cancellation around the
//! loop in [`crate::run`]. Events are delivered through [`Persist`].

use std::sync::{Arc, Mutex, MutexGuard, Weak};

use async_trait::async_trait;
use axo_ai::{
    AssistantMessage, Message, Model, ServiceTier, SimpleStreamOptions, Streamer, ThinkingLevel,
    ToolResultMessage, Transcript,
};
use serde::Serialize;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::cancel::CancelReason;
use crate::error::Error;
use crate::event::{AgentEvent, Persist};
use crate::hooks::{AgentContext, LoopHooks, NoHooks, ToolHooks};
use crate::message::{AgentMessage, QueuedMessage, last_non_system};
use crate::queue::{InputQueue, QueueMode, RemovedQueued};
use crate::run::{self, RunStart};
use crate::runtime::{ToolHost, ToolRuntime};
use crate::tool::Tool;

pub struct AgentConfig {
    pub streamer: Arc<dyn Streamer>,
    pub model: Model,
    pub thinking: ThinkingLevel,
    pub service_tier: ServiceTier,
    pub tools: Vec<Arc<dyn Tool>>,
    pub deferred: Vec<Arc<dyn Tool>>,
    pub hooks: Arc<dyn LoopHooks>,
    /// The ordered, awaited subscriber; see [`Persist`].
    pub persist: Option<Arc<dyn Persist>>,
    /// Shared steering/follow-up queue.
    pub queue: Arc<InputQueue>,
    /// Shared tool runtime.
    pub runtime: Arc<ToolRuntime>,
    /// Forwarded to providers for cache-aware backends.
    pub session_id: Option<String>,
}

impl AgentConfig {
    /// A config with no hooks or persistence, one-at-a-time queues and thinking off.
    pub fn new(streamer: Arc<dyn Streamer>, model: Model) -> Self {
        Self {
            streamer,
            model,
            thinking: ThinkingLevel::Off,
            service_tier: ServiceTier::Standard,
            tools: Vec::new(),
            deferred: Vec::new(),
            hooks: Arc::new(NoHooks),
            persist: None,
            queue: InputQueue::new(QueueMode::OneAtATime, QueueMode::OneAtATime),
            runtime: ToolRuntime::new(Vec::new()),
            session_id: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, specta::Type)]
#[serde(
    rename = "AgentRunOutcome",
    tag = "type",
    content = "value",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RunOutcome {
    Done,
    Aborted(CancelReason),
    /// The last assistant turn ended with `StopReason::Error`; carries its error message.
    Failed(String),
}

/// A completed request, kept for re-sending its prefix (cache warming).
#[derive(Debug, Clone)]
pub struct SentRequest {
    pub model: Model,
    pub transcript: Transcript,
    pub options: SimpleStreamOptions,
    /// When the request was sent; the provider cache's lifetime starts here.
    pub started: std::time::Instant,
    /// Input plus cache-read and cache-write tokens of the response.
    pub prompt_tokens: u64,
}

pub struct Agent {
    pub(crate) streamer: Arc<dyn Streamer>,
    pub(crate) hooks: Arc<dyn LoopHooks>,
    pub(crate) persist: Option<Arc<dyn Persist>>,
    pub(crate) session_id: Option<String>,
    pub(crate) queue: Arc<InputQueue>,
    pub(crate) runtime: Arc<ToolRuntime>,
    pub(crate) state: Mutex<State>,
    pub(crate) this: Weak<Agent>,
    /// See [`Agent::last_request`].
    pub(crate) last_request: watch::Sender<Option<Arc<SentRequest>>>,
}

/// Mutable agent state. The lock is never held across an `.await`.
pub(crate) struct State {
    pub(crate) messages: Vec<AgentMessage>,
    pub(crate) model: Model,
    pub(crate) thinking: ThinkingLevel,
    pub(crate) service_tier: ServiceTier,
    pub(crate) tools: Vec<Arc<dyn Tool>>,
    pub(crate) deferred: Vec<Arc<dyn Tool>>,
    /// The active run, if any.
    pub(crate) run: Option<ActiveRun>,
    /// Set by `Agent::shutdown`: every later run begins cancelled.
    pub(crate) shut_down: bool,
}

impl State {
    pub(crate) fn context(&self) -> AgentContext {
        AgentContext {
            messages: self.messages.clone(),
            tools: self.tools.clone(),
            deferred: self.deferred.clone(),
        }
    }

    pub(crate) fn shutting_down(&self) -> bool {
        self.shut_down
            || self.run.as_ref().and_then(|run| run.reason) == Some(CancelReason::Shutdown)
    }
}

pub(crate) struct ActiveRun {
    pub(crate) cancel: CancellationToken,
    /// Set by the first `Agent::cancel` of the run.
    pub(crate) reason: Option<CancelReason>,
}

/// Clears the run state when a run ends, including when its future is dropped.
struct RunGuard<'a>(&'a Agent);

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.run = None;
    }
}

impl Agent {
    pub fn new(cfg: AgentConfig) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            streamer: cfg.streamer,
            hooks: cfg.hooks,
            persist: cfg.persist,
            session_id: cfg.session_id,
            queue: cfg.queue,
            runtime: cfg.runtime,
            state: Mutex::new(State {
                messages: Vec::new(),
                model: cfg.model,
                thinking: cfg.thinking,
                service_tier: cfg.service_tier,
                tools: cfg.tools,
                deferred: cfg.deferred,
                run: None,
                shut_down: false,
            }),
            this: this.clone(),
            last_request: watch::channel(None).0,
        })
    }

    /// The shared steering and follow-up queue used by this agent.
    pub fn queue(&self) -> &Arc<InputQueue> {
        &self.queue
    }

    /// The shared tool runtime used by this agent.
    pub fn runtime(&self) -> &Arc<ToolRuntime> {
        &self.runtime
    }

    /// During shutdown only AgentEnd is delivered, so the session can clear live state.
    pub(crate) async fn emit(&self, event: &AgentEvent) -> Result<bool, Error> {
        if !matches!(event, AgentEvent::AgentEnd { .. })
            && (self.lock().shutting_down() || self.runtime.is_stopped())
        {
            return Ok(false);
        }
        if let Some(persist) = &self.persist {
            persist.persist(event).await?;
        }
        Ok(true)
    }

    /// Locks the state, recovering from a poisoned lock (no invariant spans a panic).
    pub(crate) fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether a run is registered; false between runs and for nested calls outside one.
    pub fn is_running(&self) -> bool {
        self.lock().run.is_some()
    }

    /// The last completed request, kept only when `RequestCache::keep_warm`; `None` while a
    /// request streams or after the transcript or selection changed.
    pub fn last_request(&self) -> watch::Receiver<Option<Arc<SentRequest>>> {
        self.last_request.subscribe()
    }

    /// Replaces the tool hooks for hook passes that start after this returns.
    pub fn set_tool_hooks(&self, hooks: Vec<Arc<dyn ToolHooks>>) {
        self.runtime.set_tool_hooks(hooks);
    }

    /// Registers a new run; `Error::Busy` if one is active. After `shutdown` or
    /// `runtime.stop()` the run begins cancelled with `CancelReason::Shutdown`.
    fn begin_run(&self, state: &mut State) -> Result<CancellationToken, Error> {
        if state.run.is_some() {
            return Err(Error::Busy);
        }
        let cancel = CancellationToken::new();
        let mut reason = None;
        if state.shut_down || self.runtime.is_stopped() {
            cancel.cancel();
            reason = Some(CancelReason::Shutdown);
        }
        state.run = Some(ActiveRun {
            cancel: cancel.clone(),
            reason,
        });
        Ok(cancel)
    }

    /// Starts a run with these messages. Returns when the run settles.
    pub async fn prompt(&self, messages: Vec<QueuedMessage>) -> Result<RunOutcome, Error> {
        let cancel = self.begin_run(&mut self.lock())?;
        let _guard = RunGuard(self);
        run::run_loop(self, RunStart::Prompt(messages), cancel).await
    }

    /// Continues from the current transcript: executes the unanswered tool calls of a
    /// trailing assistant message, or requests a new turn after a user/tool-result
    /// message. A trailing assistant message without tool calls is a settled reply: with
    /// queued steering or follow-ups the run starts from them, otherwise this returns
    /// `Done` without emitting events.
    pub async fn continue_run(&self) -> Result<RunOutcome, Error> {
        let cancel = {
            let mut state = self.lock();
            if state.run.is_some() {
                return Err(Error::Busy);
            }
            let last = last_non_system(&state.messages);
            match last {
                None => return Err(Error::NothingToContinue),
                Some(AgentMessage::Llm(Message::Assistant(message)))
                    if message.tool_calls().next().is_none() && self.queue.is_empty() =>
                {
                    return Ok(RunOutcome::Done);
                }
                Some(_) => {}
            }
            self.begin_run(&mut state)?
        };
        let _guard = RunGuard(self);
        run::run_loop(self, RunStart::Continue, cancel).await
    }

    /// Classifies an already persisted response without streaming or replaying its
    /// completed calls. Recovery and any subsequent requests share one run lifetime.
    pub async fn recover_response(
        &self,
        response: AssistantMessage,
        model: Model,
        tool_results: Vec<ToolResultMessage>,
    ) -> Result<RunOutcome, Error> {
        let cancel = self.begin_run(&mut self.lock())?;
        let _guard = RunGuard(self);
        run::run_loop(
            self,
            RunStart::RecoverResponse {
                response,
                model,
                tool_results,
            },
            cancel,
        )
        .await
    }

    /// Queues a message injected after the current turn's tool calls finish, and raises
    /// the steer signal tools see until the queue is drained.
    pub fn steer(&self, m: QueuedMessage) {
        self.queue.steer(m);
    }

    /// Queues a message processed only when the run would otherwise end.
    pub fn follow_up(&self, m: QueuedMessage) {
        self.queue.follow_up(m);
    }

    /// Ids of the queued steering, then follow-up messages that carry one.
    pub fn queued_ids(&self) -> Vec<String> {
        self.queue.queued_ids()
    }

    /// Removes an input, returning a token that can restore it to this agent. For
    /// rollback, serialize producers and other removals on that queue; consumers
    /// may still drain the front.
    pub fn remove_queued(&self, id: &str) -> Option<RemovedQueued> {
        self.queue.remove_queued(id)
    }

    /// Restores a removed message relative to the surviving suffix of its original
    /// queue. See `remove_queued` for the serialization required during rollback.
    pub fn restore_queued(&self, removed: RemovedQueued) {
        self.queue.restore_queued(removed);
    }

    /// What a run started from idle begins with: the next steering messages per the
    /// steering mode, else the next follow-ups per the follow-up mode. The rest stay
    /// queued for the run's own drain points.
    pub fn take_next_input(&self) -> Vec<QueuedMessage> {
        self.queue.take_next_input()
    }

    /// Cancels the active run, if any. The first reason given for a run wins.
    pub fn cancel(&self, reason: CancelReason) {
        let mut state = self.lock();
        if let Some(run) = &mut state.run {
            run.reason.get_or_insert(reason);
            run.cancel.cancel();
        }
    }

    /// Stops the agent for good: the active run is cancelled with `CancelReason::Shutdown`,
    /// and every run started afterwards begins already cancelled the same way.
    pub fn shutdown(&self) {
        let mut state = self.lock();
        state.shut_down = true;
        self.runtime.stop();
        if let Some(run) = &mut state.run {
            run.reason.get_or_insert(CancelReason::Shutdown);
            run.cancel.cancel();
        }
    }

    pub fn messages(&self) -> Vec<AgentMessage> {
        self.lock().messages.clone()
    }

    /// Replaces the transcript; a different one drops [`Agent::last_request`].
    pub fn set_messages(&self, m: Vec<AgentMessage>) {
        let mut state = self.lock();
        if state.messages != m {
            state.messages = m;
            drop(state);
            self.last_request.send_replace(None);
        }
    }

    /// Installs the next request's selection; sampled together with the tool list after
    /// [`LoopHooks::prepare_turn`](crate::LoopHooks::prepare_turn). A different one drops
    /// [`Agent::last_request`].
    pub fn set_selection(&self, model: Option<Model>, thinking: ThinkingLevel, tier: ServiceTier) {
        let mut state = self.lock();
        let changed = model.as_ref().is_some_and(|model| *model != state.model)
            || state.thinking != thinking
            || state.service_tier != tier;
        if let Some(model) = model {
            state.model = model;
        }
        state.thinking = thinking;
        state.service_tier = tier;
        drop(state);
        if changed {
            self.last_request.send_replace(None);
        }
    }

    /// Takes effect from the next turn; the change is declared to the model with a
    /// system message.
    pub fn set_tools(&self, t: Vec<Arc<dyn Tool>>) {
        self.lock().tools = t;
    }

    /// Takes effect from the next turn.
    pub fn set_deferred(&self, tools: Vec<Arc<dyn Tool>>) {
        self.lock().deferred = tools;
    }

    /// The queued steering and follow-up messages, in delivery order.
    pub fn queued(&self) -> (Vec<AgentMessage>, Vec<AgentMessage>) {
        self.queue.queued()
    }
}

#[async_trait]
impl ToolHost for Agent {
    fn tools_snapshot(&self) -> (Vec<Arc<dyn Tool>>, Vec<Arc<dyn Tool>>) {
        let state = self.lock();
        (state.tools.clone(), state.deferred.clone())
    }

    fn context_snapshot(&self) -> AgentContext {
        self.lock().context()
    }

    fn runtime(&self) -> &Arc<ToolRuntime> {
        &self.runtime
    }

    fn shutting_down(&self) -> bool {
        self.lock().shutting_down() || self.runtime.is_stopped()
    }

    async fn emit_event(&self, event: &AgentEvent) -> Result<bool, Error> {
        self.emit(event).await
    }
}
