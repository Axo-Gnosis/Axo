//! Shared tool runtime, host seam, and single-call execution engine reused by
//! the agent loop, nested [`crate::Calls`], and standalone top-level tool calls.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axo_ai::{AssistantMessage, JsonMap, ToolCall, UserBlock};
use futures::future::Either;
use jsonschema::ValidationError;
use jsonschema::error::ValidationErrorKind;
use serde_json::Value;
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard, mpsc};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;

use crate::calls::Calls;
use crate::error::Error;
use crate::event::AgentEvent;
use crate::hooks::{
    AfterToolCallContext, AgentContext, BeforeToolCallContext, Blocked, ToolCallDecision, ToolHooks,
};
use crate::tool::{
    ExecutionMode, SteerSignal, Tool, ToolContext, ToolError, ToolInvocationId, ToolOutput,
    ToolUpdates, execute_call,
};

/// How long a stopped call may take to return on its own before its future is dropped.
/// Covers bash's SIGTERM→SIGKILL grace (1 s) plus its drain.
pub(crate) const STOP_GRACE: Duration = Duration::from_secs(3);

/// Shared runtime state for tool execution across model runs, nested calls, and
/// standalone top-level calls: invocation ids, active independent invocations,
/// hot-swappable tool hooks, and a runtime-wide stop token.
pub struct ToolRuntime {
    next_invocation: AtomicU64,
    active_independent: Mutex<HashSet<ToolInvocationId>>,
    pub(crate) stop: CancellationToken,
    pub(crate) top_level_gate: RwLock<()>,
    tool_hooks: Mutex<Arc<[Arc<dyn ToolHooks>]>>,
}

impl ToolRuntime {
    pub fn new(tool_hooks: Vec<Arc<dyn ToolHooks>>) -> Arc<Self> {
        Arc::new(Self {
            next_invocation: AtomicU64::new(0),
            active_independent: Mutex::new(HashSet::new()),
            stop: CancellationToken::new(),
            top_level_gate: RwLock::new(()),
            tool_hooks: Mutex::new(tool_hooks.into()),
        })
    }

    pub fn next_invocation(&self) -> ToolInvocationId {
        ToolInvocationId(self.next_invocation.fetch_add(1, Ordering::Relaxed))
    }

    /// Allocates an invocation id and marks it active until the returned guard is dropped.
    /// Covers both nested calls and standalone top-level calls that can own job receipts
    /// outside a model run.
    pub fn start_independent(self: &Arc<Self>) -> IndependentGuard {
        let id = self.next_invocation();
        self.active_independent
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(id);
        IndependentGuard {
            runtime: Arc::clone(self),
            id,
        }
    }

    /// Whether this independent invocation (nested or standalone top-level) is still active.
    pub fn is_independent_active(&self, id: ToolInvocationId) -> bool {
        self.active_independent
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&id)
    }

    /// Replaces the tool hooks for hook passes that start after this returns.
    pub fn set_tool_hooks(&self, hooks: Vec<Arc<dyn ToolHooks>>) {
        *self
            .tool_hooks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = hooks.into();
    }

    /// The current tool hooks; a pass iterates this snapshot without holding the lock.
    pub fn tool_hooks(&self) -> Arc<[Arc<dyn ToolHooks>]> {
        self.tool_hooks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Cancels the runtime stop token, reaching every active top-level and nested call.
    pub fn stop(&self) {
        self.stop.cancel();
    }

    pub fn is_stopped(&self) -> bool {
        self.stop.is_cancelled()
    }

    /// A child token that cancels whenever [`Self::stop`] is called.
    pub fn stop_token(&self) -> CancellationToken {
        self.stop.child_token()
    }
}

/// Keeps an independent tool invocation registered in [`ToolRuntime`] until dropped.
pub struct IndependentGuard {
    runtime: Arc<ToolRuntime>,
    id: ToolInvocationId,
}

impl IndependentGuard {
    pub fn id(&self) -> ToolInvocationId {
        self.id
    }
}

impl fmt::Debug for IndependentGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndependentGuard")
            .field("id", &self.id)
            .finish()
    }
}

impl Drop for IndependentGuard {
    fn drop(&mut self) {
        self.runtime
            .active_independent
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.id);
    }
}

/// Host surface required to execute top-level and nested tool calls without coupling
/// execution to [`crate::Agent`].
#[async_trait]
pub trait ToolHost: Send + Sync {
    #[allow(clippy::type_complexity)]
    fn tools_snapshot(&self) -> (Vec<Arc<dyn Tool>>, Vec<Arc<dyn Tool>>);
    fn context_snapshot(&self) -> AgentContext;
    fn runtime(&self) -> &Arc<ToolRuntime>;
    fn shutting_down(&self) -> bool;
    async fn emit_event(&self, event: &AgentEvent) -> Result<bool, Error>;
}

/// Outcome of a standalone top-level tool execution via [`execute_top_level_call`].
#[derive(Debug)]
pub struct TopLevelResult {
    pub call_id: String,
    /// Effective tool name after dispatcher [`route`].
    pub name: String,
    /// Effective arguments after dispatcher [`route`].
    pub arguments: JsonMap,
    /// Full output including `structured_content`, `details`, `is_error`, `terminate`, and `end_run`.
    pub output: ToolOutput,
    pub duration_ms: u64,
    /// Keeps the invocation active in [`ToolRuntime`] until the caller finishes settling
    /// any receipts (such as background job admissions) and drops it. `None` when the call
    /// returned before execution began (aborted, unrouted, blocked, or failed to start).
    pub guard: Option<IndependentGuard>,
}

fn top_level_result(
    effective: &ToolCall,
    output: ToolOutput,
    duration_ms: u64,
    guard: Option<IndependentGuard>,
) -> TopLevelResult {
    TopLevelResult {
        call_id: effective.id.clone(),
        name: effective.name.clone(),
        arguments: effective.arguments.clone(),
        output,
        duration_ms,
        guard,
    }
}

pub(crate) fn recording_failed(
    call_id: &str,
    parent: Option<&str>,
    stage: &str,
    error: Error,
    cancel_on_fail: Option<&CancellationToken>,
) -> ToolOutput {
    if let Some(parent_call_id) = parent {
        tracing::warn!(parent_call_id, %error, "could not persist nested tool {stage}");
    } else {
        tracing::warn!(call_id, %error, "could not persist top-level tool {stage}");
    }
    if let Some(cancel) = cancel_on_fail {
        cancel.cancel();
    }
    error_output(format!("The call could not be recorded: {error}"))
}

pub(crate) async fn finish_call_event(
    host: &dyn ToolHost,
    outcome: Outcome,
    parent: Option<&str>,
    persist_error: Option<Error>,
    cancel_on_fail: Option<&CancellationToken>,
) -> ToolOutput {
    let failure = persist_error
        .map(|error| recording_failed(&outcome.call_id, parent, "update", error, cancel_on_fail));
    let output = match host
        .emit_event(&outcome.end_event(parent.map(str::to_owned)))
        .await
    {
        Ok(_) => outcome.output,
        Err(error) => recording_failed(&outcome.call_id, parent, "end", error, cancel_on_fail),
    };
    failure.unwrap_or(output)
}

pub(crate) async fn emit_start_or_error(
    host: &dyn ToolHost,
    call: &ToolCall,
    parent: Option<&str>,
    cancel_on_fail: Option<&CancellationToken>,
) -> Option<ToolOutput> {
    match emit_start(host, call, parent.map(str::to_owned)).await {
        Ok(true) => None,
        Ok(false) => Some(error_output("Operation aborted")),
        Err(error) => Some(recording_failed(
            &call.id,
            parent,
            "start",
            error,
            cancel_on_fail,
        )),
    }
}

/// Executes one top-level tool call outside the model turn loop (for external drivers,
/// MCP tool calls, or host-initiated calls) with full routing, top-level execution-mode
/// gating, argument validation, `ToolHooks`, nested [`Calls`], grace-period cancellation,
/// and lifecycle events.
pub async fn execute_top_level_call(
    host: Arc<dyn ToolHost>,
    call: ToolCall,
    steer: SteerSignal,
    cancel: CancellationToken,
) -> TopLevelResult {
    let linked = LinkedCancel::new(&cancel, &host.runtime().stop);
    let effective_cancel = linked.token();

    if host.shutting_down() || effective_cancel.is_cancelled() {
        return top_level_result(&call, error_output("Operation aborted"), 0, None);
    }

    let (tools, deferred) = host.tools_snapshot();
    let routed = match route(&tools, &deferred, &call) {
        Ok(routed) => routed,
        Err(text) => {
            let outcome = Outcome::synthetic(&call, error_output(text));
            let output = match emit_start_or_error(&*host, &call, None, None).await {
                None => finish_call_event(&*host, outcome, None, None, None).await,
                Some(output) => output,
            };
            return top_level_result(&call, output, 0, None);
        }
    };

    let effective = routed.call.as_ref();

    let Some(_gate) = acquire_gate(
        &host.runtime().top_level_gate,
        routed.tool.execution_mode(),
        effective_cancel,
    )
    .await
    else {
        return top_level_result(effective, error_output("Operation aborted"), 0, None);
    };

    if host.shutting_down() || effective_cancel.is_cancelled() {
        return top_level_result(effective, error_output("Operation aborted"), 0, None);
    }

    if let Some(output) = emit_start_or_error(&*host, effective, None, None).await {
        return top_level_result(effective, output, 0, None);
    }

    let context = host.context_snapshot();
    let hook_context = BeforeToolCallContext {
        assistant_message: None,
        tool_call: effective,
        context: &context,
        parent: None,
    };

    let (outcome, persist_error, guard) = match prepare_call(
        &host.runtime().tool_hooks(),
        &call,
        &routed,
        hook_context,
        effective_cancel,
        false,
    )
    .await
    {
        Some(output) => (Outcome::synthetic(effective, output), None, None),
        None => {
            let guard = host.runtime().start_independent();
            let calls = Calls::new(
                Arc::downgrade(&host),
                Arc::from(effective.id.as_str()),
                None,
                host.runtime().stop_token(),
            );
            let (outcome, persist_error) = run_single_call(SingleCall {
                host: &*host,
                tool: routed.tool.clone(),
                call: effective,
                invocation: guard.id(),
                parent: None,
                calls,
                steer,
                assistant_message: None,
                context: &context,
                cancel: effective_cancel,
                cancel_on_persist_error: None,
            })
            .await;
            (outcome, persist_error, Some(guard))
        }
    };

    let duration_ms = outcome.duration_ms.unwrap_or(0);
    let output = finish_call_event(&*host, outcome, None, persist_error, None).await;
    top_level_result(effective, output, duration_ms, guard)
}

pub struct Routed<'a> {
    pub tool: Arc<dyn Tool>,
    pub call: Cow<'a, ToolCall>,
    /// The dispatcher the model called, when the call was redirected.
    pub via: Option<Arc<dyn Tool>>,
}

impl Routed<'_> {
    pub(crate) fn validate(&self, original: &ToolCall) -> Result<(), String> {
        if let Some(via) = &self.via {
            validate_arguments(&**via, original)?;
        }
        validate_arguments(&*self.tool, &self.call)
    }
}

/// The tool `call` runs. `Err` is the model-facing "not found" text.
pub fn route<'a>(
    tools: &[Arc<dyn Tool>],
    deferred: &[Arc<dyn Tool>],
    call: &'a ToolCall,
) -> Result<Routed<'a>, String> {
    let find = |name: &str| {
        tools
            .iter()
            .chain(deferred)
            .find(|tool| tool.name() == name)
            .ok_or_else(|| format!("Tool {name} not found"))
            .cloned()
    };
    let tool = find(&call.name)?;
    if let Some((name, arguments)) = tool.target(call) {
        Ok(Routed {
            tool: find(&name)?,
            call: Cow::Owned(ToolCall {
                id: call.id.clone(),
                name,
                arguments,
                arguments_error: None,
                thought_signature: None,
            }),
            via: Some(tool),
        })
    } else {
        Ok(Routed {
            tool,
            call: Cow::Borrowed(call),
            via: None,
        })
    }
}

/// One finished tool call, before it becomes a tool-result message or event.
pub(crate) struct Outcome {
    pub(crate) call_id: String,
    pub(crate) name: String,
    pub(crate) output: ToolOutput,
    pub(crate) duration_ms: Option<u64>,
    /// Set once the tool is executed; kept whatever it returns. `None` for synthesized
    /// results, so persisted results keep their provenance.
    pub(crate) invocation: Option<ToolInvocationId>,
}

impl Outcome {
    pub(crate) fn synthetic(call: &ToolCall, output: ToolOutput) -> Self {
        Self {
            call_id: call.id.clone(),
            name: call.name.clone(),
            output,
            duration_ms: None,
            invocation: None,
        }
    }

    pub(crate) fn joined(
        call: &ToolCall,
        invocation: ToolInvocationId,
        started: Instant,
        result: Result<(Result<ToolOutput, ToolError>, u64, bool), JoinError>,
    ) -> (Self, bool) {
        let (output, duration_ms, executed) = match result {
            Ok((result, duration_ms, executed)) => (
                result.unwrap_or_else(|error| error_output(error.0)),
                duration_ms,
                executed,
            ),
            Err(error) if error.is_cancelled() => (
                error_output("Operation aborted"),
                elapsed_ms(started),
                false,
            ),
            Err(error) => (
                error_output(format!("Tool {} crashed: {error}", call.name)),
                elapsed_ms(started),
                true,
            ),
        };
        (
            Self {
                call_id: call.id.clone(),
                name: call.name.clone(),
                output,
                duration_ms: Some(duration_ms),
                invocation: Some(invocation),
            },
            executed,
        )
    }

    /// `structured_content` goes only to programmatic callers (`Calls::call`,
    /// `TopLevelResult`) and in-process `after_tool_call` hooks, never onto events.
    pub(crate) fn end_event(&self, parent_call_id: Option<String>) -> AgentEvent {
        let output = &self.output;
        let result = ToolOutput {
            content: output.content.clone(),
            details: output.details.clone(),
            structured_content: None,
            is_error: output.is_error,
            terminate: output.terminate,
            end_run: output.end_run,
        };
        AgentEvent::ToolExecutionEnd {
            call_id: self.call_id.clone(),
            name: self.name.clone(),
            result,
            parent_call_id,
            invocation: self.invocation,
            duration_ms: self.duration_ms,
        }
    }
}

/// Combines two cancellation tokens into a child token of `primary` that also cancels
/// whenever `secondary` cancels. Dropping stops forwarding without cancelling the token.
pub(crate) struct LinkedCancel {
    token: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl LinkedCancel {
    pub(crate) fn new(primary: &CancellationToken, secondary: &CancellationToken) -> Self {
        let token = primary.child_token();
        if token.is_cancelled() {
            return Self { token, task: None };
        }
        if secondary.is_cancelled() {
            token.cancel();
            return Self { token, task: None };
        }
        let secondary = secondary.clone();
        let target = token.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                () = secondary.cancelled() => target.cancel(),
                () = target.cancelled() => {}
            }
        });
        Self {
            token,
            task: Some(task),
        }
    }

    pub(crate) fn token(&self) -> &CancellationToken {
        &self.token
    }
}

impl Drop for LinkedCancel {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub(crate) async fn acquire_gate<'a>(
    gate: &'a RwLock<()>,
    mode: ExecutionMode,
    cancel: &CancellationToken,
) -> Option<Either<RwLockWriteGuard<'a, ()>, RwLockReadGuard<'a, ()>>> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        guard = async {
            match mode {
                ExecutionMode::Sequential => Either::Left(gate.write().await),
                ExecutionMode::Parallel => Either::Right(gate.read().await),
            }
        } => Some(guard),
    }
}

pub(crate) async fn emit_start(
    host: &dyn ToolHost,
    call: &ToolCall,
    parent_call_id: Option<String>,
) -> Result<bool, Error> {
    host.emit_event(&AgentEvent::ToolExecutionStart {
        call_id: call.id.clone(),
        name: call.name.clone(),
        args: call.arguments.clone(),
        parent_call_id,
    })
    .await
}

/// Validates a routed call (and nestability when `require_nestable` is set), then runs
/// `before_tool_call` hooks. Returns `Some(output)` when the call must not execute.
pub(crate) async fn prepare_call(
    hooks: &[Arc<dyn ToolHooks>],
    original: &ToolCall,
    routed: &Routed<'_>,
    context: BeforeToolCallContext<'_>,
    cancel: &CancellationToken,
    require_nestable: bool,
) -> Option<ToolOutput> {
    if cancel.is_cancelled() {
        return Some(error_output("Operation aborted"));
    }
    if require_nestable && !routed.tool.nestable() {
        return Some(error_output(format!(
            "{} cannot be called by another tool",
            routed.call.name
        )));
    }
    if let Err(text) = routed.validate(original) {
        return Some(error_output(text));
    }
    before_tool_call(hooks, context, cancel).await
}

/// Parameters for executing a single prepared tool call with update streaming,
/// `STOP_GRACE` hard-stop handling, and `after_tool_call` hooks.
pub(crate) struct SingleCall<'a> {
    pub(crate) host: &'a dyn ToolHost,
    pub(crate) tool: Arc<dyn Tool>,
    pub(crate) call: &'a ToolCall,
    pub(crate) invocation: ToolInvocationId,
    pub(crate) parent: Option<Arc<str>>,
    pub(crate) calls: Calls,
    pub(crate) steer: SteerSignal,
    pub(crate) assistant_message: Option<&'a AssistantMessage>,
    pub(crate) context: &'a AgentContext,
    pub(crate) cancel: &'a CancellationToken,
    /// Optional wider token to cancel immediately if persisting a `ToolExecutionUpdate`
    /// fails (used by nested `Calls` to stop sibling calls in the same family).
    pub(crate) cancel_on_persist_error: Option<&'a CancellationToken>,
}

/// Executes one prepared tool on its own task with `STOP_GRACE` hard-stop handling,
/// `ToolExecutionUpdate` streaming, and `after_tool_call` hooks.
/// Returns the finalized [`Outcome`] and the first persistence error seen while
/// streaming updates, if any.
pub(crate) async fn run_single_call(spec: SingleCall<'_>) -> (Outcome, Option<Error>) {
    let call_cancel = spec.cancel.child_token();
    let (sender, mut updates) = mpsc::unbounded_channel();
    let tool_updates = ToolUpdates::new(move |update| {
        let _ = sender.send(update);
    });
    let cx = ToolContext {
        call: Arc::new(spec.call.clone()),
        cancel: call_cancel.child_token(),
        updates: tool_updates,
        steer: spec.steer,
        invocation: spec.invocation,
        parent: spec.parent.clone(),
        calls: spec.calls,
    };
    let started = Instant::now();
    let task_cancel = call_cancel.clone();
    let tool = spec.tool;
    let mut task = tokio::spawn(async move {
        let hard_stop = CancellationToken::new();
        let execute = execute_call(&*tool, cx, &hard_stop);
        tokio::pin!(execute);
        let (result, executed) = tokio::select! {
            result = &mut execute => result,
            () = async {
                task_cancel.cancelled().await;
                tokio::time::sleep(STOP_GRACE).await;
            } => {
                hard_stop.cancel();
                execute.await
            }
        };
        (result, elapsed_ms(started), executed)
    });

    let parent_call_id = spec.parent.as_deref().map(str::to_owned);
    let mut joined = None;
    let mut persist_error = None;
    loop {
        let update = tokio::select! {
            result = &mut task, if joined.is_none() => {
                joined = Some(result);
                updates.close();
                continue;
            }
            update = updates.recv() => update,
        };
        let Some(update) = update else { break };
        if persist_error.is_none()
            && let Err(error) = spec
                .host
                .emit_event(&AgentEvent::ToolExecutionUpdate {
                    call_id: spec.call.id.clone(),
                    update,
                    parent_call_id: parent_call_id.clone(),
                })
                .await
        {
            if let Some(wider) = spec.cancel_on_persist_error {
                wider.cancel();
            }
            call_cancel.cancel();
            persist_error = Some(error);
        }
    }
    let joined = match joined {
        Some(result) => result,
        None => task.await,
    };

    let (mut outcome, executed) = Outcome::joined(spec.call, spec.invocation, started, joined);
    if executed {
        after_tool_call(
            &spec.host.runtime().tool_hooks(),
            spec.assistant_message,
            spec.call,
            spec.context,
            spec.parent.as_deref(),
            &mut outcome.output,
            spec.cancel,
        )
        .await;
    }
    (outcome, persist_error)
}

/// Returns a synthetic result when the call cannot execute.
pub(crate) async fn before_tool_call(
    hooks: &[Arc<dyn ToolHooks>],
    context: BeforeToolCallContext<'_>,
    cancel: &CancellationToken,
) -> Option<ToolOutput> {
    for hook in hooks {
        match hook.before_tool_call(context, cancel).await {
            Err(error) => return Some(error_output(error.0)),
            Ok(_) if cancel.is_cancelled() => return Some(error_output("Operation aborted")),
            Ok(ToolCallDecision::Block {
                reason,
                terminate,
                origin,
            }) => {
                let mut output =
                    error_output(reason.unwrap_or_else(|| "Tool execution was blocked".into()));
                output.terminate = terminate;
                output.details = Some(serde_json::json!({ "blocked": Blocked { origin } }));
                return Some(output);
            }
            Ok(ToolCallDecision::Allow) => {}
        }
    }
    cancel
        .is_cancelled()
        .then(|| error_output("Operation aborted"))
}

/// Applies `after_tool_call` overrides to an executed call's output.
pub(crate) async fn after_tool_call(
    hooks: &[Arc<dyn ToolHooks>],
    assistant_message: Option<&AssistantMessage>,
    tool_call: &ToolCall,
    context: &AgentContext,
    parent: Option<&str>,
    output: &mut ToolOutput,
    cancel: &CancellationToken,
) {
    for hook in hooks {
        let overrides = hook
            .after_tool_call(
                AfterToolCallContext {
                    assistant_message,
                    tool_call,
                    result: output,
                    context,
                    parent,
                },
                cancel,
            )
            .await;
        match overrides {
            Ok(Some(overrides)) => {
                if let Some(content) = overrides.content {
                    output.content = content;
                    output.structured_content = None;
                }
                if let Some(details) = overrides.details {
                    output.details = Some(details);
                }
                if let Some(is_error) = overrides.is_error {
                    output.is_error = is_error;
                }
                if let Some(terminate) = overrides.terminate {
                    output.terminate = terminate;
                }
                if let Some(end_run) = overrides.end_run {
                    output.end_run = end_run;
                }
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(tool = %tool_call.name, %error, "after_tool_call failed; keeping the executed result");
            }
        }
    }
}

pub(crate) fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// An error result with one text block (pi `createErrorToolResult`).
pub(crate) fn error_output(text: impl Into<String>) -> ToolOutput {
    ToolOutput {
        content: vec![UserBlock::Text { text: text.into() }],
        is_error: true,
        ..ToolOutput::default()
    }
}

/// Values longer than this are named, not quoted, in validation errors; the model has
/// its own call.
const QUOTED_VALUE_BYTES: usize = 200;

/// Validates a call's arguments against its tool's JSON Schema, with pi's error text
/// (`validateToolArguments`). pi's type coercion is not ported. A failed `anyOf`/`oneOf`
/// reports the branch the value was meant for (the one with no type mismatch at that
/// spot), so `"path": [26 items]` reads "has more than 20 items", not "not valid under
/// any of the schemas".
pub(crate) fn validate_arguments(tool: &dyn Tool, call: &ToolCall) -> Result<(), String> {
    if let Some(error) = &call.arguments_error {
        return Err(format!(
            "Invalid arguments for tool \"{}\": {error}",
            call.name
        ));
    }
    let validator = jsonschema::validator_for(tool.parameters()).map_err(|error| {
        format!(
            "Invalid parameter schema for tool \"{}\": {error}",
            call.name
        )
    })?;
    let arguments = Value::Object(call.arguments.clone());
    let mut errors = Vec::new();
    for error in validator.iter_errors(&arguments) {
        describe_error(&error, &mut errors);
    }
    if errors.is_empty() {
        return Ok(());
    }
    let compact = serde_json::to_string(&arguments).unwrap_or_default();
    let received = if compact.len() > 4 * QUOTED_VALUE_BYTES {
        format!("({} bytes; not repeated)", compact.len())
    } else {
        serde_json::to_string_pretty(&arguments).unwrap_or_default()
    };
    Err(format!(
        "Validation failed for tool \"{}\":\n{}\n\nReceived arguments:\n{received}",
        call.name,
        errors.join("\n")
    ))
}

fn describe_error(error: &ValidationError<'_>, lines: &mut Vec<String>) {
    let at = error.instance_path().as_str();
    if let ValidationErrorKind::AnyOf { context } | ValidationErrorKind::OneOfNotValid { context } =
        error.kind()
        && let Some(branch) = context
            .iter()
            .filter(|branch| {
                !branch.iter().any(|error| {
                    matches!(error.kind(), ValidationErrorKind::Type { .. })
                        && error.instance_path().as_str() == at
                })
            })
            .min_by_key(|branch| branch.len())
    {
        for error in branch {
            describe_error(error, lines);
        }
        return;
    }
    let path = at.trim_start_matches('/').replace('/', ".");
    let path = match error.kind() {
        ValidationErrorKind::Required { property } => {
            let property = property
                .as_str()
                .map_or_else(|| property.to_string(), str::to_owned);
            if path.is_empty() {
                property
            } else {
                format!("{path}.{property}")
            }
        }
        _ if path.is_empty() => "root".to_owned(),
        _ => path,
    };
    let quoted = serde_json::to_string(error.instance().as_ref()).map_or(0, |text| text.len());
    let message = if quoted > QUOTED_VALUE_BYTES {
        error.masked_with("the value").to_string()
    } else {
        error.to_string()
    };
    lines.push(format!("  - {path}: {message}"));
}
