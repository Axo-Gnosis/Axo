//! The tool contract (pi `agent/src/types.ts:423-499`). Tools hold their own session
//! handles; the per-call state arrives in a [`ToolContext`].

use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::Arc;

use async_trait::async_trait;
use axo_ai::{JsonMap, ToolCall, UserBlock};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::Calls;

#[async_trait]
pub trait Tool: Send + Sync {
    fn name(&self) -> &str;
    fn description(&self) -> &str;
    /// JSON Schema of the arguments; the loop validates calls against it.
    fn parameters(&self) -> &Value;
    /// May another tool call this tool? Tools that need the model or user return false.
    fn nestable(&self) -> bool {
        true
    }
    /// JSON Schema of [`ToolOutput::structured_content`] for nested (`codemode`) calls,
    /// when this tool produces one.
    fn output_schema(&self) -> Option<&Value> {
        None
    }
    /// JSON Schema of [`ToolOutput::structured_content`] for top-level (`parent: None`)
    /// calls. Only implement when the tool guarantees `structured_content` on top-level
    /// executions (for example MCP `outputSchema`).
    fn top_level_output_schema(&self) -> Option<&Value> {
        None
    }
    /// The name of the single string argument that a provider may take as raw text.
    fn raw_input(&self) -> Option<&str> {
        None
    }
    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Parallel
    }
    /// May this call run again after a crash left its outcome unknown?
    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Never
    }
    /// Bullets for the system prompt's `tools` section.
    fn prompt_guidelines(&self) -> &[Cow<'static, str>] {
        &[]
    }
    /// For a dispatcher: the tool this call names and that tool's arguments. The loop runs
    /// that tool in this call's place (its validation, execution mode, hooks and `execute`);
    /// this tool's `execute` never runs for such a call.
    fn target(&self, _call: &ToolCall) -> Option<(String, JsonMap)> {
        None
    }
    /// Runs one validated call on its own task. An `Err` becomes an error result the
    /// model sees; a tool that reports a failure with output (e.g. a failing command)
    /// returns `Ok` with `is_error: true`. Must honor `cx.cancel`: the agent waits
    /// up to 3 s for a cancelled call to return, then drops its future. Use
    /// [`ToolContext::on_hard_stop`] to settle an admitted mutation after that drop.
    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError>;
}

/// Identifies one execution of a tool within an agent; unique per [`crate::Agent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, specta::Type)]
#[serde(transparent)]
pub struct ToolInvocationId(pub u64);

/// True while steering input is queued and not yet drained into the transcript.
#[derive(Clone)]
pub struct SteerSignal(pub(crate) watch::Receiver<bool>);

impl SteerSignal {
    /// A signal that never becomes pending.
    pub fn never() -> Self {
        Self(watch::channel(false).1)
    }

    pub fn is_pending(&self) -> bool {
        *self.0.borrow()
    }

    /// Resolves once steering is pending; never resolves if the agent is gone.
    pub async fn pending(&mut self) {
        if self.0.wait_for(|pending| *pending).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Per-call state handed to [`Tool::execute`]. Owned, so the call runs on its own task.
#[derive(Clone)]
pub struct ToolContext {
    pub call: Arc<ToolCall>,
    pub cancel: CancellationToken,
    /// Streams partial results while the call runs.
    pub updates: ToolUpdates,
    pub steer: SteerSignal,
    pub invocation: ToolInvocationId,
    /// For a nested call, the id of the model-issued call it runs under.
    pub parent: Option<Arc<str>>,
    /// Runs other tools; unavailable on nested calls and outside an agent.
    pub calls: Calls,
}

type Interrupted = BoxFuture<'static, Option<ToolOutput>>;

tokio::task_local! {
    static INTERRUPTED: RefCell<Option<Interrupted>>;
}

impl ToolContext {
    /// Arms one recovery future on the current native agent call, before admitting a
    /// mutation. It runs only if the agent forcibly drops `execute`. Direct calls and
    /// detached tasks have no agent-owned result to recover, so registration there
    /// drops the future unused. Registering twice on one call is a programming error.
    pub fn on_hard_stop(
        &self,
        recovery: impl Future<Output = Option<ToolOutput>> + Send + 'static,
    ) {
        let _ = INTERRUPTED.try_with(|slot| {
            let mut slot = slot.borrow_mut();
            assert!(slot.is_none(), "hard-stop recovery already registered");
            *slot = Some(Box::pin(recovery));
        });
    }
}

pub(crate) async fn execute_call(
    tool: &dyn Tool,
    cx: ToolContext,
    hard_stop: &CancellationToken,
) -> (Result<ToolOutput, ToolError>, bool) {
    INTERRUPTED
        .scope(RefCell::new(None), async {
            tokio::select! {
                biased;
                result = tool.execute(cx) => return (result, true),
                () = hard_stop.cancelled() => {}
            }
            // The select has dropped execute and released anything it held.
            let recovery = INTERRUPTED.with(|slot| slot.take());
            let output = match recovery {
                Some(recovery) => recovery.await,
                None => None,
            };
            (
                output.ok_or_else(|| ToolError("Operation aborted".into())),
                false,
            )
        })
        .await
}

/// Streams one call's partial results to the loop, which emits them as
/// `ToolExecutionUpdate`s; updates sent before the call returns precede its end.
#[derive(Clone)]
pub struct ToolUpdates(Option<Arc<dyn Fn(ToolUpdate) + Send + Sync>>);

impl ToolUpdates {
    /// Streams updates to `send`, for calling `execute` outside an `Agent` too.
    pub fn new(send: impl Fn(ToolUpdate) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(send)))
    }

    /// Discards every update; for calling `execute` outside an `Agent`.
    pub fn sink() -> Self {
        Self(None)
    }

    /// Sends one update; never blocks. Updates after the run moved on are dropped.
    pub fn send(&self, update: ToolUpdate) {
        if let Some(send) = &self.0 {
            send(update);
        }
    }
}

/// How a tool call runs within its batch. A sequential call is a barrier: earlier calls
/// finish before it starts and later calls start after it ends.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type,
)]
#[serde(rename_all = "camelCase")]
pub enum ExecutionMode {
    #[default]
    Parallel,
    Sequential,
}

/// Recovery policy for a call whose durable intent exists but whose outcome is unknown.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Replay {
    /// Never re-run; the call is recorded as interrupted.
    #[default]
    Never,
    /// Idempotent; re-run on recovery.
    Safe,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutput {
    /// Model-facing result.
    pub content: Vec<UserBlock>,
    /// Host/log data; never reaches the model.
    pub details: Option<Value>,
    /// A typed value for programmatic callers; never reaches the model or transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<Value>,
    pub is_error: bool,
    /// Hint to stop after this batch; only honored when every result in the batch sets it.
    pub terminate: bool,
    /// Ends the run after this call: later calls of the same assistant message that have not
    /// started are not run, and the run stops whatever the other results ask. Calls already
    /// running beside it in the same parallel batch finish, so a tool that ends the run
    /// should be [`ExecutionMode::Sequential`].
    pub end_run: bool,
}

/// A partial result streamed while a tool runs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ToolUpdate {
    pub content: Vec<UserBlock>,
    pub details: Option<Value>,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ToolError(pub String);
