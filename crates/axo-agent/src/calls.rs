//! Tool calls owned by a parent call, not by the loop's current batch.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use axo_ai::{AssistantMessage, JsonMap, ToolCall};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::hooks::{AgentContext, BeforeToolCallContext};
use crate::runtime::{
    Outcome, SingleCall, ToolHost, acquire_gate, emit_start_or_error, error_output,
    finish_call_event, prepare_call, route, run_single_call,
};
use crate::tool::{SteerSignal, Tool, ToolOutput};

/// A parent call's handle for running nested tools. It can outlive that call.
#[derive(Clone)]
pub struct Calls(Option<Arc<Family>>);

struct Family {
    host: Weak<dyn ToolHost>,
    root_call_id: Arc<str>,
    assistant: Option<Arc<AssistantMessage>>,
    /// Hook context sampled at the first call; routing still uses the current tools.
    context: OnceLock<Arc<AgentContext>>,
    cancel: CancellationToken,
    /// Sequential tools run exclusively; parallel ones share the gate.
    gate: RwLock<()>,
    next: AtomicU32,
}

impl Calls {
    pub(crate) fn new(
        host: Weak<dyn ToolHost>,
        root_call_id: Arc<str>,
        assistant: Option<Arc<AssistantMessage>>,
        cancel: CancellationToken,
    ) -> Self {
        Self(Some(Arc::new(Family {
            host,
            root_call_id,
            assistant,
            context: OnceLock::new(),
            cancel: cancel.child_token(),
            gate: RwLock::new(()),
            next: AtomicU32::new(1),
        })))
    }

    /// An unavailable handle, for tool invocations outside an agent.
    pub fn none() -> Self {
        Self(None)
    }

    /// Whether this call was given a nested-call runner.
    pub fn available(&self) -> bool {
        self.0.is_some()
    }

    /// Direct tools, then deferred tools not already listed; only nestable tools.
    pub fn tools(&self) -> Vec<Arc<dyn Tool>> {
        let Some(host) = self.0.as_ref().and_then(|family| family.host.upgrade()) else {
            return Vec::new();
        };
        let (tools, deferred) = host.tools_snapshot();
        let mut seen = HashSet::new();
        tools
            .into_iter()
            .chain(deferred)
            .filter(|tool| seen.insert(tool.name().to_owned()) && tool.nestable())
            .collect()
    }

    /// Starts a nested call on its own task. Dropping the returned future does not stop
    /// the call; use [`Calls::cancel`].
    pub fn call(
        &self,
        name: &str,
        arguments: JsonMap,
    ) -> impl Future<Output = ToolOutput> + Send + 'static {
        let task = self.0.as_ref().map(|family| {
            let family = family.clone();
            let name = name.to_owned();
            tokio::spawn(async move { family.run(name, arguments).await })
        });
        async move {
            match task {
                Some(task) => match task.await {
                    Ok(output) => output,
                    Err(error) if !error.is_cancelled() => {
                        error_output(format!("Nested call runner crashed: {error}"))
                    }
                    Err(_) => error_output("Operation aborted"),
                },
                None => error_output("Operation aborted"),
            }
        }
    }

    /// Cancels the whole family, including calls waiting on the execution gate.
    /// Running tools get a grace period before their execution futures are dropped.
    pub fn cancel(&self) {
        if let Some(family) = &self.0 {
            family.cancel.cancel();
        }
    }
}

impl Family {
    async fn run(&self, name: String, arguments: JsonMap) -> ToolOutput {
        let Some(host) = self.host.upgrade() else {
            return error_output("Operation aborted");
        };
        let cancel = &self.cancel;
        if host.shutting_down() || cancel.is_cancelled() {
            return error_output("Operation aborted");
        }
        let context = self
            .context
            .get_or_init(|| Arc::new(host.context_snapshot()));
        let (tools, deferred) = host.tools_snapshot();
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let call = ToolCall {
            id: format!("{}/{n}", self.root_call_id),
            name,
            arguments,
            arguments_error: None,
            thought_signature: None,
        };
        let routed = route(&tools, &deferred, &call);
        let effective = routed.as_ref().map_or(&call, |routed| routed.call.as_ref());
        if let Some(output) = emit_start_or_error(
            &*host,
            effective,
            Some(&self.root_call_id),
            Some(&self.cancel),
        )
        .await
        {
            return output;
        }
        let hook_context = BeforeToolCallContext {
            assistant_message: self.assistant.as_deref(),
            tool_call: effective,
            context,
            parent: Some(&self.root_call_id),
        };
        let output = match routed.as_ref() {
            Ok(routed) => match prepare_call(
                &host.runtime().tool_hooks(),
                &call,
                routed,
                hook_context,
                cancel,
                true,
            )
            .await
            {
                Some(output) => output,
                None => {
                    return self
                        .execute(&*host, routed.tool.clone(), hook_context, cancel)
                        .await;
                }
            },
            Err(text) => error_output(text.as_str()),
        };
        finish_call_event(
            &*host,
            Outcome::synthetic(effective, output),
            Some(&self.root_call_id),
            None,
            Some(&self.cancel),
        )
        .await
    }

    async fn execute(
        &self,
        host: &dyn ToolHost,
        tool: Arc<dyn Tool>,
        hook_context: BeforeToolCallContext<'_>,
        cancel: &CancellationToken,
    ) -> ToolOutput {
        let call = hook_context.tool_call;
        let Some(_gate) = acquire_gate(&self.gate, tool.execution_mode(), cancel).await else {
            return finish_call_event(
                host,
                Outcome::synthetic(call, error_output("Operation aborted")),
                Some(&self.root_call_id),
                None,
                Some(&self.cancel),
            )
            .await;
        };
        let invocation = host.runtime().start_independent();
        let (outcome, persist_error) = run_single_call(SingleCall {
            host,
            tool,
            call,
            invocation: invocation.id(),
            parent: Some(self.root_call_id.clone()),
            calls: Calls::none(),
            steer: SteerSignal::never(),
            assistant_message: self.assistant.as_deref(),
            context: hook_context.context,
            cancel,
            cancel_on_persist_error: Some(&self.cancel),
        })
        .await;
        let output = finish_call_event(
            host,
            outcome,
            Some(&self.root_call_id),
            persist_error,
            Some(&self.cancel),
        )
        .await;
        drop(invocation);
        output
    }
}
