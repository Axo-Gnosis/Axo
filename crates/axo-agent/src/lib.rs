//! axo's agent loop: turns, tool execution, hooks, steering/follow-up queues and
//! cancellation. A port of pi's `@earendil-works/pi-agent-core` (v1.3.0).

mod agent;
mod calls;
mod cancel;
mod error;
mod event;
mod hooks;
mod message;
mod queue;
mod run;
mod runtime;
mod tool;

pub use agent::{Agent, AgentConfig, RunOutcome, SentRequest};
pub use calls::Calls;
pub use cancel::CancelReason;
pub use error::Error;
pub use event::{AgentEvent, MessageOrigin, Persist, PersistError};
pub use hooks::{
    AfterToolCallContext, AfterToolCallResult, AgentContext, BeforeToolCallContext, Blocked,
    HookError, LoopHooks, NoHooks, RequestCache, ToolCallDecision, ToolHooks, TurnContext,
    TurnFinish,
};
pub use message::{AgentMessage, CustomMessage, QueuedMessage, Unanswered, unanswered_calls};
pub use queue::{InputQueue, QueueMode, RemovedQueued};
pub use runtime::{
    IndependentGuard, Routed, ToolHost, ToolRuntime, TopLevelResult, execute_top_level_call, route,
};
pub use tool::{
    ExecutionMode, Replay, SteerSignal, Tool, ToolContext, ToolError, ToolInvocationId, ToolOutput,
    ToolUpdate, ToolUpdates,
};
